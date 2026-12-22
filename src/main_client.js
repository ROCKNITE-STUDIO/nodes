'use strict';

// ─────────────────────────────────────────────────────────────────────────────
// Canal de contrôle vers MAIN :
//   * register → register_ack, puis `state_report` périodique (jamais de
//     réponse à un polling : MAIN ne nous interroge pas).
//   * reconnexion en backoff exponentiel + jitter.
//   * validation HTTP des sessions ONLINE (cache court, jamais au-delà de
//     l'expiration de la session). Clé de cache = token + game_id (isolation).
// ─────────────────────────────────────────────────────────────────────────────

const crypto = require('node:crypto');
const http = require('node:http');
const https = require('node:https');

const { WebSocketClient } = require('./ws');

const OP_STATE_REPORT = 'state_report';
const OP_REGISTER = 'register';
const OP_UPDATE_GAMES = 'update_games';
const OP_ADMIN_ACTION = 'admin_action';

/// Message MAIN → node : nouvelle liste de jeux acceptés (product ids).
/// Appliquée immédiatement localement ; les prochains registers l'envoient.
function handleMainMessage(ctx, text) {
    let env;
    try {
        env = JSON.parse(text);
    } catch (_) {
        return false;
    }
    if (!env) return false;

    if (env.op === OP_UPDATE_GAMES && env.payload && Array.isArray(env.payload.games)) {
        const next = env.payload.games.map(String);
        ctx.config.games = next;
        console.log(`[control] MAIN impose les jeux: ${JSON.stringify(next)}`);
        return false;
    }

    if (env.op === OP_ADMIN_ACTION) {
        try {
            applyAdminAction(ctx, env.payload);
        } catch (e) {
            // Une action admin invalide ne doit JAMAIS tuer le process : le
            // handler tourne dans l'événement `data` du socket, donc une
            // exception non capturée ferait tomber la node entière.
            console.error(`[control] action admin échouée: ${e && e.message ? e.message : e}`);
        }
        return true; // un rapport immédiat est utile après une action admin
    }
    return false;
}

/** Applique une action d'administration reçue de MAIN. */
function applyAdminAction(ctx, action) {
    if (!action || typeof action.action !== 'string') return;
    switch (action.action) {
        case 'set_limits': {
            const limits = action.limits || {};
            ctx.lobbies.setLimits(limits);
            console.log(
                `[control] limites imposées par MAIN: ${limits.max_players || 0} joueurs, ` +
                `${limits.max_players_per_lobby || 0} par lobby, ${limits.max_lobbies || 0} lobbies`
            );
            break;
        }
        case 'kick_player': {
            const player = ctx.lobbies.kick(action.lobby_id, action.player_uid);
            if (!player) {
                console.warn(`[control] kick ignoré: ${action.player_uid} absent de ${action.lobby_id}`);
                break;
            }
            console.log(`[control] joueur ${action.player_uid} expulsé de ${action.lobby_id} par l'admin`);
            sendKicked(player, action.lobby_id, action.reason);
            ctx.lobbies.broadcastTo(action.lobby_id, action.player_uid, {
                v: 1,
                op: 'player_left',
                payload: { lobby_id: action.lobby_id, player_uid: action.player_uid },
            });
            break;
        }
        case 'delete_lobby': {
            const players = ctx.lobbies.deleteLobby(action.lobby_id);
            if (!players) {
                console.warn(`[control] suppression ignorée: lobby ${action.lobby_id} inconnu`);
                break;
            }
            console.log(`[control] lobby ${action.lobby_id} supprimé (${players.length} joueurs)`);
            for (const player of players) {
                sendKicked(player, action.lobby_id, action.reason);
            }
            break;
        }
        default:
            console.warn(`[control] action admin inconnue: ${action.action}`);
    }
    ctx.gaugeSet(ctx.lobbies.totalPlayers());
}

function sendKicked(player, lobbyId, reason) {
    const msg = {
        v: 1,
        op: 'kicked',
        payload: {
            lobby_id: lobbyId,
            reason: reason && String(reason).trim() ? String(reason) : 'expulsé par un administrateur',
        },
    };
    try {
        if (player.tx) player.tx(JSON.stringify(msg));
    } catch (_) {}
    try {
        if (player.tx && typeof player.tx.close === 'function') player.tx.close();
    } catch (_) {}
}

function controlLoop({ config, metrics, lobbies, gaugeGet, gaugeSet }) {
    let backoff = 1000;
    const cap = 30000;

    async function runSession() {
        metrics.mainConnectionStatus = 0;
        const ws = new WebSocketClient(config.main_control_url);
        await ws.connect();

        // MAIN envoie l'ack puis, dans la foulée, les réglages admin imposés
        // (update_games, set_limits). Ces frames peuvent arriver dans le même
        // paquet TCP que l'ack : on les tamponne tant que le handler définitif
        // n'est pas installé, sinon elles seraient silencieusement perdues.
        const pending = [];
        let acked = false;
        let resolveAck;
        let rejectAck;
        const ackPromise = new Promise((resolve, reject) => {
            resolveAck = resolve;
            rejectAck = reject;
        });
        const ackTimer = setTimeout(() => rejectAck(new Error('aucun ack')), 5000);
        ws.onMessage = (t) => {
            if (!acked) {
                acked = true;
                clearTimeout(ackTimer);
                resolveAck(t);
                return;
            }
            pending.push(t);
        };

        if (!ws.send(JSON.stringify({ v: 1, op: OP_REGISTER, payload: config.control_register() }))) {
            clearTimeout(ackTimer);
            ws.close();
            throw new Error('envoi register impossible');
        }

        let ack;
        try {
            ack = JSON.parse(await ackPromise);
            if (ack.op !== 'register_ack' || ack.payload?.node_id !== config.node_id) throw new Error('Registration rejected');
        } catch (e) { ws.close(); throw e; }
        finally { clearTimeout(ackTimer); }
        metrics.mainConnectionStatus = 1;

        const report = () => ({
            node_id: config.node_id,
            current_players: gaugeGet(),
            lobbies: lobbies.snapshot(),
            metrics: metrics.snapshot(),
            limits: lobbies.limits(),
        });

        // Après l'ack, les messages de MAIN sont des ordres (update_games,
        // admin_action…). Une action admin est suivie d'un rapport immédiat
        // pour que le panel voie le résultat sans attendre le heartbeat.
        // `gaugeSet` est fourni par index.js ; le fallback évite qu'un oubli de
        // câblage transforme une action admin en crash du process.
        const ctx = {
            config,
            lobbies,
            gaugeSet: typeof gaugeSet === 'function' ? gaugeSet : () => {},
        };
        ws.onMessage = (t) => {
            // Défense en profondeur : ce callback est appelé depuis l'événement
            // `data` du socket. Toute exception non capturée ici tuerait la
            // node (plus aucun relais pour les joueurs).
            try {
                if (handleMainMessage(ctx, t)) {
                    ws.send(JSON.stringify({ v: 1, op: OP_STATE_REPORT, payload: report() }));
                }
            } catch (e) {
                console.error(`[control] message MAIN ignoré: ${e && e.message ? e.message : e}`);
            }
        };
        // Rejoue les ordres reçus pendant le handshake, dans leur ordre
        // d'arrivée (les réglages admin s'appliquent avant le premier rapport).
        for (const t of pending) ws.onMessage(t);

        await new Promise((resolve, reject) => {
            const ticker = setInterval(() => {
                if (!ws.send(JSON.stringify({ v: 1, op: OP_STATE_REPORT, payload: report() }))) {
                    clearInterval(ticker);
                    resolve();
                }
            }, config.heartbeat_interval * 1000);
            const onEnd = () => {
                clearInterval(ticker);
                resolve();
            };
            const onErr = (e) => {
                clearInterval(ticker);
                reject(e);
            };
            ws.onClose = onEnd;
            ws.onError = onErr;
            ws.socket.on('error', onErr);
            ws.socket.on('close', onEnd);
        });
    }

    (async function loop() {
        // eslint-disable-next-line no-constant-condition
        while (true) {
            try {
                await runSession();
                console.log('[control] canal fermé par MAIN (reconnexion)');
            } catch (e) {
                console.warn(`[control] canal perdu : ${e.message}`);
            }
            metrics.mainConnectionStatus = 0;
            const jitter = Math.floor(Math.random() * 1001);
            await sleep(backoff + jitter);
            backoff = Math.min(backoff * 2, cap);
        }
    })();
}

// ─────────────────────────────────────────────────────────────────────────────
// Validation HTTP des sessions (avec cache court) — jamais de polling
// ─────────────────────────────────────────────────────────────────────────────

function hashKey(token, gameId) {
    return crypto.createHash('sha256').update(`${token}::${gameId}`).digest('hex');
}

function newMainApi({ config, metrics }) {
    const cache = new Map(); // key -> { resp, expiresAt }

    function httpPostJson(url, body, headers) {
        return new Promise((resolve, reject) => {
            const u = new URL(url);
            const isTls = u.protocol === 'https:';
            const mod = isTls ? https : http;
            const port = u.port || (isTls ? 443 : 80);
            const data = JSON.stringify(body);
            const req = mod.request(
                {
                    hostname: u.hostname,
                    port,
                    path: u.pathname + (u.search || ''),
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data), ...headers },
                },
                (res) => {
                    let raw = '';
                    res.setEncoding('utf8');
                    res.on('data', (c) => (raw += c));
                    res.on('end', () => {
                        if (res.statusCode < 200 || res.statusCode >= 300) {
                            reject(new Error(`MAIN validate → HTTP ${res.statusCode}`));
                            return;
                        }
                        try {
                            resolve(JSON.parse(raw));
                        } catch (e) {
                            reject(new Error(`MAIN validate → JSON ${e.message}`));
                        }
                    });
                }
            );
            // Jamais d'attente infinie : un upstream muet doit échouer vite
            // (ex. Cloudflare qui redirige en 308 ou bloque la requête).
            const timer = setTimeout(() => {
                req.destroy(new Error('MAIN validate → timeout'));
            }, 8000);
            if (timer.unref) timer.unref();
            req.on('response', () => clearTimeout(timer));
            req.on('error', (err) => {
                clearTimeout(timer);
                reject(err);
            });
            req.write(data);
            req.end();
        });
    }

    return {
        /**
         * Valide un token ONLINE. `game_id` = jeu annoncé par le client ;
         * la réponse de MAIN nomme le jeu réellement lié à la session.
         * @returns {Promise<{valid, player_uid, username, lobby_class, game_id, expires_at, global_restriction}>}
         */
        async redeemInvite(token, gameId, id) {
            const url = new URL('redeem-invite', config.main_validate_url);
            const response = await httpPostJson(url.href, { token, node_id: config.node_id, game_id: gameId, id },
                { 'X-Node-Key': config.key });
            if (!Array.isArray(response?.data) || response.data.length !== 2) throw new Error('Invitation invalide');
            return response.data;
        },
        async validate(token, gameId) {
            const key = hashKey(token, gameId);
            const cached = cache.get(key);
            if (cached && cached.expiresAt > Date.now()) {
                metrics.inc('authCacheHits');
                return cached.resp;
            }
            metrics.inc('authCacheMisses');

            const envelope = await httpPostJson(
                config.main_validate_url,
                { token, node_id: config.node_id, game_id: gameId },
                { 'X-Node-Key': config.key }
            );
            const validation = envelope && envelope.data;
            if (!validation) throw new Error('MAIN validate : réponse vide');

            const sessionTtl = Number.isFinite(validation.expires_at) ? validation.expires_at - Math.floor(Date.now() / 1000) : 0;
            if (validation.valid && sessionTtl <= 0) validation.valid = false;
            const ttl = Math.min(config.validate_cache_ttl, sessionTtl, 60);
            if (!token.startsWith('ron_d_') && validation.valid && !validation.global_restriction && ttl > 0) {
                if (cache.size >= 8192) {
                    for (const [k,v] of cache) if (v.expiresAt <= Date.now()) cache.delete(k);
                    if (cache.size >= 8192) cache.clear();
                }
                cache.set(key, { resp: validation, expiresAt: Date.now() + ttl * 1000 });
            }
            return validation;
        },
    };
}

function sleep(ms) {
    return new Promise((r) => setTimeout(r, ms));
}

module.exports = { controlLoop, newMainApi };