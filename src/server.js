'use strict';

// ─────────────────────────────────────────────────────────────────────────────
// Serveur WebSocket clients (relay) — copie fidèle du comportement du node
// Rust (online-node/src/client_server.rs), même jeu de messages protocole.
// ─────────────────────────────────────────────────────────────────────────────

const { createHash } = require('node:crypto');
const { WebSocketServer } = require('./ws');
const { newLobbyManager, newId } = require('./lobby');
const { newBatcher } = require('./batcher');
const { handleRequest } = require('./http_api');
const { BIN, encodeDataRelay } = require('./binary');

function env(op, payload) {
    return { v: 1, op, payload };
}

function unixNow() {
    return Math.floor(Date.now() / 1000);
}

// Taille maximale (octets JSON) d'une preuve d'entitlements relayée : un node
// ne charge pas de payload arbitraire dans ses snapshots de lobby.
const MAX_ENTITLEMENTS_BYTES = 8192;

/** Filtre la preuve d'entitlements d'un client : objet JSON de CE joueur pour
 *  CE jeu, taille bornée. Le node ne vérifie PAS la signature (rôle des pairs,
 *  avec la clé publique de MAIN). Renvoie `null` si la preuve est rejetée. */
function sanitizeEntitlements(raw, uid, gameId) {
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null;
    if (raw.player_uid !== uid || raw.game_id !== gameId) return null;
    let bytes;
    try {
        bytes = Buffer.byteLength(JSON.stringify(raw));
    } catch (_) {
        return null;
    }
    return bytes > MAX_ENTITLEMENTS_BYTES ? null : raw;
}

function uidForAnonymous() {
    return 'anon_' + newId().replace(/-/g, '').slice(0, 16);
}

/** Transport WS : l'implémentation intégrée (zéro dépendance, la plus légère en CPU sur
 *  de petits messages) par défaut ; NODE_TRANSPORT=ws → paquet `ws` (+ bufferutil) s'il est
 *  installé. Batching et relay binaire fonctionnent avec les deux. */
function createTransport(config, onConnection, onRequest) {
    if (config.transport === 'ws') {
        try {
            const { WsLibServer } = require('./transport_ws');
            const maxPayload = Math.max((config.max_relay_bytes || 65536) + 4096, 262144);
            return { kind: 'ws', server: new WsLibServer({ path: '/ws', maxPayload, onRequest }, onConnection) };
        } catch (e) {
            console.warn(
                `[node] transport ws : paquet \`ws\` indisponible (${e.message}) — repli sur le WS intégré ` +
                    '(npm install pour activer `ws`)'
            );
        }
    }
    return { kind: 'builtin', server: new WebSocketServer({ path: '/ws', onRequest }, onConnection) };
}

function makeNodeState({ config, metrics, mainApi, binarySupported }) {
    const lobbies = newLobbyManager({
        maxPlayers: config.max_players,
        maxTotalPlayers: config.max_total_players,
        maxLobbies: config.max_lobbies,
    });
    // Callbacks de heartbeat de toutes les connexions, parcourus par UN seul timer.
    const heartbeats = new Set();
    let heartbeatTimer = null;
    function ensureHeartbeatTimer(pingMs) {
        if (heartbeatTimer) return;
        heartbeatTimer = setInterval(() => {
            const now = Date.now();
            for (const cb of heartbeats) cb(now);
        }, pingMs);
        if (heartbeatTimer.unref) heartbeatTimer.unref();
    }
    // Batching : messages « état » regroupés par tick.
    // Disponible sur tous les nodes : opt-in par client (hello.batch), donc sans effet
    // pour les clients qui ne le demandent pas.
    const batcher = newBatcher({ lobbies, hz: config.batch_hz });
    const state = {
        config,
        metrics,
        mainApi,
        lobbies,
        batcher,
        binarySupported: !!binarySupported,
        gaugeGet() {
            return lobbies._gauge === undefined ? lobbies.totalPlayers() : lobbies._gauge;
        },
        gaugeSet(value) {
            lobbies._gauge = value;
        },
        handleConnection(ws) {
            metrics.inc('connections');
            if (metrics.resourceTracking) {
                for (const method of ['send', 'sendText', 'sendBinary', 'sendFrame']) {
                    if (typeof ws[method] !== 'function') continue;
                    const send = ws[method].bind(ws);
                    ws[method] = data => {
                        const ok = send(data);
                        if (ok) {
                            // sendFrame receives one complete, unmasked server frame.
                            const header = method !== 'sendFrame' ? 0 :
                                (data[1] === 127 ? 10 : data[1] === 126 ? 4 : 2);
                            metrics.sentBytes += Buffer.byteLength(data) - header;
                        }
                        return ok;
                    };
                }
            }
            const ctx = newClientCtx({ state, ws });
            let pending = Promise.resolve();
            let queued = 0;
            ws.onMessage = (text) => {
                if (metrics.resourceTracking) metrics.receivedBytes += Buffer.byteLength(text);
                if (ctx.closed) return;
                if (queued >= 128) { ws.close(); return; }
                queued++;
                pending = pending.then(() => {
                    if (!ctx.closed) return onMessage(ctx, text);
                }).catch(() => { ws.close(); }).finally(() => { queued--; });
            };
            ws.onBinary = (buf) => {
                if (metrics.resourceTracking) metrics.receivedBytes += buf.length;
                try {
                    onBinary(ctx, buf);
                } catch (_) {}
            };

            // Détection des connexions mortes : un client qui perd le réseau
            // ne ferme pas toujours son WebSocket. On ping régulièrement et on
            // coupe après un silence prolongé, sinon il reste à jamais dans son
            // lobby et apparaît encore connecté côté node/panel.
            const pingMs = Math.max(1, config.client_ping_interval) * 1000;
            const idleMs = Math.max(pingMs * 2, config.client_idle_timeout * 1000);
            let stopHeartbeat = () => {};
            const beat = (now) => {
                if ((ctx.identity && ctx.identity.expires_at <= unixNow()) || now - ws.lastActivity >= idleMs) {
                    console.log(`[node] connexion inactive (${Math.round((now - ws.lastActivity) / 1000)}s) — fermeture uid=${ctx.uid || '?'}`);
                    stopHeartbeat();
                    ws.close();
                    ws._emitClose();
                    return;
                }
                const identity = ctx.identity;
                if (identity?.delegatedSession && !identity.checking) {
                    identity.checking = true;
                    state.mainApi.validate(identity.delegatedSession, identity.game_id).then(check => {
                        if (ctx.identity === identity && (!check.valid || check.global_restriction || check.player_uid !== identity.uid ||
                            check.game_id !== identity.game_id || !Number.isFinite(check.expires_at))) {
                            ws.close();
                            ws._emitClose();
                        } else if (ctx.identity === identity) {
                            identity.expires_at = check.expires_at;
                        }
                    }).catch(() => {
                        if (ctx.identity === identity) { ws.close(); ws._emitClose(); }
                    }).finally(() => { identity.checking = false; });
                }
                ws.sendPing();
            };
            // Un seul timer partagé par toutes les connexions (au lieu d'un
            // setInterval par joueur).
            const cb = (now) => beat(now);
            heartbeats.add(cb);
            stopHeartbeat = () => heartbeats.delete(cb);
            ensureHeartbeatTimer(pingMs);

            ws.onClose = () => {
                if (ctx.closed) return;
                ctx.closed = true;
                stopHeartbeat();
                const left = lobbies.ownsConnection(ctx.uid, txFor(ctx)) ? lobbies.leave(ctx.uid) : null;
                if (left && batcher) batcher.drop(left.lobby_id, ctx.uid);
                if (left && ctx.uid) {
                    lobbies.broadcastTo(left.lobby_id, ctx.uid, {
                        v: 1,
                        op: 'player_left',
                        payload: { lobby_id: left.lobby_id, player_uid: ctx.uid },
                    });
                }
                state.gaugeSet(lobbies.totalPlayers());
                metrics.inc('connections', -1);
            };
        },
    };
    return state;
}

function newClientCtx({ state, ws }) {
    return {
        state,
        ws,
        hello: null,
        identity: null,
        currentLobby: null,
        uid: '',
        username: '',
        notifiedNoToken: false,
        closed: false,
        caps: { binary: false, batch: false }, // négociées au `hello`
    };
}

function send(ctx, envelope) {
    return ctx.ws.send(JSON.stringify(envelope));
}

function replyError(ctx, code, message) {
    return send(ctx, env('error', { code, message }));
}

async function onMessage(ctx, text) {
    if (ctx.identity && ctx.identity.expires_at <= unixNow()) { ctx.ws.close(); return; }
    let parsed;
    try {
        parsed = JSON.parse(text);
    } catch (_) {
        return replyError(ctx, 'bad_json', 'message JSON invalide');
    }
    switch (parsed.op) {
        case 'hello':
            return opHello(ctx, parsed);
        case 'auth':
            return opAuth(ctx, parsed);
        case 'join':
            return opJoin(ctx, parsed);
        case 'chat': {
            const error = ctx.state.lobbies.chat(ctx.uid, txFor(ctx), parsed.payload);
            if (error) return replyError(ctx, error, 'Message de chat refusé');
            return;
        }
        case 'list_bans':
        case 'unban_player':
        case 'ban_voice':
        case 'unban_voice':
        case 'ban_chat':
        case 'unban_chat':
        case 'update_lobby':
        case 'kick_player':
        case 'ban_player': {
            const error = ctx.state.lobbies.manage(ctx.uid, txFor(ctx), parsed.op, parsed.payload);
            if (error) return replyError(ctx, error, 'Commande de lobby refusée');
            ctx.state.gaugeSet(ctx.state.lobbies.totalPlayers());
            return;
        }
        case 'create_lobby':
            return opCreateLobby(ctx, parsed);
        case 'leave':
            return opLeave(ctx, parsed);
        case 'relay':
            return opRelay(ctx, parsed);
        case 'presence':
            return opPresence(ctx, parsed);
        case 'ping':
            return opPing(ctx, parsed);
        default:
            return replyError(ctx, 'unknown_op', `op inconnue: ${parsed.op}`);
    }
}

function txFor(ctx) {
    if (ctx.tx) return ctx.tx;
    const send = (jsonString) => ctx.ws.send(jsonString);
    // Broadcast : selon le transport, la même frame / le même Buffer est écrit
    // sur tous les sockets du lobby.
    if (typeof ctx.ws.sendFrame === 'function') send.sendFrame = (frame) => ctx.ws.sendFrame(frame);
    if (typeof ctx.ws.sendText === 'function') send.sendText = (buf) => ctx.ws.sendText(buf);
    if (typeof ctx.ws.sendBinary === 'function') send.sendBinary = (buf) => ctx.ws.sendBinary(buf);
    Object.defineProperty(send, 'caps', { get: () => ctx.caps });
    // Une action d'administration (kick / suppression de lobby) doit pouvoir
    // terminer la connexion : le node ne garde pas de handle WebSocket dans le
    // lobby, seulement ce canal.
    send.close = () => {
        ctx.ws.close();
    };
    ctx.tx = send;
    return send;
}

function opHello(ctx, parsed) {
    if (ctx.hello) { ctx.ws.close(); return; }
    const hello = parsed.payload;
    if (!hello || typeof hello.game_id !== 'string') {
        return replyError(ctx, 'bad_hello', 'payload hello invalide');
    }
    ctx.hello = hello;
    if (!ctx.uid) {
        const key = hello.guest_key;
        // The private per-node key is never part of a public player record.
        ctx.uid = typeof key === 'string' && /^[0-9a-f]{64}$/.test(key)
            ? 'anon_' + createHash('sha256').update(key).digest('hex').slice(0, 32)
            : uidForAnonymous();
        delete hello.guest_key;
        ctx.username = `joueur-${ctx.uid.slice(5, 21)}`;
    }
    const ack = {
        node_id: ctx.state.config.node_id,
        node_name: ctx.state.config.name,
        server_ts: unixNow(),
        version: ctx.state.config.version,
    };
    if (hello.batch === true || hello.binary === true) {
        // Capacités négociées (opt-in du client, `caps` absent sinon) : batching des
        // messages « état » et relay binaire (tous les nodes).
        ctx.caps = {
            binary: hello.binary === true && ctx.state.binarySupported,
            batch: hello.batch === true && !!ctx.state.batcher,
        };
        ack.caps = { ...ctx.caps, batch_hz: ctx.state.config.batch_hz };
    }
    if (hello.lobby_controls === true) {
        ack.lobby_controls = true;
        ack.chat_v1 = hello.chat_v1 === true;
        ctx.caps.voice = hello.voice_v1 === true && ctx.state.binarySupported;
        ack.voice_v1 = ctx.caps.voice;
        ack.moderation_v1 = true;
    }
    return send(ctx, env('hello_ack', ack));
}

async function opAuth(ctx, parsed) {
    if (!ctx.hello) return replyError(ctx, 'hello_first', 'envoyez `hello` avant `auth`');
    if (ctx.identity || ctx.currentLobby) { ctx.ws.close(); return; }
    const auth = parsed.payload;
    if (!auth || typeof auth.token !== 'string') {
        return replyError(ctx, 'bad_auth', 'payload auth invalide');
    }
    const gameId = ctx.hello.game_id || '';
    let validation;
    try {
        validation = await ctx.state.mainApi.validate(auth.token, gameId);
    } catch (e) {
        return replyError(ctx, 'main_unreachable', `impossible de valider la session : ${e.message}`);
    }

    if (ctx.closed) return;
    if (!validation.valid) return invalidToken(ctx);

    const uid = validation.player_uid;
    if (!uid) return replyError(ctx, 'bad_validation', 'réponse de validation invalide');

    // Isolation game_id : le `hello.game_id` doit correspondre au jeu de la
    // session (autorité = MAIN). Un token d'un jeu ne sert JAMAIS sur un autre.
    const sessionGame = validation.game_id || '';
    if (sessionGame !== gameId) {
        ctx.state.metrics.inc('connectionsRejected');
        return replyError(ctx, 'game_mismatch', 'la session est liée à un autre jeu');
    }

    if (validation.global_restriction) {
        await replyError(ctx, 'restricted', 'restriction globale active');
        ctx.ws.close();
        return;
    }
    const lobbyClass = validation.lobby_class;
    if (!lobbyClass || !Number.isFinite(validation.expires_at) || validation.expires_at <= unixNow()) {
        ctx.ws.close(); return;
    }
    ctx.identity = {
        uid, username: validation.username || 'joueur', class: lobbyClass,
        game_id: sessionGame, expires_at: validation.expires_at,
        delegatedSession: auth.token.startsWith('ron_d_') ? auth.token : null,
    };
    ctx.uid = uid;
    ctx.username = ctx.identity.username;

    return send(ctx, env('auth_ok', {
        player_uid: uid,
        username: ctx.identity.username,
        lobby_class: lobbyClass,
    }));
}

function invalidToken(ctx) {
    ctx.identity = null;
    return send(ctx, env('notice', {
        code: 'no_token',
        message: 'Session invalide ou absente — vous serez placé en lobby crack.',
        lobby_class: 'crack',
    }));
}

async function opJoin(ctx, parsed) {
    if (!ctx.hello) return replyError(ctx, 'hello_first', 'envoyez `hello` avant `join`');
    const join = parsed.payload;
    if (!join || typeof join.game_id !== 'string') {
        return replyError(ctx, 'bad_join', 'payload join invalide');
    }

    // Jeu effectif : pour un joueur authentifié, celui de la SESSION ; pour un
    // anonyme, le champ client borné par les jeux hébergés par ce node.
    const gameId = resolveGameId(ctx, join.game_id);
    if (gameId === null) return; // erreur déjà réponduee au client

    // Identité effective (authentifiée via MAIN, ou anonyme).
    const born = bornIdentity(ctx, join.username);

    // Preuve d'entitlements : relayée telle quelle, jamais vérifiée par le
    // node. Rejetée si elle ne correspond pas à ce joueur/ce jeu.
    const entitlements = sanitizeEntitlements(join.entitlements, born.uid, gameId);

    // Join par CODE (lobby privé) ou par ID de lobby listé : la cible fait foi
    // (classe du lobby ciblé). Sinon : join « aléatoire » de la classe.
    const code = join.code && String(join.code).trim() !== '' ? String(join.code).trim().toUpperCase() : null;
    const roomId = join.room_id && typeof join.room_id === 'string' ? join.room_id : null;

    let result;
    const allowed = (c, mode) => (!mode || ctx.hello.lobby_controls === true) &&
        (c === 'crack' || c === 'cheater' || ctx.identity?.class === c);
    if (typeof join.code === 'string' && join.code.startsWith('invite:')) {
        const id = join.code.slice(7);
        const identity = ctx.identity;
        if (!identity?.delegatedSession || id.length !== 36) return replyError(ctx, 'invalid_invite', 'Invitation invalide');
        try {
            const [room, sender] = await ctx.state.mainApi.redeemInvite(identity.delegatedSession, gameId, id);
            if (identity !== ctx.identity || ctx.closed || identity.expires_at <= unixNow()) return;
            result = ctx.state.lobbies.joinInvited(room, sender, gameId, born.uid, born.username, txFor(ctx), allowed);
        } catch {
            return replyError(ctx, 'invalid_invite', 'Invitation indisponible');
        }
    } else if (code) {
        result = ctx.state.lobbies.joinByCode(code, gameId, born.uid, born.username, txFor(ctx), allowed);
    } else if (roomId) {
        result = ctx.state.lobbies.joinSpecific(roomId, gameId, born.uid, born.username, txFor(ctx), allowed);
    } else if (ctx.identity) {
        const requested = join.lobby_class || ctx.identity.class;
        const lobbyClass =
            requested === 'crack' || requested === 'cheater' ? requested : ctx.identity.class;
        result = ctx.state.lobbies.join(gameId, lobbyClass, born.uid, born.username, txFor(ctx));
    } else {
        result = ctx.state.lobbies.joinUnauth(
            gameId,
            born.uid,
            born.username,
            txFor(ctx),
            ctx.state.config.min_crack_players
        );
    }

    if (result.error === 'already_joined') {
        ctx.state.metrics.inc('connectionsRejected');
        return replyError(ctx, 'already_joined', 'vous êtes déjà dans un lobby');
    }
    if (result.error === 'full') {
        ctx.state.metrics.inc('connectionsRejected');
        return replyError(ctx, 'lobby_full', 'lobby complet sur ce node');
    }
    if (result.error === 'lobby_banned') return replyError(ctx, 'lobby_banned', 'Exclu de ce lobby');
    if (result.error === 'not_found') {
        ctx.state.metrics.inc('connectionsRejected');
        return replyError(ctx, 'lobby_not_found', 'lobby introuvable (code ou identifiant invalide)');
    }
    if (result.error === 'node_full') {
        ctx.state.metrics.inc('connectionsRejected');
        return replyError(ctx, 'node_full', 'ce node a atteint son nombre maximum de joueurs');
    }
    if (result.error === 'lobby_limit') {
        ctx.state.metrics.inc('connectionsRejected');
        return replyError(ctx, 'lobby_limit', 'ce node a atteint son nombre maximum de lobbies');
    }

    ctx.uid = born.uid;
    ctx.username = born.username;
    ctx.currentLobby = result.outcome.lobby_id;

    // Preuve attachée à l'entrée du joueur, puis liste relue : les pairs déjà
    // présents l'ont dans `player_joined`, les suivants dans `lobby_info`.
    ctx.state.lobbies.setEntitlements(ctx.uid, entitlements);
    const players = ctx.state.lobbies.playersOf(ctx.currentLobby) || result.outcome.players;

    if (!ctx.identity && !ctx.notifiedNoToken && (result.moved || result.class === 'crack')) {
        ctx.notifiedNoToken = true;
        await send(ctx, env('notice', {
            code: 'no_token',
            message: `Aucun token valide — placement en lobby ${result.class}.`,
            lobby_class: result.class,
        }));
    }

    await send(ctx, env('lobby_info', {
        lobby_id: result.outcome.lobby_id,
        lobby_class: result.class,
        game_id: gameId,
        player_uid: ctx.uid,
        players,
        max_players: result.max_players || ctx.state.config.max_players,
        rules: result.outcome.rules,
    }));

    ctx.state.lobbies.notify(ctx.currentLobby, ctx.uid);
    ctx.state.lobbies.broadcastTo(result.outcome.lobby_id, ctx.uid, {
        v: 1,
        op: 'player_joined',
        payload: {
            lobby_id: result.outcome.lobby_id,
            player: { player_uid: ctx.uid, username: ctx.username, ...(entitlements ? { entitlements } : {}) },
        },
    });

    ctx.state.gaugeSet(ctx.state.lobbies.totalPlayers());
}

/** Résout le jeu effectif ; renvoie `null` si une erreur a déjà été répondue. */
function resolveGameId(ctx, requested) {
    if (ctx.identity) {
        if (requested !== ctx.identity.game_id) {
            ctx.state.metrics.inc('connectionsRejected');
            replyError(ctx, 'game_mismatch', 'jeu demandé différent de celui de la session');
            return null;
        }
        return ctx.identity.game_id;
    }
    const supported = ctx.state.config.games.some((g) => g === requested || g === 'generic');
    if (!supported) {
        replyError(ctx, 'unsupported_game', `jeu non supporté par ce node : ${requested}`);
        return null;
    }
    return requested;
}

/** Crée un lobby et y place le créateur : PRIVÉ par défaut (code à 6
 *  caractères), PUBLIC si `payload.public` (listé, sans code). */
async function opCreateLobby(ctx, parsed) {
    if (!ctx.hello) return replyError(ctx, 'hello_first', 'envoyez `hello` avant `create_lobby`');
    const req = parsed.payload;
    if (!req || typeof req.game_id !== 'string') {
        return replyError(ctx, 'bad_create_lobby', 'payload create_lobby invalide');
    }

    const managed = ctx.hello.lobby_controls === true;
    if (managed && ((req.mode !== undefined && !['p2p', 'host'].includes(req.mode)) ||
        (req.name !== undefined && !ctx.state.lobbies.validName(req.name)) ||
        (req.public !== undefined && typeof req.public !== 'boolean'))) {
        return replyError(ctx, 'bad_create_lobby', 'Options de lobby invalides');
    }
    const gameId = resolveGameId(ctx, req.game_id);
    if (gameId === null) return;

    const born = bornIdentity(ctx, req.username);

    // Preuve d'entitlements du créateur : relayée telle quelle, jamais vérifiée
    // par le node. Rejetée si elle ne correspond pas à ce joueur/ce jeu.
    const entitlements = sanitizeEntitlements(req.entitlements, born.uid, gameId);

    // Classe : MAIN fait autorité pour un authentifié ; anonyme → crack/cheater.
    let lobbyClass;
    if (ctx.identity) {
        const requested = req.lobby_class || ctx.identity.class;
        lobbyClass = requested === 'crack' || requested === 'cheater' ? requested : ctx.identity.class;
    } else {
        lobbyClass = req.lobby_class === 'cheater' ? 'cheater' : 'crack';
    }

    const result = req.public === true
        ? ctx.state.lobbies.createPublic(
            gameId,
            lobbyClass,
            born.uid,
            born.username,
            txFor(ctx),
            req.max_players
        )
        : ctx.state.lobbies.createPrivate(
            gameId,
            lobbyClass,
            born.uid,
            born.username,
            txFor(ctx),
            req.max_players
        );

    if (result.error === 'already_joined') {
        return replyError(ctx, 'already_joined', 'vous êtes déjà dans un lobby');
    }
    if (result.error === 'node_full') {
        return replyError(ctx, 'node_full', 'ce node a atteint son nombre maximum de joueurs');
    }
    if (result.error === 'lobby_limit') {
        return replyError(ctx, 'lobby_limit', 'ce node a atteint son nombre maximum de lobbies');
    }
    if (result.error) {
        return replyError(ctx, 'create_lobby_failed', String(result.error));
    }

    ctx.uid = born.uid;
    ctx.username = born.username;
    ctx.currentLobby = result.outcome.lobby_id;
    if (managed) ctx.state.lobbies.configure(ctx.currentLobby, ctx.uid, req.mode || 'p2p', (req.name || '').trim(), ctx.hello.chat_v1 === true, req.share_code === true, ctx.caps.voice === true);

    // Preuve du créateur attachée à son entrée : servie aux joueurs suivants.
    ctx.state.lobbies.setEntitlements(ctx.uid, entitlements);
    const players = ctx.state.lobbies.playersOf(ctx.currentLobby) || result.outcome.players;

    // 1) Le code à partager (lobby privé uniquement : un lobby public se
    // rejoint par son `lobby_id` depuis le listing MAIN).
    const createdMsg = {
        lobby_id: result.outcome.lobby_id,
        game_id: gameId,
        lobby_class: result.class,
        max_players: result.max_players,
        players,
    };
    if (result.code) createdMsg.code = result.code;
    await send(ctx, env('lobby_created', createdMsg));

    // 2) Même chemin que `join` : infos du lobby + annonce aux membres.
    await send(ctx, env('lobby_info', {
        lobby_id: result.outcome.lobby_id,
        lobby_class: result.class,
        game_id: gameId,
        player_uid: ctx.uid,
        players,
        max_players: result.max_players,
        rules: result.outcome.rules,
    }));

    ctx.state.lobbies.notify(ctx.currentLobby, ctx.uid);
    ctx.state.lobbies.broadcastTo(result.outcome.lobby_id, ctx.uid, {
        v: 1,
        op: 'player_joined',
        payload: {
            lobby_id: result.outcome.lobby_id,
            player: { player_uid: ctx.uid, username: ctx.username, ...(entitlements ? { entitlements } : {}) },
        },
    });

    ctx.state.gaugeSet(ctx.state.lobbies.totalPlayers());
}

function normalizeNickname(raw) {
    const s = String(raw == null ? '' : raw).trim();
    if (s.length < 2 || s.length > 20) return null;
    if (!/^[A-Za-z0-9 _.\-]+$/.test(s)) return null;
    return s;
}

function bornIdentity(ctx, rawNick) {
    if (ctx.identity) return { uid: ctx.identity.uid, username: ctx.identity.username };
    if (!ctx.uid) {
        ctx.uid = uidForAnonymous();
        ctx.username = `joueur-${ctx.uid.slice(5, 21)}`;
    }
    const nick = normalizeNickname(rawNick);
    if (nick) ctx.username = nick;
    return { uid: ctx.uid, username: ctx.username };
}

function opLeave(ctx, _parsed) {
    const removed = ctx.state.lobbies.ownsConnection(ctx.uid, txFor(ctx)) ? ctx.state.lobbies.leave(ctx.uid) : null;
    if (removed) {
        ctx.currentLobby = null;
        if (ctx.state.batcher) ctx.state.batcher.drop(removed.lobby_id, ctx.uid);
        ctx.state.lobbies.broadcastTo(removed.lobby_id, ctx.uid, {
            v: 1,
            op: 'player_left',
            payload: { lobby_id: removed.lobby_id, player_uid: ctx.uid },
        });
    }
    ctx.state.gaugeSet(ctx.state.lobbies.totalPlayers());
}

function opRelay(ctx, parsed) {
    const relay = parsed.payload;
    if (!relay || typeof relay.lobby_id !== 'string' || relay.data === undefined) {
        return replyError(ctx, 'bad_relay', 'payload relay invalide');
    }

    // Limite de taille : protège le node d'un abus. Le JSON de `data` est
    // produit UNE seule fois et réutilisé tel quel pour le broadcast.
    const dataJson = JSON.stringify(relay.data);
    const rawLen = Buffer.byteLength(dataJson);
    if (rawLen > ctx.state.config.max_relay_bytes) {
        return replyError(ctx, 'relay_too_large', 'message relay trop volumineux');
    }

    const lobbyId = ctx.currentLobby;
    if (!lobbyId) return replyError(ctx, 'not_joined', 'rejoignez un lobby avant de relay');

    if (relay.lobby_id !== lobbyId) {
        ctx.state.metrics.inc('connectionsRejected');
        return replyError(ctx, 'wrong_lobby', 'lobby_id ne correspond pas à votre lobby');
    }

    // Vérification d'appartenance : le node se fie à SON état, jamais aux
    // champs du client.
    const cur = ctx.state.lobbies.findInfo(ctx.uid);
    if (!cur || cur.lobby_id !== lobbyId || !ctx.state.lobbies.ownsConnection(ctx.uid, txFor(ctx))) {
        return replyError(ctx, 'not_in_lobby', "vous n'êtes pas membre de ce lobby");
    }

    ctx.state.metrics.inc('relayMessages');
    ctx.state.metrics.inc('relayBytes', rawLen);

    if (ctx.state.lobbies.dedicatedVoice(lobbyId) && (relay.data?.t === 'opus16' ||
        (relay.data?.t === 'multi_forward' && relay.data.packet?.t === 'opus16'))) {
        return; // the dedicated voice channel is the only allowed audio source
    }
    if (ctx.state.lobbies.dedicatedChat(lobbyId) && (relay.data?.t === 'chat' ||
        (relay.data?.t === 'multi_forward' && relay.data.packet?.t === 'chat'))) {
        return replyError(ctx, 'use_chat', 'Utilisez la commande chat');
    }

    // Message « état » marqué `batch: true` → dernier message par
    // émetteur et par tick, diffusé par le batcher.
    if (ctx.state.batcher && ctx.caps.batch && relay.batch === true) {
        ctx.state.batcher.pushJson(lobbyId, ctx.uid, dataJson);
        return;
    }

    // Même enveloppe qu'avant ({v, op, payload:{lobby_id, from, data}}), sans
    // re-sérialiser `data`.
    const out =
        `{"v":1,"op":"data_relay","payload":{"lobby_id":${JSON.stringify(lobbyId)},` +
        `"from":${JSON.stringify(ctx.uid)},"data":${dataJson}}}`;
    ctx.state.lobbies.broadcastRaw(lobbyId, ctx.uid, out, true);
}

/** Trame binaire entrante (relay binaire négocié au `hello`) : voir binary.js. */
function onBinary(ctx, buf) {
    if (ctx.closed || (ctx.identity && ctx.identity.expires_at <= unixNow())) { ctx.ws.close(); return; }
    if (buf[0] === BIN.VOICE && ctx.caps.voice) {
        if (buf.length - 1 <= ctx.state.config.max_relay_bytes) {
            ctx.state.lobbies.voice(ctx.currentLobby, ctx.uid, txFor(ctx), buf.subarray(1));
        }
        return;
    }
    if (!ctx.caps.binary) {
        return replyError(ctx, 'binary_not_negotiated', 'relay binaire non négocié (hello.binary)');
    }
    if (buf.length < 1) return;
    const kind = buf[0];
    if (kind !== BIN.RELAY && kind !== BIN.COALESCED) {
        return replyError(ctx, 'unknown_binary_op', `op binaire inconnue: ${kind}`);
    }
    const dataLen = buf.length - 1;
    if (dataLen > ctx.state.config.max_relay_bytes) {
        return replyError(ctx, 'relay_too_large', 'message relay trop volumineux');
    }
    const lobbyId = ctx.currentLobby;
    if (!lobbyId) return replyError(ctx, 'not_joined', 'rejoignez un lobby avant de relay');
    const cur = ctx.state.lobbies.findInfo(ctx.uid);
    if (!cur || cur.lobby_id !== lobbyId || !ctx.state.lobbies.ownsConnection(ctx.uid, txFor(ctx))) {
        return replyError(ctx, 'not_in_lobby', "vous n'êtes pas membre de ce lobby");
    }

    ctx.state.metrics.inc('relayMessages');
    ctx.state.metrics.inc('relayBytes', dataLen);

    const data = buf.subarray(1);
    if (kind === BIN.COALESCED) {
        ctx.state.batcher.pushBinary(lobbyId, ctx.uid, data);
        return;
    }
    ctx.state.lobbies.broadcastBinary(lobbyId, ctx.uid, encodeDataRelay(ctx.uid, data));
}

function opPresence(ctx, parsed) {
    const presence = parsed.payload;
    if (!presence || typeof presence.lobby_id !== 'string' || typeof presence.state !== 'string') {
        return replyError(ctx, 'bad_presence', 'payload presence invalide');
    }
    if (ctx.state.lobbies.ownsConnection(ctx.uid, txFor(ctx))) ctx.state.lobbies.applyPresence(ctx.uid, presence.lobby_id, presence.state);
}

function opPing(ctx, parsed) {
    const ts = parsed.payload && typeof parsed.payload.ts === 'number' ? parsed.payload.ts : unixNow();
    return send(ctx, env('pong', { ts }));
}

function serveClients({ config, metrics, mainApi, onListen }) {
    const [host, portStr] = config.listen.split(':');
    const port = parseInt(portStr, 10);

    let state;
    // /healthz et /status (HTTP) servis sur le même port que le WS, indépendants de MAIN.
    const transport = createTransport(
        config,
        (conn) => state.handleConnection(conn),
        (req, res) => handleRequest(req, res, state)
    );
    state = makeNodeState({ config, metrics, mainApi, binarySupported: true });
    state.transportKind = transport.kind;
    const wss = transport.server;
    wss.listen(port, host || '0.0.0.0', () => {
        console.log(`NODE ${config.node_id} écoute sur ${host || '0.0.0.0'}:${port} (jeux: ${JSON.stringify(config.games)}, confiance: ${config.trust}, transport: ${transport.kind}, batch ${config.batch_hz} Hz)`);
        if (onListen) onListen(state);
    });
    return wss;
}

module.exports = { serveClients, env, unixNow, uidForAnonymous, sanitizeEntitlements };