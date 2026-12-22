'use strict';

// ─────────────────────────────────────────────────────────────────────────────
// Lobbys locaux du node. Les lobbys ne sont jamais partagés entre nodes et
// jamais entre jeux différents (isolation game_id). Copies du comportement du
// node Rust (online-node/src/lobby.rs).
// ─────────────────────────────────────────────────────────────────────────────

const crypto = require('node:crypto');
const { BIN, encodeDataRelay } = require('./binary');
const { encodeTextFrame, encodeBinaryFrame } = require('./ws');

const LOBBY_STATUS = { WAITING: 'waiting', IN_GAME: 'in_game', FULL: 'full', MAINTENANCE: 'maintenance' };

// Codes de lobby privé : 6 caractères sans caractère ambigu (0/O, 1/I).
const LOBBY_CODE_LEN = 6;
const LOBBY_CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const MAX_PRIVATE_PLAYERS = 64;

function generateLobbyCode() {
    let out = '';
    const bytes = crypto.randomBytes(LOBBY_CODE_LEN);
    for (let i = 0; i < LOBBY_CODE_LEN; i++) {
        out += LOBBY_CODE_ALPHABET[bytes[i] % LOBBY_CODE_ALPHABET.length];
    }
    return out;
}

function lobbyKey(gameId, lobbyClass) {
    return `${gameId}::${lobbyClass}`;
}

/** Vue d'un joueur annoncée aux autres joueurs. La preuve d'entitlements
 *  (opaque pour le node, vérifiée côté client) n'apparaît que si elle existe. */
function playerView(p) {
    const view = { player_uid: p.uid, username: p.username };
    if (p.entitlements) view.entitlements = p.entitlements;
    return view;
}

function rulesFor(lobbyClass) {
    switch (lobbyClass) {
        case 'official':
            return ['ac:strict'];
        case 'modded':
            return ['ac:modded_ok'];
        case 'community':
            return ['ac:relaxed'];
        case 'crack':
            return ['ac:none'];
        case 'cheater':
            return ['ac:internal_only'];
        case 'maintenance':
            return ['maintenance'];
        default:
            return [];
    }
}

/**
 * @param {object} opts { maxPlayers, maxTotalPlayers, maxLobbies }
 */
function validName(value) {
    return typeof value === 'string' && [...value].length <= 48 &&
        !/[\u0000-\u001f\u007f-\u009f\u2028-\u202e\u2066-\u2069\ud800-\udfff]/u.test(value);
}

function newLobbyManager(opts) {
    const lobbies = new Map(); // key -> lobby
    // Index uid -> id du lobby : findInfo / setEntitlements en O(1) au lieu de
    // scanner tous les lobbies à chaque message relayé.
    const lobbyOf = new Map();
    let maxPlayers = opts.maxPlayers; // capacité par lobby (0 = illimité)
    let maxTotalPlayers = opts.maxTotalPlayers || 0; // total node (0 = illimité)
    let maxLobbies = opts.maxLobbies || 0; // nombre de lobbies (0 = illimité)

    /** Compteurs agrégés, sans allocation (API HTTP publique /status). */
    function counts() {
        let players = 0;
        for (const lobby of lobbies.values()) players += lobby.players.size;
        return { lobbies: lobbies.size, players };
    }

    // Control traffic reaches every member, regardless of host relay routing.
    function announce(node_id, status, seconds_remaining) {
        const raw = JSON.stringify({ v: 1, op: 'node_status', payload: {
            node_id, status, seconds_remaining,
        } });
        for (const room of lobbies.values()) broadcastRaw(room.id, null, raw);
    }

    function totalPlayers() {
        let n = 0;
        for (const lobby of lobbies.values()) n += lobby.players.size;
        return n;
    }

    function ensureNodeSlot() {
        if (maxTotalPlayers > 0 && totalPlayers() >= maxTotalPlayers) {
            return { error: 'node_full' };
        }
        return null;
    }

    function getOrCreate(gameId, lobbyClass) {
        const key = lobbyKey(gameId, lobbyClass);
        let lobby = lobbies.get(key);
        if (!lobby) {
            if (maxLobbies > 0 && lobbies.size >= maxLobbies) {
                return null;
            }
            lobby = {
                id: key,
                class: lobbyClass,
                game_id: gameId,
                max_players: maxPlayers,
                players: new Map(), // uid -> {uid, username, tx, entitlements}
                status: LOBBY_STATUS.WAITING,
                code: null,
                private: false,
                client_created: false,
            };
            lobbies.set(key, lobby);
        }
        return lobby;
    }

    function info(gameId, lobbyClass) {
        const key = lobbyKey(gameId, lobbyClass);
        const lobby = lobbies.get(key);
        if (!lobby) return { lobby_id: key, players: [], rules: rulesFor(lobbyClass) };
        return {
            lobby_id: lobby.id,
            players: [...lobby.players.values()].map(playerView),
            rules: rulesFor(lobbyClass),
        };
    }

    function infoOf(lobby) {
        return {
            lobby_id: lobby.id,
            players: [...lobby.players.values()].map(playerView),
            rules: rulesFor(lobby.class),
        };
    }

    function isFull(lobby) {
        return lobby.max_players > 0 && lobby.players.size >= lobby.max_players;
    }

    function findInfo(uid) {
        const id = lobbyOf.get(uid);
        if (id === undefined) return null;
        const lobby = lobbies.get(id);
        if (!lobby || !lobby.players.has(uid)) {
            lobbyOf.delete(uid); // index périmé : on s'auto-répare
            return null;
        }
        return { lobby_id: lobby.id, class: lobby.class };
    }

    function addPlayer(lobby, uid, username, tx) {
        lobby.players.set(uid, { uid, username, tx, entitlements: null });
        lobbyOf.set(uid, lobby.id);
    }

    // Only opt-in, player-created rooms have a manager. In P2P this role
    // controls metadata only. The transport remains all-to-all.
    function configure(id, uid, mode, name, chat = false, shareCode = false, voice = false) {
        const room = lobbies.get(id);
        room.mode = mode;
        room.owner = uid;
        room.name = name;
        room.chat = chat;
        room.voice = voice;
        room.voiceBans = new Map();
        room.shareCode = shareCode;
        room.banned = new Map();
        room.muted = new Map();
    }

    function stateFor(room, uid) {
        return JSON.stringify({ v: 1, op: 'lobby_state', payload: {
            lobby_id: room.id, mode: room.mode, name: room.name, public: !room.private,
            owner_uid: room.owner, host_uid: room.mode === 'host' ? room.owner : null,
            voice_v1: room.voice, voice_banned: room.voiceBans.has(uid),
            moderation_v1: true, chat_v1: room.chat, chat_banned: room.muted.has(uid),
            ...((uid === room.owner || room.shareCode) && room.private ? { code: room.code } : {}),
        } });
    }

    function notify(id, only) {
        const room = lobbies.get(id);
        if (!room?.mode) return;
        for (const [uid, player] of room.players) {
            if (only === undefined || only === uid) player.tx(stateFor(room, uid));
        }
    }

    // Send only to the current owner. Names remain available after departure.
    function sendBans(room) {
        const entries = map => [...map].map(([player_uid, username]) => ({ player_uid, username }));
        room.players.get(room.owner)?.tx(JSON.stringify({ v: 1, op: 'ban_list', payload: {
            lobby_id: room.id, players: entries(room.banned), chat: entries(room.muted), voice: entries(room.voiceBans),
        } }));
    }

    function chat(uid, tx, req) {
        const room = lobbies.get(req?.lobby_id);
        const sender = room?.players.get(uid);
        if (!room?.chat || !sender || sender.tx !== tx) return 'chat_unavailable';
        if (room.muted.has(uid)) return 'chat_banned';
        const text = req.text;
        if (typeof text !== 'string' || text.length > 240 || [...text].length > 120 ||
            !text.trim() || /[\u0000-\u001f\u007f-\u009f\u2028-\u202e\u2066-\u2069\ud800-\udfff]/u.test(text)) return 'bad_chat';
        const now = performance.now();
        if (sender.lastChat !== undefined && now - sender.lastChat < 500) return 'chat_rate';
        sender.lastChat = now;
        broadcastTo(room.id, uid, { v: 1, op: 'chat_message', payload: {
            lobby_id: room.id, from: uid, username: sender.username, text: text.trim(),
        } });
        return null;
    }

    function dedicatedVoice(id) { return lobbies.get(id)?.voice === true; }

    // One 60 ms mono Opus frame. No batching, no echo, no client-provided UID.
    function voice(id, uid, tx, opus) {
        const room = lobbies.get(id);
        const sender = room?.players.get(uid);
        if (!room?.voice || !sender || sender.tx !== tx || !tx.caps?.voice ||
            room.voiceBans.has(uid) || !opus.length || opus.length > 400 ||
            Buffer.byteLength(uid) > 128) return;
        // Allow four packets after a scheduling stall, then 20 per second.
        const now = performance.now();
        const next = Math.max(sender.voiceNext ?? now, now);
        if (next - now > 150) return;
        sender.voiceNext = next + 50;
        const frame = encodeDataRelay(uid, opus, BIN.VOICE_FROM);
        for (const [peer, player] of room.players) {
            if (peer !== uid && player.tx?.caps?.voice) player.tx.sendBinary?.(frame);
        }
    }

    function dedicatedChat(id) { return lobbies.get(id)?.chat === true; }

    function manage(uid, tx, op, req) {
        const room = lobbies.get(req?.lobby_id);
        if (!room?.mode || room.owner !== uid || room.players.get(uid)?.tx !== tx) return 'not_owner';
        if (op === 'update_lobby') {
            if ((req.name === undefined && req.public === undefined) ||
                (req.name !== undefined && !validName(req.name)) ||
                (req.public !== undefined && typeof req.public !== 'boolean')) return 'bad_update';
            if (req.name !== undefined) room.name = req.name.trim();
            if (req.public === true) {
                room.private = false;
                room.code = null;
            } else if (req.public === false && !room.private) {
                let code;
                do { code = generateLobbyCode(); } while (findByCode(code));
                room.code = code;
                room.private = true;
            }
            notify(room.id);
            return null;
        }
        if (room.mode !== 'host') return 'not_host';
        if (op === 'list_bans') { sendBans(room); return null; }
        const target = req.player_uid;
        if (op === 'unban_voice') {
            if (!room.voiceBans.delete(target)) return 'bad_target';
            notify(room.id, target);
            sendBans(room);
            return null;
        }
        if (op === 'unban_player' || op === 'unban_chat') {
            if (!(op === 'unban_player' ? room.banned : room.muted).delete(target)) return 'bad_target';
            if (op === 'unban_chat') notify(room.id, target);
            sendBans(room);
            return null;
        }
        if (target === uid || !room.players.has(target)) return 'bad_target';
        if (op === 'ban_voice') {
            if (!room.voice) return 'voice_unavailable';
            if (room.voiceBans.size >= 4096) return 'ban_limit';
            room.voiceBans.set(target, room.players.get(target).username);
            notify(room.id, target);
            sendBans(room);
            return null;
        }
        if (op === 'ban_chat') {
            if (!room.chat) return 'chat_unavailable';
            if (room.muted.size >= 4096) return 'ban_limit';
            room.muted.set(target, room.players.get(target).username);
            notify(room.id, target);
            sendBans(room);
            return null;
        }
        if (op !== 'kick_player' && op !== 'ban_player') return 'bad_update';
        if (op === 'ban_player') {
            if (room.banned.size >= 4096) return 'ban_limit';
            room.banned.set(target, room.players.get(target).username);
            sendBans(room);
        }
        const player = kick(room.id, target);
        player.tx(JSON.stringify({ v: 1, op: 'kicked', payload: {
            lobby_id: room.id, reason: op === 'ban_player' ? 'banned' : 'kicked',
        } }));
        broadcastTo(room.id, target, { v: 1, op: 'player_left', payload: {
            lobby_id: room.id, player_uid: target,
        } });
        return null;
    }

    function routes(id, from, to) {
        const room = lobbies.get(id);
        return room?.mode !== 'host' || from === room.owner || to === room.owner;
    }

    function removePlayer(lobby, uid) {
        lobby.players.delete(uid);
        if (lobbyOf.get(uid) === lobby.id) lobbyOf.delete(uid);
        if (lobby.players.size === 0) lobbies.delete(lobby.id);
        else if (lobby.owner === uid) {
            lobby.owner = [...lobby.players.keys()].sort()[0];
            notify(lobby.id);
        }
    }

    function findByCode(code) {
        const wanted = String(code || '').trim().toUpperCase();
        if (!wanted) return null;
        for (const lobby of lobbies.values()) {
            if (lobby.code && lobby.code === wanted) return lobby;
        }
        return null;
    }

    function join(gameId, lobbyClass, uid, username, tx) {
        if (findInfo(uid)) return { error: 'already_joined' };
        const slot = ensureNodeSlot();
        if (slot) return slot;
        const lobby = getOrCreate(gameId, lobbyClass);
        if (!lobby) return { error: 'lobby_limit' };
        if (isFull(lobby)) return { error: 'full' };
        addPlayer(lobby, uid, username, tx);
        effectiveStatus(lobby);
        return {
            error: null,
            outcome: info(gameId, lobbyClass),
            moved: false,
            class: lobbyClass,
            max_players: lobby.max_players,
            code: lobby.code || null,
        };
    }

    /** Capacité d'un lobby créé par un joueur : valeur demandée bornée par la
     *  limite admin par lobby (0 = illimité) puis par le plafond absolu. */
    function createdCapacity(requestedMax) {
        const hardCap = maxPlayers > 0 ? Math.min(maxPlayers, MAX_PRIVATE_PLAYERS) : MAX_PRIVATE_PLAYERS;
        if (requestedMax === undefined || requestedMax === null) return hardCap;
        return Math.min(Math.max(Math.trunc(requestedMax), 1), hardCap);
    }

    /** Crée un lobby PRIVÉ (code à 6 caractères) et y place le créateur. */
    function createPrivate(gameId, lobbyClass, uid, username, tx, requestedMax) {
        if (findInfo(uid)) return { error: 'already_joined' };
        const slot = ensureNodeSlot();
        if (slot) return slot;
        if (maxLobbies > 0 && lobbies.size >= maxLobbies) return { error: 'lobby_limit' };

        const capacity = createdCapacity(requestedMax);

        let code;
        do {
            code = generateLobbyCode();
        } while (findByCode(code));

        // ID sans rapport avec le code : la possession de l'ID ne doit jamais
        // permettre de rejoindre le lobby (seul le code le permet).
        const lobby = {
            id: `private::${crypto.randomUUID()}`,
            class: lobbyClass,
            game_id: gameId,
            max_players: capacity,
            players: new Map(),
            status: LOBBY_STATUS.WAITING,
            code,
            private: true,
            client_created: true,
        };
        addPlayer(lobby, uid, username, tx);
        lobbies.set(lobby.id, lobby);

        return {
            error: null,
            code,
            outcome: infoOf(lobby),
            moved: false,
            class: lobbyClass,
            max_players: capacity,
        };
    }

    /** Crée un lobby PUBLIC avec la capacité demandée et y place le créateur.
     *  Aucun code : le lobby est listé par MAIN et se rejoint par `room_id`. */
    function createPublic(gameId, lobbyClass, uid, username, tx, requestedMax) {
        if (findInfo(uid)) return { error: 'already_joined' };
        const slot = ensureNodeSlot();
        if (slot) return slot;
        if (maxLobbies > 0 && lobbies.size >= maxLobbies) return { error: 'lobby_limit' };

        const capacity = createdCapacity(requestedMax);
        // ID distinct du `game::class` du lobby par défaut : les deux coexistent.
        const lobby = {
            id: `public::${crypto.randomUUID()}`,
            class: lobbyClass,
            game_id: gameId,
            max_players: capacity,
            players: new Map(),
            status: LOBBY_STATUS.WAITING,
            code: null,
            private: false,
            client_created: true,
        };
        addPlayer(lobby, uid, username, tx);
        lobbies.set(lobby.id, lobby);

        return {
            error: null,
            code: null,
            outcome: infoOf(lobby),
            moved: false,
            class: lobbyClass,
            max_players: capacity,
        };
    }

    /** Rejoint le lobby dont le code est fourni (lobby privé). */
    function joinByCode(code, gameId, uid, username, tx, allowed = () => true) {
        const lobby = findByCode(code);
        if (!lobby || !allowed(lobby.class, lobby.mode)) return { error: 'not_found' };
        // Le code a été prouvé ci-dessus : accès autorisé même si privé.
        return joinCore(lobby.id, gameId, uid, username, tx, false);
    }

    /** Rejoint un lobby précis par son ID (issue du listing MAIN).
     *  Un lobby PRIVÉ n'est jamais joinable par son ID : seul son code l'est. */
    function joinInvited(lobbyId, sender, gameId, uid, username, tx, allowed) {
        const lobby = lobbies.get(lobbyId);
        if (!lobby || !lobby.players.has(sender) || !allowed(lobby.class, lobby.mode)) return { error: 'not_found' };
        return joinCore(lobbyId, gameId, uid, username, tx, false);
    }

    function joinSpecific(lobbyId, gameId, uid, username, tx, allowed = () => true) {
        const lobby = lobbies.get(lobbyId);
        if (!lobby || !allowed(lobby.class, lobby.mode)) return { error: 'not_found' };
        return joinCore(lobbyId, gameId, uid, username, tx, true);
    }

    /** Cœur du join par ID. `publicOnly` interdit l'accès aux lobbies privés :
     *  l'ID (UUID) peut fuiter — logs, rapports, messages lobby_info. */
    function joinCore(lobbyId, gameId, uid, username, tx, publicOnly) {
        if (findInfo(uid)) return { error: 'already_joined' };
        const slot = ensureNodeSlot();
        if (slot) return slot;
        const lobby = lobbies.get(lobbyId);
        if (!lobby || lobby.game_id !== gameId) return { error: 'not_found' };
        if (lobby.banned?.has(uid)) return { error: 'lobby_banned' };
        if (publicOnly && lobby.private) return { error: 'not_found' };
        if (isFull(lobby)) return { error: 'full' };
        addPlayer(lobby, uid, username, tx);
        effectiveStatus(lobby);
        return {
            error: null,
            outcome: infoOf(lobby),
            moved: false,
            class: lobby.class,
            max_players: lobby.max_players,
            code: lobby.code || null,
        };
    }

    function joinUnauth(gameId, uid, username, tx, minCrack) {
        const crackKey = lobbyKey(gameId, 'crack');
        const cheaterKey = lobbyKey(gameId, 'cheater');
        const crackCount = lobbies.get(crackKey) ? lobbies.get(crackKey).players.size : 0;
        let lobbyClass;
        if (crackCount >= minCrack) {
            lobbyClass = 'crack';
        } else if (lobbies.has(cheaterKey) && lobbies.get(cheaterKey).players.size > 0) {
            lobbyClass = 'cheater';
        } else {
            lobbyClass = 'crack';
        }
        const res = join(gameId, lobbyClass, uid, username, tx);
        if (res.error) return res;
        return { ...res, moved: lobbyClass !== 'crack' };
    }

    function effectiveStatus(lobby) {
        if (lobby.max_players > 0 && lobby.players.size >= lobby.max_players) {
            lobby.status = LOBBY_STATUS.FULL;
        } else if (lobby.status === LOBBY_STATUS.FULL) {
            lobby.status = LOBBY_STATUS.WAITING;
        }
        return lobby.status;
    }

    /** Retire un joueur ; renvoie {lobby_id, class, game_id} ou null. */
    function ownsConnection(uid, tx) {
        const lobby = lobbies.get(lobbyOf.get(uid));
        return !!lobby && lobby.players.get(uid)?.tx === tx;
    }
    function leave(uid) {
        const f = findInfo(uid);
        if (!f) return null;
        const lobby = lobbies.get(f.lobby_id);
        const gameId = lobby ? lobby.game_id : '';
        if (lobby) removePlayer(lobby, uid);
        return { lobby_id: f.lobby_id, class: f.class, game_id: gameId };
    }

    function setStatus(lobbyId, status) {
        const lobby = lobbies.get(lobbyId);
        if (lobby) lobby.status = status;
    }

    function applyPresence(uid, lobbyId, state) {
        let status;
        if (state === 'in_game') status = LOBBY_STATUS.IN_GAME;
        else if (state === 'waiting') status = LOBBY_STATUS.WAITING;
        else if (state === 'maintenance') status = LOBBY_STATUS.MAINTENANCE;
        else return false;
        const cur = findInfo(uid);
        if (!cur || cur.lobby_id !== lobbyId) return false;
        setStatus(lobbyId, status);
        return true;
    }

    function snapshot() {
        const out = [];
        for (const lobby of lobbies.values()) {
            let s = lobby.status;
            if (lobby.max_players > 0 && lobby.players.size >= lobby.max_players) s = LOBBY_STATUS.FULL;
            else if (s === LOBBY_STATUS.FULL) s = LOBBY_STATUS.WAITING;
            out.push({
                lobby_id: lobby.id,
                game_id: lobby.game_id,
                class: lobby.class,
                players: lobby.players.size,
                max_players: lobby.max_players,
                status: s,
                // `private` oui, mais JAMAIS le code : il ne quitte pas le node.
                private: !!lobby.private,
                ...(lobby.mode ? { mode: lobby.mode, name: lobby.name } : {}),
                player_list: [...lobby.players.values()].map((p) => ({
                    player_uid: p.uid,
                    username: p.username,
                })),
            });
        }
        return out;
    }

    function limits() {
        return {
            max_players: maxTotalPlayers,
            max_players_per_lobby: maxPlayers,
            max_lobbies: maxLobbies,
        };
    }

    /** Remplace les limites à chaud (ordre `set_limits` de MAIN). */
    function setLimits(next) {
        maxPlayers = Math.max(0, Number(next.max_players_per_lobby) || 0);
        maxTotalPlayers = Math.max(0, Number(next.max_players) || 0);
        maxLobbies = Math.max(0, Number(next.max_lobbies) || 0);
        for (const lobby of lobbies.values()) {
            if (lobby.client_created) {
                if (maxPlayers > 0) lobby.max_players = Math.min(lobby.max_players, maxPlayers);
            } else {
                lobby.max_players = maxPlayers;
                effectiveStatus(lobby);
            }
        }
    }

    /** Retire un joueur d'un lobby précis (action admin). Renvoie le joueur. */
    function kick(lobbyId, uid) {
        const lobby = lobbies.get(lobbyId);
        if (!lobby) return null;
        const player = lobby.players.get(uid);
        if (!player) return null;
        removePlayer(lobby, uid);
        return player;
    }

    /** Supprime un lobby entier (action admin) et renvoie ses joueurs. */
    function deleteLobby(lobbyId) {
        const lobby = lobbies.get(lobbyId);
        if (!lobby) return null;
        lobbies.delete(lobbyId);
        for (const uid of lobby.players.keys()) {
            if (lobbyOf.get(uid) === lobbyId) lobbyOf.delete(uid);
        }
        return [...lobby.players.values()];
    }

    /** Attache (ou efface avec `null`) la preuve d'entitlements d'un joueur
     *  déjà présent dans un lobby. Le node ne la vérifie jamais. */
    function setEntitlements(uid, entitlements) {
        const lobby = lobbies.get(lobbyOf.get(uid));
        const p = lobby && lobby.players.get(uid);
        if (!p) return false;
        p.entitlements = entitlements;
        return true;
    }

    /** Joueurs d'un lobby, preuves comprises (`lobby_info`, `player_joined`). */
    function playersOf(lobbyId) {
        const lobby = lobbies.get(lobbyId);
        return lobby ? [...lobby.players.values()].map(playerView) : null;
    }

    function broadcastTo(lobbyId, excludeUid, msg) {
        broadcastRaw(lobbyId, excludeUid, JSON.stringify(msg));
    }

    /** Diffuse un message DÉJÀ sérialisé : une seule sérialisation JSON et un
     *  seul encodage de frame WebSocket pour tous les destinataires. */
    function broadcastRaw(lobbyId, excludeUid, json, relay = false) {
        const lobby = lobbies.get(lobbyId);
        if (!lobby) return;
        let frame = null;
        let text = null;
        for (const [uid, player] of lobby.players) {
            if (uid === excludeUid || !player.tx || (relay && !routes(lobbyId, excludeUid, uid))) continue;
            if (typeof player.tx.sendFrame === 'function') {
                // Transport intégré : frame WS encodée une seule fois.
                if (frame === null) frame = encodeTextFrame(json);
                player.tx.sendFrame(frame);
            } else if (typeof player.tx.sendText === 'function') {
                // Transport `ws` : Buffer UTF-8 converti une seule fois.
                if (text === null) text = Buffer.from(json, 'utf8');
                player.tx.sendText(text);
            } else {
                player.tx(json);
            }
        }
    }

    /** Diffuse une trame binaire (déjà encodée) aux seuls clients `binary`. */
    function broadcastBinary(lobbyId, excludeUid, buf) {
        const lobby = lobbies.get(lobbyId);
        if (!lobby) return;
        let frame = null;
        for (const [uid, player] of lobby.players) {
            const tx = player.tx;
            if (uid === excludeUid || !routes(lobbyId, excludeUid, uid) || !tx || typeof tx.sendBinary !== 'function') continue;
            if (!(tx.caps && tx.caps.binary)) continue;
            if (typeof tx.sendFrame === 'function') {
                if (frame === null) frame = encodeBinaryFrame(buf);
                tx.sendFrame(frame);
            } else {
                tx.sendBinary(buf);
            }
        }
    }

    /** Membres d'un lobby (Map uid → joueur), lecture seule. */
    function membersOf(lobbyId) {
        const lobby = lobbies.get(lobbyId);
        return lobby ? lobby.players : null;
    }

    return {
        join,
        configure, manage, notify, routes, validName, chat, dedicatedChat, voice, dedicatedVoice,
        joinUnauth,
        createPrivate,
        createPublic,
        joinByCode,
        joinSpecific,
        joinInvited,
        findByCode,
        leave,
        ownsConnection,
        findInfo,
        info,
        snapshot,
        counts,
        totalPlayers,
        announce,
        broadcastTo,
        broadcastRaw,
        broadcastBinary,
        membersOf,
        setEntitlements,
        playersOf,
        applyPresence,
        setStatus,
        limits,
        setLimits,
        kick,
        deleteLobby,
    };
}

function newId() {
    return crypto.randomUUID();
}

module.exports = {
    newLobbyManager,
    lobbyKey,
    rulesFor,
    LOBBY_STATUS,
    LOBBY_CODE_LEN,
    LOBBY_CODE_ALPHABET,
    MAX_PRIVATE_PLAYERS,
    generateLobbyCode,
    newId,
};