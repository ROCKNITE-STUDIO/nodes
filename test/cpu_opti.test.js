'use strict';

// Optimisations CPU : index uid→lobby, broadcast à frame unique, relay sans
// double sérialisation, mode --beta (heartbeat global, version suffixée).

const assert = require('node:assert/strict');
const { test } = require('node:test');

const { newLobbyManager } = require('../src/lobby');
const { WebSocketClient, encodeTextFrame } = require('../src/ws');
const { serveClients } = require('../src/server');
const { newMetrics } = require('../src/metrics');

const noop = () => {};

test('index uid→lobby : join / leave / kick / delete restent cohérents', () => {
    const m = newLobbyManager({ maxPlayers: 8 });
    assert.equal(m.join('g', 'crack', 'u1', 'a', noop).error, null);
    assert.equal(m.join('g', 'crack', 'u2', 'b', noop).error, null);
    assert.equal(m.findInfo('u1').lobby_id, 'g::crack');
    assert.equal(m.join('g', 'crack', 'u1', 'a', noop).error, 'already_joined');

    assert.ok(m.setEntitlements('u2', { ok: 1 }));
    assert.deepEqual(m.playersOf('g::crack').find((p) => p.player_uid === 'u2').entitlements, { ok: 1 });

    assert.equal(m.leave('u1').lobby_id, 'g::crack');
    assert.equal(m.findInfo('u1'), null);
    assert.ok(m.kick('g::crack', 'u2'));
    assert.equal(m.findInfo('u2'), null);
    assert.equal(m.snapshot().length, 0); // lobby vide supprimé

    const p = m.createPublic('g', 'crack', 'h', 'hôte', noop, 4);
    m.joinSpecific(p.outcome.lobby_id, 'g', 'v', 'v', noop);
    assert.equal(m.deleteLobby(p.outcome.lobby_id).length, 2);
    assert.equal(m.findInfo('h'), null);
    assert.equal(m.findInfo('v'), null);
    assert.equal(m.join('g', 'crack', 'h', 'hôte', noop).error, null); // peut rejoindre à nouveau
});

test('broadcastRaw : une seule frame partagée par tous les destinataires', () => {
    const m = newLobbyManager({ maxPlayers: 8 });
    const got = [];
    const mk = (name) => {
        const tx = () => assert.fail('chemin texte non attendu');
        tx.sendFrame = (f) => got.push([name, f]);
        return tx;
    };
    m.join('g', 'crack', 'a', 'a', mk('a'));
    m.join('g', 'crack', 'b', 'b', mk('b'));
    m.join('g', 'crack', 'c', 'c', mk('c'));
    m.broadcastRaw('g::crack', 'a', '{"x":1}');
    assert.deepEqual(got.map((g) => g[0]), ['b', 'c']);
    assert.equal(got[0][1], got[1][1]); // même Buffer
    assert.deepEqual(got[0][1], encodeTextFrame('{"x":1}'));
});

async function runNode({ beta }) {
    const config = {
        node_id: 't', name: 't', version: 21, beta, games: ['generic'], trust: 'community',
        listen: '127.0.0.1:0', max_players: 64, max_total_players: 0, max_lobbies: 0,
        client_ping_interval: 25, client_idle_timeout: 90, min_crack_players: 3, max_relay_bytes: 65536,
        transport: beta ? 'ws' : 'builtin',
    };
    let state;
    const wss = serveClients({ config, metrics: newMetrics(), mainApi: {}, onListen: (s) => { state = s; } });
    await new Promise((r) => wss.server.once('listening', r));
    const port = wss.server.address().port;

    const open = async () => {
        const c = new WebSocketClient(`ws://127.0.0.1:${port}/ws`);
        const inbox = [];
        c.onMessage = (t) => inbox.push(JSON.parse(t));
        await c.connect();
        return { c, inbox };
    };
    const waitFor = async (inbox, op) => {
        for (let i = 0; i < 100; i++) {
            const m = inbox.find((x) => x.op === op);
            if (m) return m;
            await new Promise((r) => setTimeout(r, 10));
        }
        throw new Error(`timeout ${op}`);
    };
    return { wss, state, open, waitFor };
}

for (const beta of [false, true]) {
    test(`relay bout en bout (${beta ? 'beta' : 'stable'}) : enveloppe identique, émetteur exclu`, async () => {
        const { wss, state, open, waitFor } = await runNode({ beta });
        const A = await open();
        const B = await open();
        for (const [cl, nick] of [[A, 'alice'], [B, 'bobby']]) {
            cl.c.send(JSON.stringify({ v: 1, op: 'hello', payload: { game_id: 'generic' } }));
            await waitFor(cl.inbox, 'hello_ack');
            cl.c.send(JSON.stringify({ v: 1, op: 'join', payload: { game_id: 'generic', username: nick } }));
            await waitFor(cl.inbox, 'lobby_info');
        }
        const lobbyId = A.inbox.find((m) => m.op === 'lobby_info').payload.lobby_id;
        const data = { pos: [1, 2, 3], msg: 'é€😀' };
        A.c.send(JSON.stringify({ v: 1, op: 'relay', payload: { lobby_id: lobbyId, data } }));
        const relayed = await waitFor(B.inbox, 'data_relay');
        assert.equal(relayed.v, 1);
        assert.equal(relayed.payload.lobby_id, lobbyId);
        assert.equal(relayed.payload.from, A.inbox.find((m) => m.op === 'lobby_info').payload.player_uid);
        assert.deepEqual(relayed.payload.data, data);
        await new Promise((r) => setTimeout(r, 50));
        assert.equal(A.inbox.filter((m) => m.op === 'data_relay').length, 0);
        assert.equal(state.lobbies.totalPlayers(), 2);

        A.c.socket.destroy();
        B.c.socket.destroy();
        await new Promise((r) => setTimeout(r, 20));
        wss.server.close();
    });
}

test('config --beta : version numérique conservée, libellé v21-beta, nom suffixé', () => {
    const saved = { argv: process.argv.slice(), v: process.env.NODE_VERSION, n: process.env.NODE_NAME };
    process.env.NODE_VERSION = '21';
    process.env.NODE_NAME = 'Rocknite EU';
    try {
        delete require.cache[require.resolve('../src/config')];
        process.argv = [...saved.argv, '--beta'];
        const beta = require('../src/config').loadConfig();
        assert.equal(beta.beta, true);
        assert.equal(beta.version, 21);
        assert.equal(beta.version_label, 'v21-beta');
        assert.equal(beta.name, 'Rocknite EU [v21-beta]');
        assert.equal(beta.control_register().build, 'v21-beta');
        assert.equal(typeof beta.control_register().version, 'number');

        process.argv = saved.argv;
        const stable = require('../src/config').loadConfig();
        assert.equal(stable.beta, false);
        assert.equal(stable.version_label, 'v21');
        assert.equal(stable.name, 'Rocknite EU');
        // transport : builtin par défaut, ws sur demande (BETA_TRANSPORT = ancien nom)
        assert.equal(stable.transport, 'builtin');
        process.env.NODE_TRANSPORT = 'ws';
        assert.equal(require('../src/config').loadConfig().transport, 'ws');
        delete process.env.NODE_TRANSPORT;
        process.env.BETA_TRANSPORT = 'ws';
        assert.equal(require('../src/config').loadConfig().transport, 'ws');
    } finally {
        delete process.env.NODE_TRANSPORT;
        delete process.env.BETA_TRANSPORT;
        process.argv = saved.argv;
        if (saved.v === undefined) delete process.env.NODE_VERSION; else process.env.NODE_VERSION = saved.v;
        if (saved.n === undefined) delete process.env.NODE_NAME; else process.env.NODE_NAME = saved.n;
    }
});
