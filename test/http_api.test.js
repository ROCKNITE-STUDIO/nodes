'use strict';

// API HTTP publique du node : /healthz et /status, sur le même port que le WS.

const assert = require('node:assert/strict');
const { test } = require('node:test');

const { serveClients } = require('../src/server');
const { newMetrics } = require('../src/metrics');
const { WebSocketClient } = require('../src/ws');

let hasWsLib = true;
try {
    require('ws');
} catch (_) {
    hasWsLib = false;
}

async function start(transport, extra = {}, metrics = newMetrics(), mainApi = {}) {
    const config = {
        node_id: 'eu-fr-1', name: 'Node EU', region: 'eu', trust: 'official', version: 21,
        version_label: 'v21', beta: false, games: ['generic'], listen: '127.0.0.1:0',
        max_players: 64, max_total_players: 200, max_lobbies: 0, client_ping_interval: 25,
        client_idle_timeout: 90, min_crack_players: 3, max_relay_bytes: 65536, batch_hz: 30,
        transport, http_status: true, ...extra,
    };
    const wss = serveClients({ config, metrics, mainApi, onListen: () => {} });
    await new Promise((r) => wss.server.once('listening', r));
    return { wss, metrics, base: `http://127.0.0.1:${wss.server.address().port}`, port: wss.server.address().port };
}

for (const transport of ['builtin', 'ws']) {
    const skip = transport === 'ws' && !hasWsLib ? 'paquet `ws` non installé' : false;

    for (const reason of ['revoked', 'ban']) {
        test(`[${transport}] closes delegated sessions after ${reason}`, { skip }, async t => {
            let restricted = false;
            const mainApi = {
                async validate(token, game_id) {
                    return {
                        valid: !restricted || reason === 'ban',
                        global_restriction: restricted && reason === 'ban' ? 'ban' : null,
                        player_uid: 'user', username: 'test', game_id, lobby_class: 'official',
                        expires_at: Math.floor(Date.now() / 1000) + 60,
                    };
                },
            };
            const n = await start(transport, { client_ping_interval: 1 }, newMetrics(), mainApi);
            t.after(() => n.wss.server.close());
            const client = new WebSocketClient(`ws://127.0.0.1:${n.port}/ws`);
            let closed = false;
            client.onMessage = raw => {
                if (JSON.parse(raw).op === 'auth_ok') restricted = true;
            };
            client.onClose = () => { closed = true; };
            await client.connect();
            t.after(() => client.socket.destroy());
            client.send(JSON.stringify({ v: 1, op: 'hello', payload: { game_id: 'generic' } }));
            client.send(JSON.stringify({ v: 1, op: 'auth', payload: { token: 'ron_d_test' } }));
            for (let i = 0; i < 80 && !closed; i++) await new Promise(resolve => setTimeout(resolve, 50));
            assert.ok(restricted);
            assert.ok(closed);
        });
    }

    test(`[${transport}] /healthz et /status`, { skip }, async () => {
        const n = await start(transport);
        const h = await fetch(`${n.base}/healthz`);
        assert.equal(h.status, 200);
        assert.deepEqual(await h.json(), { status: 'ok' });
        assert.equal(h.headers.get('access-control-allow-origin'), '*');
        assert.equal(h.headers.get('cache-control'), 'no-store');

        const s = await fetch(`${n.base}/status?x=1`);
        const st = await s.json();
        assert.equal(s.status, 200);
        assert.equal(st.status, 'online');
        assert.equal(st.node_id, 'eu-fr-1');
        assert.equal(st.version, 21);
        assert.equal(st.version_label, 'v21');
        assert.equal(st.players, 0);
        assert.equal(st.lobbies, 0);
        assert.equal(st.max_players, 200);
        assert.equal(st.main_connected, false);
        assert.equal(st.transport, transport);
        assert.deepEqual(st.caps, { batch: true, binary: true, batch_hz: 30 });
        assert.ok(st.uptime_s >= 0 && st.server_ts > 1_700_000_000);
        // aucune donnée de joueur / lobby / secret dans la réponse
        assert.deepEqual(Object.keys(st).filter((k) => /player_|lobby_|token|key|url|username|uid/.test(k)), []);

        n.metrics.mainConnectionStatus = 1;
        assert.equal((await (await fetch(`${n.base}/status`)).json()).main_connected, true);
        n.wss.server.close();
    });

    test(`[${transport}] HEAD, OPTIONS, 404, 405 ; le WebSocket marche toujours`, { skip }, async () => {
        const n = await start(transport);
        const head = await fetch(`${n.base}/healthz`, { method: 'HEAD' });
        assert.equal(head.status, 200);
        assert.equal(await head.text(), '');
        const opt = await fetch(`${n.base}/status`, { method: 'OPTIONS' });
        assert.equal(opt.status, 204);
        assert.match(opt.headers.get('access-control-allow-methods'), /GET/);
        assert.equal((await fetch(`${n.base}/nope`)).status, 404);
        const post = await fetch(`${n.base}/status`, { method: 'POST' });
        assert.equal(post.status, 405);
        assert.equal((await fetch(`${n.base}/healthz/`)).status, 200);

        // un client WS se connecte et joue sur le même port ; /status compte le joueur
        const c = new WebSocketClient(`ws://127.0.0.1:${n.port}/ws`);
        const inbox = [];
        c.onMessage = (t) => inbox.push(JSON.parse(t));
        await c.connect();
        c.send(JSON.stringify({ v: 1, op: 'hello', payload: { game_id: 'generic' } }));
        c.send(JSON.stringify({ v: 1, op: 'join', payload: { game_id: 'generic', username: 'alice' } }));
        for (let i = 0; i < 100 && !inbox.find((m) => m.op === 'lobby_info'); i++) await new Promise((r) => setTimeout(r, 10));
        assert.ok(inbox.find((m) => m.op === 'lobby_info'));
        const st = await (await fetch(`${n.base}/status`)).json();
        assert.equal(st.players, 1);
        assert.equal(st.lobbies, 1);
        assert.ok(!JSON.stringify(st).includes('alice'));
        c.socket.destroy();
        n.wss.server.close();
    });

    test(`[${transport}] opt-in telemetry counts client payloads and stays private`, { skip }, async (t) => {
        assert.equal(newMetrics(false).snapshot().resources, undefined);
        const metrics = newMetrics(true);
        const n = await start(transport, {}, metrics);
        t.after(() => n.wss.server.close());
        const first = metrics.snapshot().resources;
        assert.ok(first.rss_bytes > 0);
        assert.equal(first.cpu_percent, null);
        assert.equal(first.rx_bytes_per_sec, null);

        const c = new WebSocketClient(`ws://127.0.0.1:${n.port}/ws`);
        await c.connect();
        t.after(() => c.socket.destroy());
        const pong = new Promise(resolve => { c.onMessage = resolve; });
        const ping = JSON.stringify({ v: 1, op: 'ping', payload: { ts: 42 } });
        c.send(ping);
        const reply = await pong;
        assert.equal(JSON.parse(reply).op, 'pong');
        assert.equal(metrics.receivedBytes, Buffer.byteLength(ping));
        assert.equal(metrics.sentBytes, Buffer.byteLength(reply));
        await new Promise(resolve => setTimeout(resolve, 1050));
        const latest = metrics.snapshot().resources;
        assert.ok(latest.cpu_percent >= 0);
        assert.ok(latest.rx_bytes_per_sec > 0);
        assert.ok(latest.tx_bytes_per_sec > 0);
        const status = await (await fetch(`${n.base}/status`)).json();
        assert.equal(status.resources, undefined);
    });

    test(`[${transport}] NODE_HTTP_STATUS=0 : API coupée (404)`, { skip }, async () => {
        const n = await start(transport, { http_status: false });
        assert.equal((await fetch(`${n.base}/healthz`)).status, 404);
        assert.equal((await fetch(`${n.base}/status`)).status, 404);
        n.wss.server.close();
    });
}
