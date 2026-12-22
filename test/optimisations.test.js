'use strict';

// Optimisations réseau (tous les nodes) : relay binaire opt-in, batching « dernier
// message par émetteur et par tick », sur le transport intégré et sur `ws` (+bufferutil).

const assert = require('node:assert/strict');
const { test } = require('node:test');

let WebSocket = null;
try {
    WebSocket = require('ws');
} catch (_) {
    /* paquet optionnel absent : tests ignorés */
}
const skip = WebSocket ? false : 'paquet `ws` non installé';
const TRANSPORTS = ['ws', 'builtin'];
let TRANSPORT = 'ws';

const { serveClients } = require('../src/server');
const { newMetrics } = require('../src/metrics');
const { BIN } = require('../src/binary');

async function startNode(extra = {}) {
    const config = {
        transport: TRANSPORT, node_id: 't', name: 't', version: 21, beta: false, batch_hz: 30, games: ['generic'],
        trust: 'community', listen: '127.0.0.1:0', max_players: 64, max_total_players: 0,
        max_lobbies: 0, client_ping_interval: 25, client_idle_timeout: 90, min_crack_players: 3,
        max_relay_bytes: 1024, ...extra,
    };
    const wss = serveClients({ config, metrics: newMetrics(), mainApi: {}, onListen: () => {} });
    await new Promise((r) => wss.server.once('listening', r));
    return { wss, port: wss.server.address().port };
}

async function client(port, hello = {}, autoJoin = true) {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
    const text = [];
    const bin = [];
    ws.on('message', (d, isBinary) => (isBinary ? bin : text).push(isBinary ? Buffer.from(d) : JSON.parse(d.toString())));
    await new Promise((r) => ws.once('open', r));
    const c = { ws, text, bin, nick: hello.nick };
    c.json = (op, payload) => ws.send(JSON.stringify({ v: 1, op, payload }));
    c.wait = async (pred, ms = 1500) => {
        for (let t = 0; t < ms; t += 10) {
            const hit = pred();
            if (hit) return hit;
            await new Promise((r) => setTimeout(r, 10));
        }
        throw new Error('timeout');
    };
    c.json('hello', { game_id: 'generic', ...hello });
    c.ack = await c.wait(() => text.find((m) => m.op === 'hello_ack'));
    if (!autoJoin) return c;
    c.json('join', { game_id: 'generic', username: hello.nick || 'player' });
    c.info = await c.wait(() => text.find((m) => m.op === 'lobby_info'));
    c.lobby = c.info.payload.lobby_id;
    c.uid = c.info.payload.player_uid;
    return c;
}

const stop = (node, ...cs) => {
    for (const c of cs) c.ws.terminate();
    node.wss.server.close();
};

for (const tr of TRANSPORTS) test(`[${tr}] hello_ack annonce les capacités négociées (opt-in)`, { skip }, async () => {
    TRANSPORT = tr;
    const node = await startNode();
    const plain = await client(node.port, { nick: 'plain' });
    const fancy = await client(node.port, { nick: 'fancy', binary: true, batch: true });
    assert.equal(plain.ack.payload.caps, undefined); // rien demandé → ack inchangé
    assert.deepEqual(fancy.ack.payload.caps, { binary: true, batch: true, batch_hz: 30 });
    assert.equal(fancy.ack.payload.version, 21); // reste numérique
    stop(node, plain, fancy);
});

for (const tr of TRANSPORTS) test(`[${tr}] relay binaire : livré aux seuls clients binary, blob opaque, jamais à soi`, { skip }, async () => {
    TRANSPORT = tr;
    const node = await startNode();
    const a = await client(node.port, { nick: 'aaa', binary: true });
    const b = await client(node.port, { nick: 'bbb', binary: true });
    const j = await client(node.port, { nick: 'jjj' }); // JSON seulement
    const payload = Buffer.from([9, 8, 7, 0, 255]);
    a.ws.send(Buffer.concat([Buffer.from([BIN.RELAY]), payload]), { binary: true });
    const got = await b.wait(() => b.bin[0]);
    assert.equal(got[0], BIN.DATA_RELAY);
    const uidLen = got[1];
    assert.equal(got.subarray(2, 2 + uidLen).toString(), a.uid);
    assert.deepEqual(got.subarray(2 + uidLen), payload);
    await new Promise((r) => setTimeout(r, 60));
    assert.equal(a.bin.length, 0);
    assert.equal(j.bin.length, 0);
    stop(node, a, b, j);
});

for (const tr of TRANSPORTS) test(`[${tr}] binaire non négocié ou trop gros : erreur`, { skip }, async () => {
    TRANSPORT = tr;
    const node = await startNode();
    const j = await client(node.port, { nick: 'jjj' });
    j.ws.send(Buffer.from([BIN.RELAY, 1]), { binary: true });
    const e1 = await j.wait(() => j.text.find((m) => m.op === 'error'));
    assert.equal(e1.payload.code, 'binary_not_negotiated');

    const b = await client(node.port, { nick: 'bbb', binary: true });
    b.ws.send(Buffer.alloc(2000, 1), { binary: true });
    const e2 = await b.wait(() => b.text.find((m) => m.op === 'error'));
    assert.equal(e2.payload.code, 'relay_too_large');
    stop(node, j, b);
});

for (const tr of TRANSPORTS) test(`[${tr}] batching JSON : dernier message par émetteur et par tick, batch ou individuel selon le client`, { skip }, async () => {
    TRANSPORT = tr;
    const node = await startNode();
    const a = await client(node.port, { nick: 'aaa', batch: true });
    const b = await client(node.port, { nick: 'bbb', batch: true });
    const c = await client(node.port, { nick: 'ccc' }); // pas de batch
    for (let i = 0; i < 10; i++) {
        a.json('relay', { lobby_id: a.lobby, batch: true, data: { x: i } });
    }
    const batch = await b.wait(() => b.text.find((m) => m.op === 'data_relay_batch'));
    assert.equal(batch.payload.items.length, 1);
    assert.deepEqual(batch.payload.items[0], { from: a.uid, data: { x: 9 } }); // latest wins
    const single = await c.wait(() => c.text.find((m) => m.op === 'data_relay'));
    assert.deepEqual(single.payload.data, { x: 9 });
    assert.equal(single.payload.from, a.uid);
    await new Promise((r) => setTimeout(r, 100));
    assert.equal(b.text.filter((m) => m.op === 'data_relay_batch').length, 1);
    assert.equal(c.text.filter((m) => m.op === 'data_relay').length, 1);
    assert.equal(a.text.filter((m) => /data_relay/.test(m.op)).length, 0);

    // sans `batch: true` : immédiat, non coalescé
    for (let i = 0; i < 3; i++) a.json('relay', { lobby_id: a.lobby, data: { e: i } });
    await c.wait(() => c.text.filter((m) => m.op === 'data_relay' && m.payload.data.e !== undefined).length === 3);
    stop(node, a, b, c);
});

for (const tr of TRANSPORTS) test(`[${tr}] batching : plusieurs émetteurs dans une même trame, binaire inclus`, { skip }, async () => {
    TRANSPORT = tr;
    const node = await startNode();
    const a = await client(node.port, { nick: 'aaa', binary: true, batch: true });
    const b = await client(node.port, { nick: 'bbb', binary: true, batch: true });
    const c = await client(node.port, { nick: 'ccc', binary: true, batch: true });
    a.ws.send(Buffer.from([BIN.COALESCED, 1]), { binary: true });
    a.ws.send(Buffer.from([BIN.COALESCED, 2]), { binary: true });
    b.ws.send(Buffer.from([BIN.COALESCED, 3, 3]), { binary: true });
    const frame = await c.wait(() => c.bin.find((f) => f[0] === BIN.DATA_RELAY_BATCH));
    assert.equal(frame.readUInt16BE(1), 2);
    const items = [];
    let off = 3;
    for (let i = 0; i < 2; i++) {
        const ul = frame[off];
        const uid = frame.subarray(off + 1, off + 1 + ul).toString();
        const len = frame.readUInt32BE(off + 1 + ul);
        items.push([uid, [...frame.subarray(off + 5 + ul, off + 5 + ul + len)]]);
        off += 5 + ul + len;
    }
    assert.deepEqual(new Map(items), new Map([[a.uid, [2]], [b.uid, [3, 3]]]));
    // un émetteur ne reçoit jamais son propre état
    const own = a.bin.find((f) => f[0] === BIN.DATA_RELAY_BATCH);
    assert.equal(own.readUInt16BE(1), 1);
    stop(node, a, b, c);
});

for (const tr of TRANSPORTS) test(`[${tr}] un joueur qui part n'envoie plus son état en attente`, { skip }, async () => {
    TRANSPORT = tr;
    const node = await startNode();
    const a = await client(node.port, { nick: 'aaa', batch: true });
    const b = await client(node.port, { nick: 'bbb', batch: true });
    a.json('relay', { lobby_id: a.lobby, batch: true, data: { x: 1 } });
    a.json('leave', {});
    await b.wait(() => b.text.find((m) => m.op === 'player_left'));
    await new Promise((r) => setTimeout(r, 100));
    assert.equal(b.text.filter((m) => m.op === 'data_relay_batch').length, 0);
    stop(node, a, b);
});

test('un node sans --beta accorde batching et binaire (opt-in), ack inchangé sinon', { skip }, async () => {
    TRANSPORT = 'builtin';
    const node = await startNode({ beta: false });
    const old = await client(node.port, { nick: 'old' }); // client sans opt-in
    const a = await client(node.port, { nick: 'aaa', batch: true, binary: true });
    const b = await client(node.port, { nick: 'bbb', batch: true });
    assert.equal(old.ack.payload.caps, undefined); // ack inchangé pour les anciens clients
    assert.deepEqual(a.ack.payload.caps, { binary: true, batch: true, batch_hz: 30 });
    a.json('relay', { lobby_id: a.lobby, batch: true, data: { x: 1 } });
    a.json('relay', { lobby_id: a.lobby, batch: true, data: { x: 2 } });
    const batch = await b.wait(() => b.text.find((m) => m.op === 'data_relay_batch'));
    assert.deepEqual(batch.payload.items, [{ from: a.uid, data: { x: 2 } }]);
    const single = await old.wait(() => old.text.find((m) => m.op === 'data_relay'));
    assert.deepEqual(single.payload.data, { x: 2 });
    // un client qui n'a pas négocié `batch` ne peut pas coalescer
    old.json('relay', { lobby_id: old.lobby, batch: true, data: { y: 1 } });
    old.json('relay', { lobby_id: old.lobby, batch: true, data: { y: 2 } });
    await b.wait(() => b.text.filter((m) => m.op === 'data_relay' && m.payload.data.y !== undefined).length === 2);
    stop(node, old, a, b);
});


// No network or optional ws package needed for this regression.
test('batch pending from an old membership cannot survive kick or rejoin', () => {
    const { newBatcher } = require('../src/batcher');
    const sent = [];
    const peers = new Map([
        ['sender', { tx: () => {} }],
        ['receiver', { tx: (msg) => sent.push(JSON.parse(msg)) }],
    ]);
    const batcher = newBatcher({ lobbies: { membersOf: () => peers, routes: () => true }, hz: 30 });
    batcher.pushJson('l', 'sender', '{"x":1}');
    peers.delete('sender');
    peers.set('sender', { tx: () => {} });
    batcher.flush();
    assert.equal(sent.length, 0);
    batcher.pushJson('l', 'sender', '{"x":2}');
    batcher.flush();
    assert.equal(sent.length, 1);
    assert.deepEqual(sent[0].payload.data, { x: 2 });
});

for (const tr of TRANSPORTS) test('host control over ' + tr, { skip }, async () => {
    TRANSPORT = tr;
    const node = await startNode();
    const host = await client(node.port, { lobby_controls: true }, false);
    const peer = await client(node.port, { lobby_controls: true }, false);
    const old = await client(node.port, {}, false);
    const next = (c, op) => c.wait(() => c.text.find(m => m.op === op)?.payload);
    try {
        assert.equal(host.ack.payload.lobby_controls, true);
        assert.equal(old.ack.payload.lobby_controls, undefined);
        host.json('create_lobby',{game_id:'generic', public:true, mode:'host', name:'Duos'});
        const state = await next(host,'lobby_state');
        assert.equal(state.mode,'host');
        const join = {game_id:'generic',room_id:state.lobby_id};
        old.json('join',join);
        assert.equal((await next(old,'error')).code,'lobby_not_found');
        peer.json('join',join);
        const info = await next(peer,'lobby_info');
        assert.equal((await next(peer,'lobby_state')).host_uid,state.owner_uid);
        host.json('ban_player',{lobby_id:state.lobby_id,player_uid:info.player_uid});
        assert.equal((await next(peer,'kicked')).reason,'banned');
        peer.json('join',join);
        assert.equal((await next(peer,'error')).code,'lobby_banned');
    } finally { stop(node,host,peer,old); }
});
