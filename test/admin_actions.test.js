'use strict';

// Régression : une action d'administration MAIN (kick, suppression de lobby,
// limites) ne doit jamais tuer le process du node. Elle était appliquée dans
// l'événement `data` du socket de contrôle : la moindre exception non capturée
// faisait tomber tout le relais des joueurs.

const assert = require('node:assert/strict');
const net = require('node:net');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { test } = require('node:test');

const { WebSocketServer, WebSocketClient } = require('../src/ws');

const NODE_DIR = path.join(__dirname, '..');

function delay(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}

function freePort() {
    return new Promise((resolve, reject) => {
        const srv = net.createServer();
        srv.on('error', reject);
        srv.listen(0, '127.0.0.1', () => {
            const port = srv.address().port;
            srv.close(() => resolve(port));
        });
    });
}

/** Faux MAIN : accepte le register et permet d'envoyer des actions admin. */
async function startFakeMain() {
    let resolveRegister;
    const registered = new Promise((resolve) => {
        resolveRegister = resolve;
    });
    const main = new WebSocketServer({ path: '/v1/online/control' }, (conn) => {
        conn.onMessage = (text) => {
            let msg;
            try {
                msg = JSON.parse(text);
            } catch (_) {
                return;
            }
            if (msg.op === 'register') {
                conn.send(JSON.stringify({ v: 1, op: 'register_ack', payload: { node_id: msg.payload.node_id, server_ts: Math.floor(Date.now() / 1000) } }));
                resolveRegister({
                    sendAction: (payload) =>
                        conn.send(JSON.stringify({ v: 1, op: 'admin_action', payload })),
                });
            }
        };
    });
    const port = await new Promise((resolve) => {
        main.listen(0, '127.0.0.1', () => resolve(main.server.address().port));
    });
    return { main, port, registered };
}

/** Client joueur avec attente de messages par prédicat. */
async function connectPlayer(port, attempts = 40) {
    let lastErr;
    for (let i = 0; i < attempts; i++) {
        const client = new WebSocketClient(`ws://127.0.0.1:${port}/ws`);
        const messages = [];
        const waiters = [];
        client.onMessage = (text) => {
            let msg;
            try {
                msg = JSON.parse(text);
            } catch (_) {
                return;
            }
            messages.push(msg);
            for (let w = waiters.length - 1; w >= 0; w--) {
                if (waiters[w].pred(msg)) {
                    const { resolve, timer } = waiters[w];
                    clearTimeout(timer);
                    waiters.splice(w, 1);
                    resolve(msg);
                }
            }
        };
        try {
            await client.connect();
            return {
                client,
                send(op, payload) {
                    client.send(JSON.stringify({ v: 1, op, payload }));
                },
                waitFor(pred, ms = 4000) {
                    const found = messages.find(pred);
                    if (found) return Promise.resolve(found);
                    return new Promise((resolve, reject) => {
                        const timer = setTimeout(
                            () => reject(new Error('timeout en attendant un message du node')),
                            ms
                        );
                        waiters.push({ pred, resolve, timer });
                    });
                },
            };
        } catch (e) {
            lastErr = e;
            await delay(100);
        }
    }
    throw lastErr || new Error('connexion au node impossible');
}

test('kick_player, delete_lobby et set_limits ne tuent pas le node', { timeout: 20000 }, async (t) => {
    const fakeMain = await startFakeMain();
    const nodePort = await freePort();
    let output = '';
    const child = spawn(process.execPath, ['src/index.js'], {
        cwd: NODE_DIR,
        env: {
            ...process.env,
            NODE_ID: 'test-node',
            NODE_KEY: 'test-key-only-used-in-local-test-1234',
            NODE_GAMES: '["generic"]',
            NODE_LISTEN: `127.0.0.1:${nodePort}`,
            MAIN_CONTROL_URL: `ws://127.0.0.1:${fakeMain.port}/v1/online/control`,
            MAIN_VALIDATE_URL: 'http://127.0.0.1:1/unused',
            HEARTBEAT_INTERVAL_SECS: '60',
            CLIENT_PING_INTERVAL_SECS: '60',
            CLIENT_IDLE_TIMEOUT_SECS: '600',
        },
    });
    child.stdout.on('data', (d) => (output += d));
    child.stderr.on('data', (d) => (output += d));
    t.after(() => {
        child.kill('SIGKILL');
        fakeMain.main.server.close();
    });

    const control = await fakeMain.registered;

    async function joinPlayer() {
        const player = await connectPlayer(nodePort);
        player.send('hello', { game_id: 'generic' });
        await player.waitFor((m) => m.op === 'hello_ack');
        player.send('join', { game_id: 'generic', username: 'testeur' });
        return { player, info: await player.waitFor((m) => m.op === 'lobby_info') };
    }

    // 1) Kick d'un joueur présent.
    const first = await joinPlayer();
    assert.equal(first.info.payload.lobby_id, 'generic::crack');
    control.sendAction({
        action: 'kick_player',
        lobby_id: first.info.payload.lobby_id,
        player_uid: first.info.payload.player_uid,
        reason: 'test',
    });
    const kicked = await first.player.waitFor((m) => m.op === 'kicked');
    assert.equal(kicked.payload.lobby_id, 'generic::crack');
    await delay(300);
    assert.equal(child.exitCode, null, `node morte après kick_player:\n${output}`);

    // 2) Fermeture d'un lobby avec un joueur dedans.
    const second = await joinPlayer();
    control.sendAction({
        action: 'delete_lobby',
        lobby_id: second.info.payload.lobby_id,
        reason: 'fermeture',
    });
    await second.player.waitFor((m) => m.op === 'kicked');
    await delay(300);
    assert.equal(child.exitCode, null, `node morte après delete_lobby:\n${output}`);

    // 3) Mise à jour des limites (même chemin de code / même crash).
    control.sendAction({
        action: 'set_limits',
        limits: { max_players: 0, max_players_per_lobby: 64, max_lobbies: 0 },
    });
    await delay(300);
    assert.equal(child.exitCode, null, `node morte après set_limits:\n${output}`);
});
