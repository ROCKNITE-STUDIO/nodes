'use strict';

const test = require('node:test');
const assert = require('node:assert');

const { loadConfig } = require('../src/config');
const { chooseBinary, prepareBinary } = require('../src/tunnel');

// `loadConfig` relit `process.env` à chaque appel : on isole chaque cas pour
// que les tests ne dépendent ni du shell ni les uns des autres.
function withEnv(vars, fn) {
    const saved = new Map();
    for (const key of Object.keys(vars)) {
        saved.set(key, process.env[key]);
        if (vars[key] === undefined) delete process.env[key];
        else process.env[key] = vars[key];
    }
    try {
        return fn();
    } finally {
        for (const [key, value] of saved) {
            if (value === undefined) delete process.env[key];
            else process.env[key] = value;
        }
    }
}

const BASE = {
    USE_CLOUDFLARED: undefined,
    CLOUDFLARED_TOKEN: undefined,
    CLOUDFLARED_HOSTNAME: undefined,
    CLOUDFLARED_BIN: undefined,
    NODE_URL: undefined,
};

test('tunnel désactivé par défaut : URL locale et pas de cloudflared', () => {
    withEnv(BASE, () => {
        const config = loadConfig();
        assert.equal(config.use_cloudflared, false);
        assert.equal(config.url, 'ws://127.0.0.1:5001');
    });
});

test('tunnel activé : URL publique dérivée de CLOUDFLARED_HOSTNAME', () => {
    withEnv(
        {
            ...BASE,
            USE_CLOUDFLARED: '1',
            CLOUDFLARED_TOKEN: 'token-du-tunnel',
            CLOUDFLARED_HOSTNAME: 'node-eu2.example.org',
        },
        () => {
            const config = loadConfig();
            assert.equal(config.use_cloudflared, true);
            assert.equal(config.cloudflared_token, 'token-du-tunnel');
            assert.equal(config.url, 'wss://node-eu2.example.org');
            // Le registre envoyé à MAIN utilise cette URL.
            assert.equal(config.control_register().url, 'wss://node-eu2.example.org');
        }
    );
});

test('un schéma ou un slash dans CLOUDFLARED_HOSTNAME est toléré', () => {
    withEnv(
        {
            ...BASE,
            USE_CLOUDFLARED: 'true',
            CLOUDFLARED_TOKEN: 't',
            CLOUDFLARED_HOSTNAME: 'https://node-eu2.example.org/',
        },
        () => {
            assert.equal(loadConfig().url, 'wss://node-eu2.example.org');
        }
    );
});

test('NODE_URL explicite garde la priorité sur CLOUDFLARED_HOSTNAME', () => {
    withEnv(
        {
            ...BASE,
            USE_CLOUDFLARED: '1',
            CLOUDFLARED_TOKEN: 't',
            CLOUDFLARED_HOSTNAME: 'node-eu2.example.org',
            NODE_URL: 'wss://custom.example.com/ws',
        },
        () => {
            assert.equal(loadConfig().url, 'wss://custom.example.com/ws');
        }
    );
});

test('tunnel activé sans token : erreur explicite', () => {
    withEnv({ ...BASE, USE_CLOUDFLARED: '1', CLOUDFLARED_HOSTNAME: 'node.example.com' }, () => {
        assert.throws(() => loadConfig(), /CLOUDFLARED_TOKEN/);
    });
});

test('tunnel activé sans hôte public ni NODE_URL : erreur explicite', () => {
    withEnv({ ...BASE, USE_CLOUDFLARED: '1', CLOUDFLARED_TOKEN: 't' }, () => {
        assert.throws(() => loadConfig(), /CLOUDFLARED_HOSTNAME/);
    });
});

// ── Résolution du binaire cloudflared (hébergement Node only) ──

const NPM_PKG = { bin: '/app/node_modules/cloudflared/bin/cloudflared' };

test('binaire : le package npm fournit cloudflared quand CLOUDFLARED_BIN est vide', () => {
    const choice = chooseBinary('', NPM_PKG);
    assert.equal(choice.bin, NPM_PKG.bin);
    assert.equal(choice.source, 'npm:cloudflared');
});

test('binaire : CLOUDFLARED_BIN a la priorité sur le package npm', () => {
    const choice = chooseBinary('/opt/cloudflared', NPM_PKG);
    assert.equal(choice.bin, '/opt/cloudflared');
    assert.equal(choice.source, 'CLOUDFLARED_BIN');
});

test('binaire : sans package npm on retombe sur le PATH', () => {
    const choice = chooseBinary('', null);
    assert.equal(choice.bin, 'cloudflared');
    assert.equal(choice.source, 'PATH');
});

test('binaire : CLOUDFLARED_BIN pointant vers un chemin absent = erreur claire', async () => {
    await assert.rejects(
        prepareBinary({ cloudflared_bin: '/does/not/exist/cloudflared' }, { log() {} }),
        /binaire cloudflared introuvable/
    );
});
