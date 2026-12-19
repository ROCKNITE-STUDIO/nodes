'use strict';

// Variables du processus prioritaires. Les fichiers partagés ne fournissent
// que le réglage de télémétrie, sans importer les secrets des autres services.
const fs = require('node:fs');
const { randomBytes } = require('node:crypto');
const path = require('node:path');

function loadDotEnv(file, metricsOnly = false) {
    let raw;
    try {
        raw = fs.readFileSync(file, 'utf8');
    } catch (_) {
        return;
    }
    for (const line of raw.split(/\r?\n/)) {
        const t = line.trim();
        if (!t || t.startsWith('#')) continue;
        const eq = t.indexOf('=');
        if (eq === -1) continue;
        const key = t.slice(0, eq).trim();
        let val = t.slice(eq + 1).trim();
        if (!key || (metricsOnly && key !== 'NODE_RESOURCE_METRICS')) continue;
        if (key === 'NODE_RESOURCE_METRICS') val = val.replace(/\s+#.*$/, '').trim();
        if (
            (val.startsWith('"') && val.endsWith('"')) ||
            (val.startsWith("'") && val.endsWith("'"))
        ) {
            val = val.slice(1, -1);
        }
        if (process.env[key] === undefined) process.env[key] = val;
    }
}

if (process.env.SERVICE_CONFIG_ENV) loadDotEnv(process.env.SERVICE_CONFIG_ENV, true);
loadDotEnv(path.resolve('service.config.env'), true);
loadDotEnv(path.resolve('.env'));

// Configuration du node via variables d'environnement (mêmes clés que le node
// Rust `online-node`). Registre envoyé à MAIN au handshake de contrôle.

function varOr(key, fallback) {
    const v = process.env[key];
    return v === undefined || v === '' ? fallback : v;
}

function isTrue(value) {
    return /^(1|true|yes|on)$/i.test(String(value || '').trim());
}

// URL publique annoncée à MAIN (donc dans nodes.json).
// Priorité : NODE_URL explicite > tunnel Cloudflare > défaut local.
function resolvePublicUrl({ useCloudflared, hostname }) {
    const explicit = (process.env.NODE_URL || '').trim();
    if (explicit) return explicit;
    if (!useCloudflared) return 'ws://127.0.0.1:5001';
    if (!hostname) {
        throw new Error(
            'USE_CLOUDFLARED=1 exige CLOUDFLARED_HOSTNAME (hôte public du tunnel) ou un NODE_URL explicite'
        );
    }
    const clean = hostname.replace(/^[a-z][a-z0-9+.-]*:\/\//i, '').replace(/\/+$/, '');
    return `wss://${clean}`;
}

function loadConfig() {
    // Build beta : `node src/index.js --beta` (ou NODE_BETA=1). N'active plus rien de
    // particulier : annonce seulement la version suffixée `-beta`. Batching et relay
    // binaire sont disponibles sur tous les nodes (opt-in par client).
    const beta = process.argv.includes('--beta') || isTrue(process.env.NODE_BETA);
    const games = (() => {
        try {
            const raw = varOr('NODE_GAMES', '["generic"]');
            const arr = JSON.parse(raw);
            return Array.isArray(arr) ? arr.map(String) : ['generic'];
        } catch (_) {
            return ['generic'];
        }
    })();

    const trust = varOr('NODE_TRUST', 'community') === 'official' ? 'official' : 'community';

    // ── Tunnel Cloudflare ─────────────────────────────────────
    // `USE_CLOUDFLARED=1` fait lancer `cloudflared tunnel run` par le node.
    // L'URL publique n'a alors pas besoin d'être écrite : elle est déduite de
    // `CLOUDFLARED_HOSTNAME` (l'hôte déclaré dans le tunnel côté Cloudflare).
    const useCloudflared = isTrue(varOr('USE_CLOUDFLARED', '0'));
    const cloudflaredToken = varOr('CLOUDFLARED_TOKEN', '').trim();
    const cloudflaredHostname = varOr('CLOUDFLARED_HOSTNAME', '').trim();
    if (useCloudflared && !cloudflaredToken) {
        throw new Error(
            'USE_CLOUDFLARED=1 exige CLOUDFLARED_TOKEN (token du tunnel Cloudflare, dashboard → Networks → Tunnels)'
        );
    }

    const version = parseInt(varOr('NODE_VERSION', '1'), 10) || 1;
    // MAIN stocke `version` en entier (u32 / INTEGER) : elle reste numérique
    // dans le protocole. Le libellé « v21-beta » est annoncé via `build` et le
    // nom du node (visible dans le panel).
    const versionLabel = `v${version}${beta ? '-beta' : ''}`;
    const baseName = varOr('NODE_NAME', 'Node local');

    const config = {
        beta,
        version_label: versionLabel,
        node_id: varOr('NODE_ID', 'local-node'),
        name: beta ? `${baseName} [${versionLabel}]` : baseName,
        key: process.env.NODE_KEY && !['dev-key-placeholder', 'CHANGE_ME_A_STRONG_RANDOM_SECRET'].includes(process.env.NODE_KEY) ? process.env.NODE_KEY : randomBytes(32).toString('hex'),
        url: resolvePublicUrl({ useCloudflared, hostname: cloudflaredHostname }),
        use_cloudflared: useCloudflared,
        cloudflared_token: cloudflaredToken,
        cloudflared_hostname: cloudflaredHostname,
        cloudflared_bin: (process.env.CLOUDFLARED_BIN || '').trim(),
        region: varOr('NODE_REGION', 'dev'),
        games,
        trust,
        max_players: parseInt(varOr('NODE_MAX_PLAYERS', '64'), 10) || 64,
        max_total_players: parseInt(varOr('NODE_MAX_TOTAL_PLAYERS', '0'), 10) || 0,
        max_lobbies: parseInt(varOr('NODE_MAX_LOBBIES', '0'), 10) || 0,
        client_ping_interval: parseInt(varOr('CLIENT_PING_INTERVAL_SECS', '25'), 10) || 25,
        client_idle_timeout: parseInt(varOr('CLIENT_IDLE_TIMEOUT_SECS', '90'), 10) || 90,
        version,
        listen: varOr('NODE_LISTEN', '0.0.0.0:5001'),
        main_control_url: varOr('MAIN_CONTROL_URL', 'ws://127.0.0.1:4001/v1/online/control'),
        main_validate_url: varOr(
            'MAIN_VALIDATE_URL',
            'http://127.0.0.1:4001/v1/online/internal/validate-session'
        ),
        heartbeat_interval: parseInt(varOr('HEARTBEAT_INTERVAL_SECS', '10'), 10) || 10,
        validate_cache_ttl: parseInt(varOr('VALIDATE_CACHE_TTL_SECS', '300'), 10) || 300,
        min_crack_players: parseInt(varOr('MIN_CRACK_PLAYERS', '3'), 10) || 3,
        max_relay_bytes: parseInt(varOr('MAX_RELAY_BYTES', '65536'), 10) || 65536,
        // API HTTP publique /healthz et /status (NODE_HTTP_STATUS=0 pour la couper).
        http_status: !['0', 'false', 'no', 'off'].includes(varOr('NODE_HTTP_STATUS', '1').trim().toLowerCase()),
        // Transport WS : `builtin` (défaut) ou `ws` (+ bufferutil). BETA_TRANSPORT est
        // l'ancien nom de NODE_TRANSPORT. Cadence (Hz) du batching des messages « état ».
        transport: varOr('NODE_TRANSPORT', varOr('BETA_TRANSPORT', 'builtin')).trim().toLowerCase() === 'ws' ? 'ws' : 'builtin',
        batch_hz: Math.min(60, Math.max(5, parseInt(varOr('BATCH_HZ', '30'), 10) || 30)),
    };

    function checkMainUrl(raw, secure, local) {
        const u = new URL(raw);
        if (!u.hostname || u.username || u.password ||
            !(u.protocol === secure || (u.protocol === local && ['localhost','127.0.0.1','[::1]'].includes(u.hostname)))) {
            throw new Error('MAIN endpoints require TLS except loopback development');
        }
    }
    checkMainUrl(config.main_control_url, 'wss:', 'ws:');
    checkMainUrl(config.main_validate_url, 'https:', 'http:');

    config.control_register = () => ({
        node_key: config.key,
        node_id: config.node_id,
        name: config.name,
        url: config.url,
        region: config.region,
        games: config.games,
        lobby_classes: ['official', 'modded', 'community', 'crack', 'cheater'],
        trust: config.trust,
        max_players: config.max_players,
        version: config.version,
        build: config.version_label,
    });

    return config;
}

module.exports = { loadConfig };