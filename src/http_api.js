'use strict';

// ─────────────────────────────────────────────────────────────────────────────
// API HTTP publique du node, servie sur le même port que le WebSocket (donc aussi
// derrière le tunnel Cloudflare). Elle ne dépend PAS de MAIN : une page de statut
// peut interroger chaque node directement, même quand MAIN est tombé.
//
//   GET /healthz   → 200 {"status":"ok"}                (le node répond = il est en ligne)
//   GET /status    → 200 JSON d'état (voir buildStatus)
//
// Données volontairement minimales et agrégées : aucun identifiant de joueur, aucun
// pseudo, aucun détail de lobby, aucun code privé. HEAD et OPTIONS (CORS) sont
// gérés ; CORS ouvert (`*`) car ces données sont publiques et la page de statut vit
// sur un autre domaine. Désactivable avec NODE_HTTP_STATUS=0.
// ─────────────────────────────────────────────────────────────────────────────

const HEADERS = {
    'Cache-Control': 'no-store',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type',
    'X-Content-Type-Options': 'nosniff',
};

function buildStatus(state) {
    const { config, metrics, lobbies } = state;
    const counts = lobbies.counts();
    const limits = lobbies.limits();
    return {
        status: 'online',
        node_id: config.node_id,
        name: config.name,
        region: config.region,
        trust: config.trust,
        version: config.version,
        version_label: config.version_label,
        beta: !!config.beta,
        games: config.games,
        players: counts.players,
        lobbies: counts.lobbies,
        max_players: limits.max_players || 0, // total node, 0 = illimité (limites effectives, MAIN inclus)
        max_lobbies: limits.max_lobbies || 0,
        // Canal de contrôle vers MAIN : sert à savoir si les comptes sont vérifiables.
        main_connected: metrics.mainConnectionStatus === 1,
        transport: state.transportKind || 'builtin',
        caps: { batch: true, binary: true, batch_hz: config.batch_hz },
        uptime_s: Math.floor(process.uptime()),
        server_ts: Math.floor(Date.now() / 1000),
    };
}

function handleRequest(req, res, state) {
    const send = (code, body, extra = {}) => {
        const payload = typeof body === 'string' ? body : JSON.stringify(body);
        res.writeHead(code, {
            ...HEADERS,
            'Content-Type': 'application/json; charset=utf-8',
            'Content-Length': Buffer.byteLength(payload),
            ...extra,
        });
        res.end(req.method === 'HEAD' ? undefined : payload);
    };

    if (!state || !state.config.http_status) return send(404, { error: 'not_found' });

    if (req.method === 'OPTIONS') {
        res.writeHead(204, HEADERS);
        return res.end();
    }
    if (req.method !== 'GET' && req.method !== 'HEAD') {
        return send(405, { error: 'method_not_allowed' }, { Allow: 'GET, HEAD, OPTIONS' });
    }

    const path = (req.url || '/').split('?')[0].replace(/\/+$/, '') || '/';
    if (path === '/healthz' || path === '/health') return send(200, { status: 'ok' });
    if (path === '/status') {
        try {
            return send(200, buildStatus(state));
        } catch (_) {
            return send(500, { status: 'error' });
        }
    }
    return send(404, { error: 'not_found' });
}

module.exports = { handleRequest, buildStatus };
