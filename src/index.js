'use strict';

// ROCKNITE-ONLINE V2 — node en Node.js (parallèle au node Rust `online-node`).
// Lancement : `node src/index.js` (aucune dépendance à installer).

const { loadConfig } = require('./config');
const { newMetrics } = require('./metrics');
const { newMainApi, controlLoop } = require('./main_client');
const { installShutdown } = require('./shutdown');
const { serveClients } = require('./server');
const { startCloudflared } = require('./tunnel');

const config = loadConfig();
console.log(
    `[node] ${config.version_label}` +
        (config.beta ? ' — build BETA' : '')
);
const metrics = newMetrics();
console.log(metrics.resourceTracking
    ? '[node] CPU, RAM et trafic WebSocket activés (débits dès le deuxième rapport)'
    : '[node] Mesures désactivées. Définir NODE_RESOURCE_METRICS=1 dans .env ou service.config.env (dossier ' + process.cwd() + ')');
const mainApi = newMainApi({ config, metrics });

// Tunnel Cloudflare optionnel : le node n'ouvre alors aucun port entrant, le
// trafic public arrive par la connexion sortante de cloudflared.
let tunnel;
if (config.use_cloudflared) {
    const host = (config.listen.split(':')[0] || '').trim();
    console.log(
        `[node] tunnel Cloudflare activé (${config.cloudflared_bin || 'npm:cloudflared'}) — URL publique ${config.url}`
    );
    if (!host || host === '0.0.0.0' || host === '::') {
        console.log(
            "[node] astuce : avec un tunnel, NODE_LISTEN=127.0.0.1:5001 ferme l'accès direct au port"
        );
    }
    startCloudflared(config, { handleSignals: false }).then(handle => { tunnel = handle; }).catch((err) => {
        console.error(`[cloudflared] ${err.message}`);
        process.exit(1);
    });
}

// Serveur WS clients ; le canal de contrôle (register + state_report) est
// démarré une fois le listener prêt, et ne bloque jamais le relais.
serveClients({
    config,
    metrics,
    mainApi,
    onListen(state) {
        installShutdown(state.lobbies, config.node_id, () => tunnel?.stop());
        controlLoop({
            config,
            metrics,
            lobbies: state.lobbies,
            gaugeGet: state.gaugeGet,
            gaugeSet: state.gaugeSet,
        });
    },
});