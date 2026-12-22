'use strict';

// ─────────────────────────────────────────────────────────────────────────────
// Tunnel Cloudflare (cloudflared) — exposition du node sans ouvrir de port.
//
// Le node reste un serveur WS local ; `cloudflared tunnel run` ouvre une
// connexion sortante vers Cloudflare, et l'hôte public configuré dans le
// tunnel (dashboard Cloudflare : service `http://localhost:<port>`) renvoie
// vers ce listener. Aucun port entrant n'a besoin d'être ouvert.
//
// Le binaire cloudflared n'a PAS besoin d'être installé sur la machine :
// le package npm `cloudflared` le télécharge dans `node_modules` (voir
// `prepareBinary`). Sur un hébergement « Node only », c'est le seul mode
// supporté.
//
// Le token du tunnel est un secret : il n'est jamais loggé (les lignes de
// cloudflared sont expurgées avant d'être écrites).
// ─────────────────────────────────────────────────────────────────────────────

const fs = require('node:fs');
const { spawn } = require('node:child_process');

function redact(line, token) {
    return token ? line.split(token).join('***') : line;
}

function loadCloudflaredPackage() {
    try {
        // Package optionnel : absent = on retombe sur le PATH.
        return require('cloudflared');
    } catch (_) {
        return null;
    }
}

/// Choix du binaire, par ordre de priorité :
/// 1. `CLOUDFLARED_BIN` (chemin absolu, ou nom trouvé dans le PATH) ;
/// 2. binaire du package npm `cloudflared` (téléchargé dans `node_modules`) ;
/// 3. `cloudflared` du PATH (installation manuelle, si elle existe).
function chooseBinary(explicit, pkg) {
    const value = String(explicit || '').trim();
    if (value) return { bin: value, source: 'CLOUDFLARED_BIN' };
    if (pkg && typeof pkg.bin === 'string' && pkg.bin.trim()) {
        return { bin: pkg.bin, source: 'npm:cloudflared' };
    }
    return { bin: 'cloudflared', source: 'PATH' };
}

/// Prépare un binaire utilisable. Télécharge celui du package npm s'il n'est
/// pas encore là (postinstall désactivé, cache vidé, install en production
/// avec `--omit=dev`…).
async function prepareBinary(config, log = console) {
    const pkg = loadCloudflaredPackage();
    const choice = chooseBinary(config.cloudflared_bin, pkg);

    if (choice.source === 'npm:cloudflared' && !fs.existsSync(choice.bin)) {
        log.log('[cloudflared] binaire absent de node_modules — téléchargement via le package npm');
        try {
            await pkg.install(choice.bin);
        } catch (err) {
            throw new Error(
                `téléchargement du binaire cloudflared impossible (${err.message}). ` +
                    'Définissez CLOUDFLARED_BIN vers un binaire cloudflared existant, ou autorisez ' +
                    'les téléchargements GitHub depuis cette machine.'
            );
        }
    }

    const looksLikePath = /[\\/]/.test(choice.bin);
    if (looksLikePath && !fs.existsSync(choice.bin)) {
        throw new Error(`binaire cloudflared introuvable : ${choice.bin} (CLOUDFLARED_BIN / package npm)`);
    }

    return choice;
}

/// Démarre cloudflared et surveille son état.
/// * cloudflared absent (`ENOENT`) → arrêt du node : sans tunnel il n'est pas
///   joignable, mieux vaut que le superviseur redémarre l'ensemble.
/// * cloudflared qui meurt → même chose, plutôt que d'annoncer à MAIN une URL
///   morte.
async function startCloudflared(config, { log = console, handleSignals = true } = {}) {
    const { bin, source } = await prepareBinary(config, log);
    log.log(`[cloudflared] binaire ${bin} (${source})`);

    const args = ['tunnel', '--no-autoupdate', 'run', '--token', config.cloudflared_token];
    const child = spawn(bin, args, {
        stdio: ['ignore', 'pipe', 'pipe'],
    });

    let stopping = false;

    const forward = (stream) => {
        if (!stream) return;
        stream.setEncoding('utf8');
        let buffer = '';
        stream.on('data', (chunk) => {
            buffer += chunk;
            let idx;
            while ((idx = buffer.indexOf('\n')) !== -1) {
                const line = buffer.slice(0, idx).trimEnd();
                buffer = buffer.slice(idx + 1);
                if (line) log.log(`[cloudflared] ${redact(line, config.cloudflared_token)}`);
            }
        });
    };
    forward(child.stdout);
    forward(child.stderr);

    child.on('error', (err) => {
        if (stopping) return;
        stopping = true;
        log.error(
            `[cloudflared] impossible de démarrer '${bin}' (${err.message}) — ` +
                'installez le package npm `cloudflared` (npm i cloudflared) ou corrigez CLOUDFLARED_BIN'
        );
        process.exit(1);
    });

    child.on('exit', (code, signal) => {
        if (stopping) return;
        stopping = true;
        log.error(
            `[cloudflared] arrêt inattendu (code=${code} signal=${signal}) — le node n'est plus joignable, ` +
                'arrêt pour laisser le superviseur redémarrer le node et son tunnel'
        );
        process.exit(1);
    });

    const stop = () => {
        if (stopping) return;
        stopping = true;
        try {
            child.kill('SIGTERM');
        } catch (_) {
            /* déjà mort */
        }
    };
    if (handleSignals) {
        process.once('SIGINT', stop);
        process.once('SIGTERM', stop);
    }

    return {
        child,
        stop,
        pid: child.pid,
        bin,
        source,
    };
}

module.exports = { startCloudflared, prepareBinary, chooseBinary, redact };
