'use strict';

const { execFile } = require('node:child_process');
const { promisify } = require('node:util');
const { setTimeout: sleep } = require('node:timers/promises');
const run = promisify(execFile);

function duration(raw) {
    return /^\d+$/.test(raw ?? '') && Number(raw) <= 120 ? Number(raw) : 10;
}

// systemd uses SIGTERM for both jobs. Query only our own unit, while the
// stop phase is still running. A standalone node cannot promise a restart.
async function statusFor(signal, unit, execute = run) {
    if (signal === 'SIGTERM' && unit?.endsWith('.service')) {
        try {
            const { stdout } = await execute('systemctl',
                ['--no-legend', '--no-pager', '--plain', '--full', 'list-jobs', '--', unit],
                { timeout: 1000, killSignal: 'SIGKILL', env: { ...process.env, LC_ALL: 'C' } });
            for (const line of stdout.split('\n')) {
                const [, name, job] = line.trim().split(/\s+/);
                if (name === unit && job === 'restart') return 'restarting';
            }
        } catch {
            console.warn('[node] tâche systemd indisponible, annonce d’arrêt');
        }
    }
    return 'stopping';
}

async function countdown(lobbies, nodeId, status, seconds) {
    const end = performance.now() + seconds * 1000;
    for (let left = seconds; left > 0 && lobbies.totalPlayers(); ) {
        lobbies.announce(nodeId, status, left);
        const next = end - (left - 1) * 1000;
        await sleep(Math.max(1, Math.ceil(next - performance.now())));
        left = Math.min(left - 1, Math.ceil((end - performance.now()) / 1000));
    }
}

function installShutdown(lobbies, nodeId, onExit) {
    let stopping = false;
    async function stop(signal) {
        if (stopping) return;
        stopping = true;
        try {
            const seconds = duration(process.env.NODE_SHUTDOWN_SECONDS);
            if (seconds && lobbies.totalPlayers()) {
                const status = await statusFor(signal, process.env.NODE_SYSTEMD_UNIT);
                console.log('[node] %s (%ds)', status, seconds);
                await countdown(lobbies, nodeId, status, seconds);
            }
        } finally {
            onExit();
            process.exit(0);
        }
    }
    process.on('SIGINT', () => stop('SIGINT'));
    process.on('SIGTERM', () => stop('SIGTERM'));
}

module.exports = { duration, statusFor, countdown, installShutdown };
