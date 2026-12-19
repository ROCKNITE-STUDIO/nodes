'use strict';

// Métriques locales du node (compteurs légers). Remontées périodiquement à
// MAIN via `state_report`. Leur perte n'affecte jamais le gameplay.

function newMetrics(enabled = /^(1|true|yes|on)$/i.test((process.env.NODE_RESOURCE_METRICS || '').trim())) {
    let previous;
    function resources(rx, tx) {
        const at = process.hrtime.bigint();
        const dt = previous ? Number(at - previous.at) / 1e9 : 0;
        if (previous && dt < 1) return previous.reading;
        const cpu = process.cpuUsage();
        const total = cpu.user + cpu.system;
        const reading = { rss_bytes: process.memoryUsage.rss(), cpu_percent: null,
            rx_bytes_per_sec: null, tx_bytes_per_sec: null };
        if (previous) {
            reading.cpu_percent = (total - previous.total) / 1e4 / dt;
            reading.rx_bytes_per_sec = Math.round((rx - previous.rx) / dt);
            reading.tx_bytes_per_sec = Math.round((tx - previous.tx) / dt);
        }
        previous = { at, total, rx, tx, reading };
        return reading;
    }
    return {
        resourceTracking: enabled,
        receivedBytes: 0,
        sentBytes: 0,
        connections: 0, // gauge
        connectionsRejected: 0, // counter
        relayMessages: 0, // counter
        relayBytes: 0, // counter
        authCacheHits: 0, // counter
        authCacheMisses: 0, // counter
        mainConnectionStatus: 0, // gauge 1/0
        inc(field, n = 1) {
            this[field] += n;
        },
        snapshot() {
            return {
                ...(enabled && { resources: resources(this.receivedBytes, this.sentBytes) }),
                connections: this.connections,
                connections_rejected: this.connectionsRejected,
                relay_messages_total: this.relayMessages,
                relay_bytes_total: this.relayBytes,
                auth_cache_hits_total: this.authCacheHits,
                auth_cache_misses_total: this.authCacheMisses,
                main_connection_status: this.mainConnectionStatus,
            };
        },
    };
}

module.exports = { newMetrics };