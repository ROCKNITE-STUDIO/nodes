'use strict';

// ─────────────────────────────────────────────────────────────────────────────
// Transport WebSocket basé sur le paquet `ws` (+ `bufferutil` si installé :
// masquage/démasquage natif). Transport optionnel (NODE_TRANSPORT=ws). Expose la même interface
// que `WsServerConn` de ws.js (send, sendPing, close, lastActivity, onMessage,
// onClose, _emitClose), plus `sendText` / `sendBinary` pour les broadcasts à
// buffer partagé et `onBinary` pour les trames binaires entrantes.
// ─────────────────────────────────────────────────────────────────────────────

const http = require('node:http');

const noop = () => {};
const OPEN = 1;

class WsLibConn {
    constructor(sock) {
        this.sock = sock;
        this.lastActivity = Date.now();
        this.closed = false;
        this.closeSent = false;
        sock.on('message', (data, isBinary) => {
            this.lastActivity = Date.now();
            const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
            if (isBinary) {
                if (this.onBinary) this.onBinary(buf);
            } else if (this.onMessage) {
                this.onMessage(buf.toString('utf8'));
            }
        });
        sock.on('ping', () => {
            this.lastActivity = Date.now();
        });
        sock.on('pong', () => {
            this.lastActivity = Date.now();
        });
        sock.on('close', () => this._emitClose());
        sock.on('error', noop);
    }

    _write(data, binary) {
        if (this.sock.readyState !== OPEN) return false;
        try {
            this.sock.send(data, { binary, compress: false }, noop);
            return true;
        } catch (_) {
            return false;
        }
    }

    send(text) {
        return this._write(String(text), false);
    }

    /** Frame serveur → client DÉJÀ encodée (non masquée), écrite telle quelle :
     *  même frame partagée entre tous les destinataires d'un broadcast. `ws`
     *  n'a pas de service plus rapide pour cela ; sans deflate ni envoi en
     *  cours, l'écriture directe est équivalente à `send`. */
    sendFrame(frame) {
        const s = this.sock;
        if (s.readyState !== OPEN || !s._socket || s._socket.destroyed) return false;
        try {
            s._socket.write(frame);
            return true;
        } catch (_) {
            return false;
        }
    }

    /** Texte déjà converti en Buffer (partagé entre destinataires). */
    sendText(buf) {
        return this._write(buf, false);
    }

    sendBinary(buf) {
        return this._write(buf, true);
    }

    sendPing() {
        if (this.sock.readyState !== OPEN) return false;
        try {
            this.sock.ping(undefined, undefined, noop);
            return true;
        } catch (_) {
            return false;
        }
    }

    close() {
        if (this.closeSent) return;
        this.closeSent = true;
        try {
            this.sock.close(1000);
        } catch (_) {}
        // Un client muet ne doit pas garder la connexion ouverte.
        const t = setTimeout(() => {
            try {
                this.sock.terminate();
            } catch (_) {}
        }, 2000);
        if (t.unref) t.unref();
    }

    _emitClose() {
        if (this.closed) return;
        this.closed = true;
        if (this.onClose) this.onClose();
    }
}

class WsLibServer {
    /** @param {{path: string, maxPayload?: number}} opts */
    constructor(opts, onConnection) {
        const { WebSocketServer } = require('ws'); // lève si le paquet est absent
        this.server = http.createServer();
        if (opts.onRequest) this.server.on('request', opts.onRequest);
        this.wss = new WebSocketServer({
            server: this.server,
            path: opts.path,
            perMessageDeflate: false,
            maxPayload: opts.maxPayload || 1024 * 1024,
            clientTracking: false,
        });
        this.wss.on('error', noop);
        this.wss.on('connection', (sock) => {
            if (sock._socket && sock._socket.setNoDelay) sock._socket.setNoDelay(true);
            onConnection(new WsLibConn(sock));
        });
    }

    listen(port, host, cb) {
        this.server.listen(port, host, cb);
    }
}

module.exports = { WsLibServer, WsLibConn };
