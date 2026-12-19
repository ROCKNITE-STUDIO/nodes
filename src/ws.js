'use strict';

// ─────────────────────────────────────────────────────────────────────────────
// WebSocket minimal (RFC 6455) — serveur (clients du node) et client (canal de
// contrôle vers MAIN). Zéro dépendance : texte/frame unique + continuation,
// ping/pong, close. Suffisant pour l'abonné `ws` (Python) et le node Rust.
// ─────────────────────────────────────────────────────────────────────────────

const crypto = require('node:crypto');
const http = require('node:http');
const net = require('node:net');
const tls = require('node:tls');

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

const OP_CONTINUATION = 0x0;
const OP_TEXT = 0x1;
const OP_BINARY = 0x2;
const OP_CLOSE = 0x8;
const OP_PING = 0x9;
const OP_PONG = 0xa;

function encodeFrame(opcode, payload, mask) {
    const data = Buffer.isBuffer(payload) ? payload : Buffer.from(payload, 'utf8');
    const header = [];
    header.push(0x80 | opcode); // FIN + opcode
    let len = data.length;
    if (len < 126) {
        header.push((mask ? 0x80 : 0x00) | len);
    } else if (len < 65536) {
        header.push((mask ? 0x80 : 0x00) | 126);
        header.push((len >> 8) & 0xff, len & 0xff);
    } else {
        header.push((mask ? 0x80 : 0x00) | 127);
        const b = Buffer.alloc(8);
        b.writeBigUInt64BE(BigInt(len));
        header.push(...b);
    }
    let head = Buffer.from(header);
    if (mask) {
        const mk = crypto.randomBytes(4);
        const masked = Buffer.alloc(data.length);
        for (let i = 0; i < data.length; i++) masked[i] = data[i] ^ mk[i % 4];
        return Buffer.concat([head, mk, masked]);
    }
    return Buffer.concat([head, data]);
}

// ─────────────────────────────────────────────────────────────────────────────
// SERVEUR : WebSocket pour les clients du node
// ─────────────────────────────────────────────────────────────────────────────

class WebSocketServer {
    /**
     * @param {object} opts { path: string, onRequest?: (req, res) => void } (requêtes HTTP hors upgrade)
     * @param {function} onConnection (conn: WebSocketServerConn) => void
     */
    constructor(opts, onConnection) {
        this.path = opts.path;
        this.onConnection = onConnection;
        this.server = http.createServer();
        if (opts.onRequest) this.server.on('request', opts.onRequest);
        this.server.on('upgrade', (req, socket) => this._onUpgrade(req, socket));
    }

    listen(port, host, cb) {
        this.server.listen(port, host, cb);
    }

    _onUpgrade(req, socket) {
        if (req.url.split('?')[0] !== this.path) {
            socket.destroy();
            return;
        }
        const key = req.headers['sec-websocket-key'];
        if (!key) {
            socket.destroy();
            return;
        }
        const accept = crypto
            .createHash('sha1')
            .update(key + GUID)
            .digest('base64');
        socket.write(
            'HTTP/1.1 101 Switching Protocols\r\n' +
                'Upgrade: websocket\r\n' +
                'Connection: Upgrade\r\n' +
                `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
        );

        const conn = new WsServerConn(socket);
        this.onConnection(conn);
    }
}

class WsServerConn {
    constructor(socket) {
        this.socket = socket;
        this.buffer = Buffer.alloc(0);
        this.frag = null; // accumulation en cas de continuation
        this.lastActivity = Date.now();
        this.closed = false;
        this.closeSent = false;
        socket.on('data', (chunk) => {
            this.lastActivity = Date.now();
            this.buffer = Buffer.concat([this.buffer, chunk]);
            this._drain();
        });
        socket.on('close', () => this._emitClose());
        socket.on('error', () => {});
    }

    send(text) {
        try {
            this.socket.write(encodeFrame(OP_TEXT, String(text)));
            return true;
        } catch (_) {
            return false;
        }
    }

    /** Envoie un buffer en trame binaire. */
    sendBinary(buf) {
        try {
            this.socket.write(encodeFrame(OP_BINARY, buf));
            return true;
        } catch (_) {
            return false;
        }
    }

    /** Écrit une frame DÉJÀ encodée (voir `encodeTextFrame`). Les frames
     *  serveur → client ne sont pas masquées : la même frame peut donc être
     *  envoyée telle quelle à tous les membres d'un lobby (broadcast). */
    sendFrame(frame) {
        try {
            this.socket.write(frame);
            return true;
        } catch (_) {
            return false;
        }
    }

    /** Envoie une frame Ping (heartbeat applicatif). */
    sendPing() {
        try {
            this.socket.write(encodeFrame(OP_PING, Buffer.alloc(0)));
            return true;
        } catch (_) {
            return false;
        }
    }

    close() {
        // Fermeture applicative (kick, idle) : envoyer une vraie frame Close
        // avant de couper le TCP, comme le fait le node Rust. Un simple FIN
        // laisserait le client croire à une coupure réseau.
        if (this.closeSent) return;
        this.closeSent = true;
        try {
            this.socket.write(encodeFrame(OP_CLOSE, Buffer.alloc(0)));
        } catch (_) {}
        try {
            this.socket.end();
        } catch (_) {}
    }

    _emitClose() {
        if (this.closed) return;
        this.closed = true;
        if (this.onClose) this.onClose();
    }

    _drain() {
        // eslint-disable-next-line no-constant-condition
        while (true) {
            const frame = parseFrame(this.buffer);
            if (!frame) return;
            this.buffer = this.buffer.slice(frame.consumed);
            this._handleFrame(frame);
        }
    }

    _handleFrame(frame) {
        let data = frame.payload;
        if (frame.opcode === OP_BINARY) {
            // Trame binaire unique (relay binaire, voir binary.js). Les binaires
            // fragmentés ne sont pas supportés et sont ignorés.
            if (frame.fin && this.onBinary) this.onBinary(frame.payload);
            return;
        }
        if (frame.opcode === OP_TEXT || frame.opcode === OP_CONTINUATION) {
            if (frame.opcode === OP_TEXT && !frame.fin) {
                this.frag = data;
                return;
            }
            if (frame.opcode === OP_CONTINUATION) {
                this.frag = this.frag ? Buffer.concat([this.frag, data]) : data;
                if (!frame.fin) return;
                data = this.frag;
                this.frag = null;
            }
            const text = data.toString('utf8');
            if (this.onMessage) this.onMessage(text);
            return;
        }
        if (frame.opcode === OP_PING) {
            this.socket.write(encodeFrame(OP_PONG, frame.payload));
            return;
        }
        if (frame.opcode === OP_CLOSE) {
            // `close()` répond la frame Close (une seule fois) puis coupe.
            this.close();
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// CLIENT : canal de contrôle vers MAIN (register + state_report)
// ─────────────────────────────────────────────────────────────────────────────

class WebSocketClient {
    /**
     * @param {string} url ws://host:port/path
     */
    constructor(url) {
        const u = new URL(url);
        this.url = url;
        this.host = u.hostname;
        this.tls = u.protocol === 'wss:';
        this.port = u.port || (this.tls ? '443' : '80');
        this.path = u.pathname + u.search;
        this.socket = null;
        this.buffer = Buffer.alloc(0);
        this.handshakeBuffer = '';
        this.closed = false;
    }

    connect() {
        return new Promise((resolve, reject) => {
            const key = crypto.randomBytes(16).toString('base64');
            const onReady = () => {
                this.key = key;
                const hostHeader =
                    (this.tls && this.port === '443') || (!this.tls && this.port === '80')
                        ? this.host
                        : `${this.host}:${this.port}`;
                socket.write(
                    `GET ${this.path} HTTP/1.1\r\n` +
                        `Host: ${hostHeader}\r\n` +
                        'Upgrade: websocket\r\n' +
                        'Connection: Upgrade\r\n' +
                        `Sec-WebSocket-Key: ${key}\r\n` +
                        'Sec-WebSocket-Version: 13\r\n\r\n'
                );
            };
            const socket = this.tls
                ? tls.connect({ host: this.host, port: this.port, servername: this.host }, onReady)
                : net.connect(this.port, this.host, onReady);
            socket.setNoDelay(true);
            socket.on('data', (chunk) => {
                if (this.key) {
                    // Phase handshake
                    this.handshakeBuffer += chunk.toString('latin1');
                    const idx = this.handshakeBuffer.indexOf('\r\n\r\n');
                    if (idx === -1) return;
                    const head = this.handshakeBuffer.slice(0, idx);
                    this.buffer = Buffer.from(this.handshakeBuffer.slice(idx + 4), 'latin1');
                    this.handshakeBuffer = '';
                    this.key = null;
                    const lines = head.split('\r\n');
                    const status = lines[0].split(' ')[1];
                    const accept = lines
                        .slice(1)
                        .map((l) => l.split(': '))
                        .find((kv) => kv[0].toLowerCase() === 'sec-websocket-accept');
                    const expected = crypto
                        .createHash('sha1')
                        .update(key + GUID)
                        .digest('base64');
                    if (status !== '101' || !accept || accept[1] !== expected) {
                        socket.destroy();
                        reject(new Error('handshake WS rejeté'));
                        return;
                    }
                    resolve();
                    this._drain();
                    return;
                }
                this.buffer = Buffer.concat([this.buffer, chunk]);
                this._drain();
            });
            socket.on('close', () => this._emitClose());
            socket.on('error', (err) => reject(err));
            this.socket = socket;
        });
    }

    send(text) {
        if (!this.socket || this.socket.destroyed) return false;
        try {
            this.socket.write(encodeFrame(OP_TEXT, String(text), true));
            return true;
        } catch (_) {
            return false;
        }
    }

    close() {
        if (this.socket) {
            try {
                this.socket.end();
            } catch (_) {}
        }
    }

    _emitClose() {
        this.closed = true;
        if (this.onClose) this.onClose();
    }

    _drain() {
        // eslint-disable-next-line no-constant-condition
        while (true) {
            const frame = parseFrame(this.buffer);
            if (!frame) return;
            this.buffer = this.buffer.slice(frame.consumed);
            if (frame.opcode === OP_TEXT) {
                if (this.onMessage) this.onMessage(frame.payload.toString('utf8'));
            } else if (frame.opcode === OP_PING) {
                this.socket.write(encodeFrame(OP_PONG, frame.payload, true));
            } else if (frame.opcode === OP_CLOSE) {
                this.close();
            }
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Parseur de frame commun
// ─────────────────────────────────────────────────────────────────────────────

function parseFrame(buf) {
    if (buf.length < 2) return null;
    const b0 = buf[0];
    const fin = (b0 >> 7) & 1;
    const opcode = b0 & 0x0f;
    const b1 = buf[1];
    const masked = (b1 >> 7) & 1;
    let len = b1 & 0x7f;
    let offset = 2;
    if (len === 126) {
        if (buf.length < offset + 2) return null;
        len = buf.readUInt16BE(offset);
        offset += 2;
    } else if (len === 127) {
        if (buf.length < offset + 8) return null;
        len = Number(buf.readBigUInt64BE(offset));
        offset += 8;
    }
    let mask = null;
    if (masked) {
        if (buf.length < offset + 4) return null;
        mask = buf.slice(offset, offset + 4);
        offset += 4;
    }
    if (buf.length < offset + len) return null;
    let payload = buf.slice(offset, offset + len);
    if (masked) {
        const unmasked = Buffer.alloc(len);
        for (let i = 0; i < len; i++) unmasked[i] = payload[i] ^ mask[i % 4];
        payload = unmasked;
    }
    return { fin: !!fin, opcode, payload, consumed: offset + len };
}

/** Encode une fois un message texte en frame serveur (non masquée), réutilisable
 *  pour N destinataires. */
function encodeTextFrame(text) {
    return encodeFrame(OP_TEXT, String(text), false);
}

/** Idem pour une trame binaire (opcode 0x2). */
function encodeBinaryFrame(buf) {
    return encodeFrame(OP_BINARY, buf, false);
}

module.exports = { WebSocketServer, WebSocketClient, encodeTextFrame, encodeBinaryFrame };