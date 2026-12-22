'use strict';

// ─────────────────────────────────────────────────────────────────────────────
// Framing binaire du relay (opt-in client, tous les nodes). Le node ne parse
// JAMAIS le contenu : c'est un blob opaque (MessagePack, format maison… au
// choix du jeu). Seule l'enveloppe est interprétée.
//
//   client → node (trame binaire)
//     0x01 RELAY      | data…            relay immédiat vers le lobby
//     0x03 COALESCED  | data…            relay « état » : dernier message par
//                                        émetteur et par tick (voir batcher.js)
//
//   node → client (trame binaire)
//     0x02 DATA_RELAY       | uidLen u8 | uid | data…
//     0x04 DATA_RELAY_BATCH | count u16 BE | { uidLen u8 | uid | len u32 BE | data… } × count
//
// Le lobby est implicite (celui où le joueur est entré par `join` /
// `create_lobby`). Un client active le binaire via `hello.binary = true`.
// ─────────────────────────────────────────────────────────────────────────────

const BIN = {
    RELAY: 0x01,
    DATA_RELAY: 0x02,
    COALESCED: 0x03,
    DATA_RELAY_BATCH: 0x04,
    VOICE: 0x05,
    VOICE_FROM: 0x06,
};

function uidBuf(uid) {
    const u = Buffer.from(String(uid), 'utf8');
    if (u.length > 255) throw new Error('uid trop long');
    return u;
}

/** Trame `DATA_RELAY` (partagée telle quelle entre tous les destinataires). */
function encodeDataRelay(uid, data, kind = BIN.DATA_RELAY) {
    const u = uidBuf(uid);
    const out = Buffer.allocUnsafe(2 + u.length + data.length);
    out[0] = kind;
    out[1] = u.length;
    u.copy(out, 2);
    data.copy(out, 2 + u.length);
    return out;
}

/** Élément d'une trame batch : `uidLen | uid | len u32 | data`. */
function encodeBatchItem(uid, data) {
    const u = uidBuf(uid);
    const out = Buffer.allocUnsafe(1 + u.length + 4 + data.length);
    out[0] = u.length;
    u.copy(out, 1);
    out.writeUInt32BE(data.length, 1 + u.length);
    data.copy(out, 5 + u.length);
    return out;
}

/** Trame `DATA_RELAY_BATCH` à partir d'éléments déjà encodés. */
function encodeDataRelayBatch(items) {
    const head = Buffer.allocUnsafe(3);
    head[0] = BIN.DATA_RELAY_BATCH;
    head.writeUInt16BE(items.length, 1);
    return Buffer.concat([head, ...items]);
}

module.exports = { BIN, encodeDataRelay, encodeBatchItem, encodeDataRelayBatch };
