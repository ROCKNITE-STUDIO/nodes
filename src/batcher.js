'use strict';

// ─────────────────────────────────────────────────────────────────────────────
// Batching des messages « état » à haute fréquence (positions…), opt-in client
// (`hello.batch`), disponible sur tous les nodes.
//
// Un message relayé avec `batch: true` (JSON) ou la trame binaire COALESCED
// n'est pas diffusé immédiatement : il est mis en attente et, à chaque tick
// (`hz` fois par seconde), le DERNIER message de chaque émetteur est diffusé
// à son lobby. Un émetteur à 60 Hz coûte donc 20-30 envois/s, quel que soit son
// débit. Les messages « événement » (non marqués) restent immédiats.
//
// Livraison par destinataire (jamais à soi-même) :
//   * client `batch` : UN message `data_relay_batch` (JSON) / UNE trame 0x04
//     (binaire) regroupant tous les émetteurs du tick ;
//   * client sans `batch` : un `data_relay` / 0x02 par émetteur, au rythme du tick.
// Un élément binaire n'est livré qu'aux clients `binary` (blob opaque).
// ─────────────────────────────────────────────────────────────────────────────

const { encodeDataRelay, encodeBatchItem, encodeDataRelayBatch } = require('./binary');

function newBatcher({ lobbies, hz }) {
    const rate = Math.min(60, Math.max(5, Number(hz) || 30));
    const intervalMs = Math.round(1000 / rate);
    const pending = new Map(); // lobbyId -> Map(uid -> item) — dernier message gagnant
    let timer = null;

    function ensureTimer() {
        if (timer) return;
        timer = setInterval(flush, intervalMs);
        if (timer.unref) timer.unref();
    }

    function push(lobbyId, uid, item) {
        const source = lobbies.membersOf(lobbyId)?.get(uid);
        if (!source) return;
        item.source = source; // membership instance, not merely the reusable UID
        let items = pending.get(lobbyId);
        if (!items) {
            items = new Map();
            pending.set(lobbyId, items);
        }
        item.uid = uid;
        items.set(uid, item);
        ensureTimer();
    }

    /** `dataJson` : JSON déjà sérialisé de `data`. */
    function pushJson(lobbyId, uid, dataJson) {
        push(lobbyId, uid, { json: dataJson, bin: null });
    }

    /** `data` : Buffer (copie conservée jusqu'au tick). */
    function pushBinary(lobbyId, uid, data) {
        push(lobbyId, uid, { json: null, bin: Buffer.from(data) });
    }

    /** Oublie le message en attente d'un joueur qui part. */
    function drop(lobbyId, uid) {
        const items = pending.get(lobbyId);
        if (items) items.delete(uid);
    }

    // Fragments / trames calculés une seule fois par élément, au besoin.
    function jsonFrag(it) {
        return it._jf || (it._jf = `{"from":${JSON.stringify(it.uid)},"data":${it.json}}`);
    }
    function jsonSingle(it, lobbyIdJson) {
        return (
            `{"v":1,"op":"data_relay","payload":{"lobby_id":${lobbyIdJson},` +
            `"from":${JSON.stringify(it.uid)},"data":${it.json}}}`
        );
    }
    function binFrag(it) {
        return it._bf || (it._bf = encodeBatchItem(it.uid, it.bin));
    }
    function binSingle(it) {
        return it._bs || (it._bs = encodeDataRelay(it.uid, it.bin));
    }

    function deliver(lobbyId, items) {
        const members = lobbies.membersOf(lobbyId);
        if (!members) return;
        const list = [...items.values()];
        const lobbyIdJson = JSON.stringify(lobbyId);
        for (const [uid, player] of members) {
            const tx = player.tx;
            if (!tx) continue;
            const caps = tx.caps || {};
            const jsonItems = [];
            const binItems = [];
            for (const it of list) {
                if (it.uid === uid || members.get(it.uid) !== it.source || !lobbies.routes(lobbyId, it.uid, uid)) continue; // exclude departed/replaced sender
                if (it.json !== null) jsonItems.push(it);
                else if (caps.binary && typeof tx.sendBinary === 'function') binItems.push(it);
            }
            if (jsonItems.length) {
                if (caps.batch) {
                    tx(
                        `{"v":1,"op":"data_relay_batch","payload":{"lobby_id":${lobbyIdJson},` +
                            `"items":[${jsonItems.map(jsonFrag).join(',')}]}}`
                    );
                } else {
                    for (const it of jsonItems) tx(jsonSingle(it, lobbyIdJson));
                }
            }
            if (binItems.length) {
                if (caps.batch) tx.sendBinary(encodeDataRelayBatch(binItems.map(binFrag)));
                else for (const it of binItems) tx.sendBinary(binSingle(it));
            }
        }
    }

    function flush() {
        const snapshot = [...pending];
        pending.clear();
        for (const [lobbyId, items] of snapshot) {
            try {
                deliver(lobbyId, items);
            } catch (e) {
                console.error(`[batch] diffusion échouée: ${e && e.message ? e.message : e}`);
            }
        }
        if (pending.size === 0 && timer) {
            clearInterval(timer);
            timer = null;
        }
    }

    return { pushJson, pushBinary, drop, flush, intervalMs };
}

module.exports = { newBatcher };
