# Nodes Rust et Node.js — optimisations réseau (batching, relay binaire)

Disponibles sur **tous** les nodes, sans option de lancement. Tout est **opt-in par
client** au `hello` : un client qui ne demande rien voit le relay JSON habituel, à
l'identique.

Côté Node.js, `--beta` (ou `NODE_BETA=1`) n'active plus rien : il annonce seulement la version
suffixée (`NODE_VERSION=21` → `v21-beta` dans le log, le champ `build` du `register` et
le nom du node `Nom [v21-beta]` ; `version` reste un entier pour MAIN).

## Transport Node.js (`NODE_TRANSPORT`)

* `builtin` (défaut) : WS intégré, zéro dépendance. C'est le plus léger en CPU sur de
  petits messages (benchmark : 24 joueurs à 60 msg/s).
* `ws` : paquet `ws` (+ `bufferutil` si installé). Dépendances optionnelles :
  `npm install`. Absent → repli sur le WS intégré. Pas plus rapide sur de petits messages ;
  intéressant surtout pour de gros messages entrants (démasquage natif).

## Capacités négociées

Le client les demande dans `hello` ; le node répond dans `hello_ack.payload.caps`
(absent si le client n'a rien demandé)
`{ binary, batch, batch_hz }` :

```json
{"v":1,"op":"hello","payload":{"game_id":"…","binary":true,"batch":true}}
```

## Batching des messages « état » (`batch`, cadence `BATCH_HZ`, défaut 30)

Un relay marqué `batch: true` n'est pas diffusé tout de suite : à chaque tick,
le **dernier** message de chaque émetteur est diffusé au lobby (les intermédiaires
sont écrasés). À réserver aux états remplaçables (positions, rotations). Les
événements (tir, dégâts, chat) restent des relay normaux, immédiats.

```json
{"v":1,"op":"relay","payload":{"lobby_id":"…","batch":true,"data":{"pos":[1,2,3]}}}
```

* Client avec `hello.batch` : reçoit un seul message par tick
  `{"op":"data_relay_batch","payload":{"lobby_id":"…","items":[{"from":"uid","data":…}]}}`.
* Client sans : reçoit un `data_relay` par émetteur, au rythme du tick.
* Un émetteur ne reçoit jamais son propre état.
* Côté Rust, un tick volumineux peut être réparti sur plusieurs trames de batch
  (plafond de 1 Mio par batch) ; un élément trop gros est relayé seul.

## Relay binaire (`hello.binary`)

Le node ne parse jamais le contenu : c'est un blob opaque (MessagePack, format
maison…). Le lobby est celui où le joueur est entré.

| Sens | Octet 0 | Contenu |
|---|---|---|
| client → node | `0x01` RELAY | `data…` (relay immédiat) |
| client → node | `0x03` COALESCED | `data…` (état, comme `batch: true`) |
| node → client | `0x02` DATA_RELAY | `uidLen u8` · `uid` · `data…` |
| node → client | `0x04` DATA_RELAY_BATCH | `count u16 BE` · `{uidLen u8 · uid · len u32 BE · data…}×count` |

Les trames binaires ne sont livrées qu'aux clients `binary` (un client JSON ne
peut pas lire un blob opaque) ; ils reçoivent toujours les messages de contrôle
JSON (`player_joined`, `lobby_info`, …). Taille max : `MAX_RELAY_BYTES`.
Erreurs : `binary_not_negotiated`, `unknown_binary_op`, `relay_too_large`.

Côté Rust, le transport WebSocket est fourni par Axum. Aucun changement de
dépendance ; le lancement automatique de cloudflared reste propre à Node.js.
