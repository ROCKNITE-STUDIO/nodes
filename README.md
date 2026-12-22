# ROCKNITE-ONLINE — Rust node

[Main repository / Dépôt principal](https://github.com/ROCKNITE-STUDIO/nodes/tree/main) · [Node.js version / Version Node.js](https://github.com/ROCKNITE-STUDIO/nodes/tree/nodejs)

## Disponibilité publique / Public availability

Pour apparaître dans les listes publiques, un node communautaire doit annoncer une URL comme `wss://node.example.org` (ou HTTPS, port 443, sans chemin ou avec /ws). Utiliser un domaine public, un certificat valide et transmettre les WebSockets sur /ws. Le port local peut rester 5001 derrière le proxy. Les adresses locales des exemples servent au développement. MAIN vérifie l'identifiant annoncé par hello_ack et la réponse au ping, indépendamment de NODE_HTTP_STATUS. Le contrôle ne crée aucun lobby. Une reconnexion relance la vérification.

For public discovery, advertise a public DNS name over WSS or HTTPS on port 443 with a valid certificate and route /ws to the node. MAIN checks the node ID and a matching pong before listing it. Local examples are for development. Checks do not require the HTTP status API.

## MAIN

Les adresses suivantes sont déjà dans `.env.example`. Configurez `NODE_ID`, `NODE_KEY`, `NODE_REGION` et `NODE_URL` avant le premier démarrage.

The following endpoints are already in `.env.example`. Set `NODE_ID`, `NODE_KEY`, `NODE_REGION` and `NODE_URL` before first startup.

```dotenv
MAIN_CONTROL_URL=wss://online-services.rocknite-studio.com/v1/online/control
MAIN_VALIDATE_URL=https://online-services.rocknite-studio.com/v1/online/internal/validate-session
```

## Français — Installation

Prérequis : Rust stable et Cargo. Depuis la racine :

```bash
cp .env.example .env
cargo build --release -p online-node
./target/release/online-node
```

Tests : `cargo test --workspace`. Ce node supporte le relais JSON, les lobbies publics/privés, les contrôles MAIN et les endpoints de santé. Le batching et le relais binaire sont négociés au `hello` (`batch: true`, `binary: true`), comme avec Node.js ; le lancement automatique de cloudflared reste propre à Node.js. `BATCH_HZ` fixe la fréquence (5–60 Hz, défaut 30).

## English — Installation

Requirements: stable Rust and Cargo. From the repository root, copy the example and build/run the commands above. Run `cargo test --workspace` for tests. This node supports JSON relay, public/private lobbies, MAIN controls and health endpoints. Batching and binary relay are negotiated at `hello` (`batch: true`, `binary: true`) just like Node.js; automatic cloudflared startup remains Node.js-only. `BATCH_HZ` sets the rate (5–60 Hz, default 30).

## Français — Configuration et sécurité

Copier `.env.example` vers `.env` et définir un ID unique, la région autorisée et l'URL publique du node. Générer une clé stable avec `openssl rand -hex 32`. Les clés non enregistrées sont communautaires, jamais officielles. Une clé générée automatiquement n'est pas persistante. Les deux adresses de MAIN sont préconfigurées pour la production. La validation requiert la clé du node connecté (`X-Node-Key`). Pour tester en local, remplacez les deux adresses avant le démarrage. Pour servir les clients en WSS, installer un proxy TLS devant le listener local. Ne jamais transmettre un token de compte au node ; utiliser uniquement un token de session ONLINE. Les nodes WS/HTTP sont masqués par défaut et ne servent jamais de secours automatiques. Ne jamais commiter `.env`, les clés ou les données joueurs. Les opérateurs ont accès au trafic de leur node : ne lui envoyer aucune donnée privée inutile.

## English — Configuration and security

Copy `.env.example` to `.env` and set a unique ID, allowed region and public node URL. Generate a persistent key with `openssl rand -hex 32`. Unregistered keys are community keys, never official. Auto-generated keys are ephemeral. Both MAIN endpoints are preconfigured for production. Validation requires the connected node’s key (`X-Node-Key`). For local testing, replace both URLs before startup. To serve clients over WSS, put a TLS reverse proxy in front of the local listener. Never send account tokens to a node; use ONLINE session tokens only. WS/HTTP nodes are hidden by default and never automatic fallbacks. Never commit `.env`, keys or player data. Operators can see traffic on their own nodes; do not send unnecessary private data.

Protocole de relais / Relay protocol: [RELAY.md](RELAY.md).

## Licence / License

Copyright © 2026 ROCKNITE-STUDIO & Satanas1275. [Original source / Source originale](https://github.com/ROCKNITE-STUDIO/nodes). See / Voir [LICENSE](LICENSE). Commercial use is permitted, but selling the software or charging for node access requires explicit written permission. Utilisation commerciale autorisée, mais revente du logiciel ou accès payant au node soumis à autorisation écrite explicite. Free redistribution must retain the license and attribution / La redistribution gratuite doit conserver la licence et les crédits.

## Protocole de jeu / Game protocol

- [Salons P2P et hôte unique / P2P and hosted lobbies](LOBBIES.md)
- [Chat, voix et modération / Chat, voice and moderation](LOBBY_CHAT.md)
- [Préavis d’arrêt et de redémarrage / Shutdown and restart notices](NODE_STATUS.md)
