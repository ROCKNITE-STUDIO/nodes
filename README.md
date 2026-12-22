# ROCKNITE-ONLINE — Node.js node

[Main repository / Dépôt principal](https://github.com/ROCKNITE-STUDIO/nodes/tree/main) · [Rust version / Version Rust](https://github.com/ROCKNITE-STUDIO/nodes/tree/rust)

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

Prérequis : Node.js 22 recommandé. Le transport intégré fonctionne sans dépendances optionnelles.

```bash
cp .env.example .env
npm ci --ignore-scripts --omit=optional
npm start
```

Tests : `npm test`. Pour le transport `ws`, installer les dépendances optionnelles et définir `NODE_TRANSPORT=ws`. Pour un tunnel Cloudflare, installer cloudflared depuis sa source officielle et définir `CLOUDFLARED_BIN`, `USE_CLOUDFLARED=1`, `CLOUDFLARED_HOSTNAME` et `CLOUDFLARED_TOKEN`. Ce node supporte le batching et le relais binaire négociés avec les clients compatibles.

## English — Installation

Node.js 22 is recommended. The built-in transport needs no optional dependencies. Copy the example and use the commands above. Run `npm test` to test. To use the ws transport, install optional dependencies and set `NODE_TRANSPORT=ws`. For a managed Cloudflare tunnel, install cloudflared from its official source and configure the variables listed above. Batching and binary relay are negotiated with compatible clients.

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
