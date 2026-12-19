# ROCKNITE-STUDIO Nodes

[Node.js](https://github.com/ROCKNITE-STUDIO/nodes/tree/nodejs) · [Rust](https://github.com/ROCKNITE-STUDIO/nodes/tree/rust) · [Licence / License](LICENSE)

## Français

Choisissez une branche pour héberger un node communautaire ROCKNITE-ONLINE. Chaque branche contient le code, les tests, un exemple de configuration et un guide d’installation.

| Branche | Environnement | Guide |
| --- | --- | --- |
| [nodejs](https://github.com/ROCKNITE-STUDIO/nodes/tree/nodejs) | Node.js 22 recommandé, démarrage automatique de Cloudflare Tunnel en option | [Installation Node.js](https://github.com/ROCKNITE-STUDIO/nodes/blob/nodejs/README.md) |
| [rust](https://github.com/ROCKNITE-STUDIO/nodes/tree/rust) | Rust stable et Cargo | [Installation Rust](https://github.com/ROCKNITE-STUDIO/nodes/blob/rust/README.md) |

Les fichiers `.env.example` des deux branches pointent déjà vers MAIN en production (`online-services.rocknite-studio.com`). Configurez votre identifiant, votre clé, votre région et votre URL publique avant de démarrer. Prévoyez un domaine public avec un certificat valide et un accès WebSocket sur `/ws` en TLS sur le port 443. Gardez votre fichier `.env` et vos clés privés.

## English

Choose the [Node.js branch](https://github.com/ROCKNITE-STUDIO/nodes/tree/nodejs) or the [Rust branch](https://github.com/ROCKNITE-STUDIO/nodes/tree/rust) to host a ROCKNITE-ONLINE community node. Each branch includes source, tests, configuration examples and installation instructions.

Both branches ship `.env.example` configured for the production MAIN service (`online-services.rocknite-studio.com`). Set your node ID, key, region and public URL before startup. Use a public domain with a valid certificate and WebSocket access at `/ws` over TLS on port 443. Keep your `.env` file and keys private.

## Licence / License

[ROCKNITE-STUDIO Nodes License v1.0](LICENSE) · Source available

La vente du logiciel et l’accès payant aux nodes nécessitent une autorisation écrite. Selling the software or charging for node access requires written permission.

Copyright © 2026 ROCKNITE-STUDIO & Satanas1275.
