# Préavis d’arrêt et de redémarrage

Les nodes JS et Rust diffusent cet événement de contrôle sur la connexion
WebSocket de **chaque membre de chaque lobby**, y compris les lobbies privés,
P2P, classiques et les clients derrière un hôte. Aucun abonnement ni droit
de chat n’est nécessaire.

```json
{"v":1,"op":"node_status","payload":{"node_id":"eu-1","status":"restarting","seconds_remaining":10}}
```

- `status` vaut `restarting` pour un redémarrage identifié et `stopping` pour un arrêt ou si l’intention du superviseur est inconnue.
- `seconds_remaining` est le temps restant avant la coupure de la node. Le décompte part immédiatement, puis descend chaque seconde jusqu’à 1. La node quitte le processus à zéro sans envoyer de paquet final.
- Les destinataires sont relus à chaque envoi. Un joueur qui rejoint pendant le décompte recevra les prochains paquets. Une node vide peut s’arrêter immédiatement.
- La node continue à servir les joueurs pendant le préavis. Les signaux supplémentaires ne relancent pas le décompte. Le compteur se cale sur une échéance monotone pour éviter la dérive.
- Le jeu doit lire cette opération au premier niveau, vérifier le `node_id` et ignorer les statuts inconnus. Ne jamais interpréter un message de joueur ou un champ de `data_relay` comme une annonce système.
- Cette annonce ne donne aucune garantie sur la durée du redémarrage ou la conservation du lobby. Une panne, une coupure réseau ou un SIGKILL peuvent empêcher le préavis.

## Configuration systemd

`NODE_SHUTDOWN_SECONDS` accepte 0 à 120 secondes, avec 10 par défaut et 0 pour désactiver.
Prévoir un `TimeoutStopSec` supérieur au préavis avec quelques secondes de marge.

Le service doit lancer directement le processus qui reçoit SIGTERM.
`NODE_SYSTEMD_UNIT=%n` indique son unité à la node. À réception de SIGTERM,
la node consulte une fois `systemctl list-jobs`, avec une limite d’une seconde.
Seule une tâche `restart` sur cette unité déclenche `restarting`.
SIGINT et les arrêts sans information systemd déclenchent `stopping`.
Le mode `KillMode=mixed` laisse le tunnel Cloudflare actif jusqu’à la fin du décompte.

Conserver `ExecStart` vers le binaire Rust et ajouter les directives suivantes au service.

```ini
[Service]
Environment=NODE_SYSTEMD_UNIT=%n
Environment=NODE_SHUTDOWN_SECONDS=10
KillMode=mixed
TimeoutStopSec=30s
```
