# Salons gérés par le jeu

Déployer MAIN avant les nodes. Le jeu active cette extension sur chaque connexion et attend la confirmation `hello_ack.payload.lobby_controls == true` avant de créer ou rejoindre un salon géré. Si la confirmation manque, rester en mode classique ou signaler que la node est incompatible. Ne jamais supposer le routage hôte sur une ancienne node.

```json
{"v":1,"op":"hello","payload":{"game_id":"mon-jeu","lobby_controls":true}}
```

Conserver l'authentification habituelle. Les mêmes contrôles de classe, de jeu, de capacité et de session s'appliquent aux deux modes. Une connexion sans cette option garde le protocole et le routage historiques. Les salons automatiques restent partagés entre pairs sans responsable.

## Créer et rejoindre

```json
{"v":1,"op":"create_lobby","payload":{"game_id":"mon-jeu","mode":"host","public":true,"max_players":8,"name":"Soirée coop"}}
```

* En mode `host`, chaque client envoie ses données de jeu à l'hôte. L'hôte diffuse aux clients. Le jeu hébergé calcule et renvoie l'état de la partie. Le relais filtre les messages JSON et binaires, immédiats et groupés.
* En mode `p2p` (par défaut), tous les pairs peuvent émettre vers tous les autres via la node. Le créateur peut modifier le nom et la visibilité. Personne ne peut expulser ni bannir par ces commandes.
* Pour obtenir les salons classiques et gérés, utiliser `GET /v1/online/lobbies?game_id=mon-jeu&lobby_controls=true`. Sans cette option MAIN ne renvoie que les classiques. Un salon géré public expose `mode` et `name`. Un salon privé est exclu du prochain rapport public. Un listing mis en cache peut rester périmé, mais la node applique le changement immédiatement.
* Utiliser le `join` habituel avec `room_id` en public, `code` en privé ou une invitation validée. Un salon géré répond après `lobby_info` par `lobby_state`. Un salon classique ne produit pas cet événement.

## Modifier le salon

Chaque ligne représente une commande distincte. Remplacer les identifiants par ceux du salon et du joueur.

```jsonl
{"v":1,"op":"update_lobby","payload":{"lobby_id":"ID","name":"Finale","public":false}}
{"v":1,"op":"update_lobby","payload":{"lobby_id":"ID","public":true}}
{"v":1,"op":"kick_player","payload":{"lobby_id":"ID","player_uid":"UID"}}
{"v":1,"op":"ban_player","payload":{"lobby_id":"ID","player_uid":"UID"}}
```

Une mise à jour accepte un ou deux champs. Le nom est du texte brut, limité à 48 caractères Unicode. Une chaîne vide efface le nom. Afficher comme texte, sans interpréter de HTML. L'identifiant, les joueurs, la capacité et la classe restent inchangés. Le préfixe de l'identifiant ne décrit que la visibilité à la création.

La node diffuse `lobby_state` aux membres lors des modifications et changements de responsable. Par défaut, seul le responsable reçoit le code privé à six caractères. Avec `share_code: true`, les membres le reçoivent aussi. Le retour en public l'invalide. Le prochain passage en privé génère un code.

```json
{"v":1,"op":"lobby_state","payload":{"lobby_id":"ID","mode":"host","public":false,"name":"Finale","owner_uid":"A","host_uid":"A","code":"ABCDEF"}}
```

En P2P, `host_uid` vaut null. Au départ du responsable, la node choisit le plus petit UID restant par ordre lexicographique. Le jeu doit gérer la transmission de l'état de simulation au nouvel hôte. La node ne stocke pas la simulation.

Seul l'hôte peut cibler un autre membre. La cible reçoit `kicked` avec le motif `kicked` ou `banned`, les autres reçoivent `player_left`. Le socket reste ouvert. Une expulsion autorise un retour. Le ban refuse le même UID par ID, code ou invitation jusqu’au déban ou à la disparition du salon (4 096 UID maximum). Un invité peut conserver son UID avec `guest_key`. Changer de clé peut changer son UID. Aucun ban global ou par IP. Les erreurs incluent `not_owner`, `not_host`, `bad_target`, `bad_update`, `ban_limit` et `lobby_banned`.
