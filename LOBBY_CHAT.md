# Chat et modération des lobbies

Les commandes utilisent l’enveloppe JSON v1 habituelle. Les noms ci-dessous
sont les valeurs de `op`. Les champs indiqués appartiennent à `payload`.

## Négociation

Le client transmet `lobby_controls: true` et `chat_v1: true` dans `hello`.
Le serveur confirme ces capacités et `moderation_v1` dans `hello_ack`.
Le créateur active le chat dédié pour son lobby géré. Les clients consultent
`lobby_state.chat_v1` avant tout envoi. Les anciens salons conservent leur relais.
Dans les salons avec chat dédié, les anciennes enveloppes de chat Multi,
directes ou transmises par l’hôte, sont refusées avant la mise en lot.

Le client peut inclure dans `hello.guest_key` un secret aléatoire de 32 octets
codé en 64 chiffres hexadécimaux minuscules, distinct pour chaque node. Utiliser
WSS et exclure ce champ des journaux. La node en dérive un identifiant anonyme
stable. L’identité de compte prend la priorité après authentification.
Un changement de clé peut changer l’identité. Le ban anonyme ne garantit donc
pas l’exclusion durable d’une personne.

Avec `share_code: true` dans `create_lobby`, les membres reçoivent le code
privé dans `lobby_state.code` pour se reconnecter. Par défaut, seul le propriétaire
le reçoit. Lors du retour en public, effacer le code côté client.

## Messages

`chat` reçoit `lobby_id` et `text`. Le serveur vérifie la connexion, la présence
dans le lobby, le droit d’écrire, le texte non vide de 120 caractères maximum
et un intervalle minimal de 500 ms. Il diffuse `chat_message` aux **autres**
membres avec `lobby_id`, `from`, `username` et `text`, même en mode hôte.
L’expéditeur affiche localement son propre message. Les erreurs `chat_rate`,
`chat_banned`, `bad_chat`, `chat_unavailable` et `use_chat` ne nécessitent
aucune reconnexion.

## Voix binaire

Le créateur annonce `voice_v1: true` et `lobby_controls: true` dans `hello`.
Le serveur confirme dans `hello_ack.voice_v1`. Le mode du salon est indiqué
par `lobby_state.voice_v1`. Cette option est indépendante du relais binaire
générique et du regroupement de paquets. Seuls les clients qui ont négocié
la voix reçoivent des trames vocales. Pour mélanger anciennes et nouvelles
versions de Multi, créer un salon classique sans cette option.

| Sens | Trame WebSocket binaire |
| --- | --- |
| Client vers node | `0x05` puis un paquet Opus brut |
| Node vers client | `0x06`, longueur de l’UID sur un octet, UID UTF-8, paquet Opus |

Multi encode 60 ms en mono à 16 kHz. La node limite chaque paquet à 400
octets de données et vérifie la connexion, le salon courant et le droit de
parler. Elle tolère quatre paquets rapprochés puis 20 par seconde. Elle
ajoute l’UID de l’expéditeur et transmet directement aux autres participants,
sans écho, sans décodage ni regroupement. Ne pas transmettre de voix via
`relay` dans ce mode. La proximité est un filtrage local à la réception
et ne garantit aucune confidentialité.

## Administration

Seule la connexion du propriétaire d’un lobby en mode `host` peut gérer les
trois listes. Toutes les commandes demandent `lobby_id`. Sauf pour `list_bans`,
indiquer aussi `player_uid`.

| Commande | Effet |
| --- | --- |
| `list_bans` | Récupère les trois listes, notamment après une migration. |
| `ban_player` et `unban_player` | Exclut du lobby ou permet de le rejoindre à nouveau. |
| `ban_voice` et `unban_voice` | Coupe ou rétablit l’émission audio. L’écoute et le texte restent disponibles. |
| `ban_chat` et `unban_chat` | Bloque ou rétablit l’écriture. La lecture et la voix restent disponibles. |

Le propriétaire reçoit `ban_list` après mise à jour ou sur demande. Les tableaux
`players`, `voice` et `chat` contiennent chacun des objets `player_uid` et `username`.
Le joueur concerné reçoit son propre état dans `lobby_state.chat_banned` et `lobby_state.voice_banned`.
Le déban fonctionne aussi hors ligne. Les trois listes sont indépendantes,
restent en mémoire lors de la migration et disparaissent à la fermeture du lobby.
