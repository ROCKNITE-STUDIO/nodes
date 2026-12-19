use std::collections::{HashMap, HashSet};

use online_protocol::{ControlLimits, ControlLobbyState, LobbyClass, LobbyStatus, PlayerInfo, PlayerView};
use tokio::sync::mpsc::UnboundedSender;

use crate::relay::{self, BinaryItem, Caps, JsonItem, RelayData};

/// Message envoyé à une connexion cliente par le node. `Close` permet à une
/// action d'administration (kick, suppression de lobby) de terminer proprement
/// le WebSocket au lieu de laisser le joueur connecté à un lobby disparu.
#[derive(Debug, Clone)]
pub enum ClientOut {
    Text(String),
    Binary(axum::body::Bytes),
    Close,
}

/// Canal de sortie d'une connexion cliente.
pub type ClientSink = UnboundedSender<ClientOut>;

/// Statuts pilotés par la présence des joueurs (`in_game`, `waiting`…) ou par
/// la capacité du lobby (`full`). Le `maintenance` reste une décision externe.
fn status_from_state(state: &str) -> Option<LobbyStatus> {
    match state {
        "in_game" => Some(LobbyStatus::InGame),
        "waiting" => Some(LobbyStatus::Waiting),
        "maintenance" => Some(LobbyStatus::Maintenance),
        _ => None,
    }
}

/// Un joueur connecté à un lobby de CE node.
pub struct Player {
    pub uid: String,
    pub username: String,
    pub tx: ClientSink,
    caps: Caps,
    pending: Option<RelayData>,
    /// Preuve d'entitlements fournie par le joueur (opaque pour le node).
    /// Relais uniquement : le node ne vérifie ni ne modifie la signature.
    pub entitlements: Option<serde_json::Value>,
}

/// Un lobby est local au node. Il ne contient que des joueurs de CE node.
/// Aucune coordination inter-node : c'est voulu (pas de cascade).
pub struct Lobby {
    pub id: String,
    pub class: LobbyClass,
    pub game_id: String,
    pub max_players: usize,
    pub players: HashMap<String, Player>,
    /// Statut courant ; recalculé quand la capacité est atteinte, piloté par
    /// les annonces `presence` sinon.
    pub status: LobbyStatus,
    /// Code à 6 caractères d'un lobby PRIVÉ (`None` pour un lobby public).
    pub code: Option<String>,
    /// `true` pour un lobby PRIVÉ : jamais listé, seul son code y donne accès.
    pub private: bool,
    /// `true` si la capacité a été choisie à la création par un joueur (lobby
    /// privé ou public créé via `create_lobby`). Une limite admin baissée la
    /// réduit, mais ne la remplace pas.
    pub client_created: bool,
}

impl Lobby {
    fn effective_status(&mut self) -> LobbyStatus {
        if self.max_players > 0 && self.players.len() >= self.max_players {
            self.status = LobbyStatus::Full;
        } else if self.status == LobbyStatus::Full {
            self.status = LobbyStatus::Waiting;
        }
        self.status
    }

    fn is_full(&self) -> bool {
        self.max_players > 0 && self.players.len() >= self.max_players
    }
}

/// Capacité maximale d'un lobby créé par un joueur (privé ou public), bornage
/// de la valeur demandée. `0` côté config node reste « illimité ».
pub const MAX_PRIVATE_PLAYERS: u32 = 64;

/// (id, joueurs, règles) d'un lobby donné.
fn info_of(lobby: &Lobby) -> (String, Vec<PlayerView>, Vec<String>) {
    (
        lobby.id.clone(),
        lobby
            .players
            .values()
            .map(|p| PlayerView {
                player_uid: p.uid.clone(),
                username: p.username.clone(),
                entitlements: p.entitlements.clone(),
            })
            .collect(),
        rules_for(lobby.class),
    )
}

pub fn lobby_key(game_id: &str, class: LobbyClass) -> String {
    format!("{}::{}", game_id, class.as_str())
}

pub struct LobbyManager {
    /// Capacité par défaut d'un lobby public (0 = illimité).
    max_players_per_lobby: usize,
    /// Nombre total de joueurs simultanés sur le node (0 = illimité).
    max_players_total: usize,
    /// Nombre maximum de lobbies hébergés (0 = illimité).
    max_lobbies: usize,
    lobbies: HashMap<String, Lobby>,
    dirty_relays: HashSet<String>,
}

impl LobbyManager {
    /// Constructeur historique : capacité par lobby, sans plafond de node.
    /// Utilisé par les tests ; le binaire passe par [`Self::with_limits`].
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn new(max_players_per_lobby: usize) -> Self {
        Self {
            max_players_per_lobby,
            max_players_total: 0,
            max_lobbies: 0,
            lobbies: HashMap::new(),
            dirty_relays: HashSet::new(),
        }
    }

    /// Constructeur complet : capacité par lobby, total node, nombre de lobbies.
    pub fn with_limits(
        max_players_per_lobby: usize,
        max_players_total: usize,
        max_lobbies: usize,
    ) -> Self {
        Self {
            max_players_per_lobby,
            max_players_total,
            max_lobbies,
            lobbies: HashMap::new(),
            dirty_relays: HashSet::new(),
        }
    }

    /// Limites réellement appliquées (envoyées à MAIN dans chaque rapport).
    pub fn limits(&self) -> ControlLimits {
        ControlLimits {
            max_players: self.max_players_total as u32,
            max_players_per_lobby: self.max_players_per_lobby as u32,
            max_lobbies: self.max_lobbies as u32,
        }
    }

    /// Remplace les limites à chaud (ordre `set_limits` de MAIN).
    ///
    /// La capacité du lobby public par défaut suit immédiatement la nouvelle
    /// limite. Un lobby créé par un joueur (privé ou public) garde sa capacité
    /// demandée mais ne peut pas dépasser la nouvelle limite ; on ne l'augmente
    /// jamais à sa place.
    pub fn set_limits(&mut self, limits: ControlLimits) {
        self.max_players_per_lobby = limits.max_players_per_lobby as usize;
        self.max_players_total = limits.max_players as usize;
        self.max_lobbies = limits.max_lobbies as usize;
        for lobby in self.lobbies.values_mut() {
            if lobby.client_created {
                if self.max_players_per_lobby > 0 {
                    lobby.max_players = lobby.max_players.min(self.max_players_per_lobby);
                }
            } else {
                lobby.max_players = self.max_players_per_lobby;
                lobby.effective_status();
            }
        }
    }

    pub fn lobby_count(&self) -> usize { self.lobbies.len() }

    pub fn total_players(&self) -> u32 {
        self.lobbies.values().map(|l| l.players.len() as u32).sum()
    }

    /// Refuse l'entrée si le node a atteint son quota global.
    fn ensure_node_slot(&self) -> Result<(), JoinError> {
        if self.max_players_total > 0 && self.total_players() as usize >= self.max_players_total {
            Err(JoinError::NodeFull)
        } else {
            Ok(())
        }
    }

    fn get_or_create(
        &mut self,
        game_id: &str,
        class: LobbyClass,
    ) -> Result<&mut Lobby, JoinError> {
        let key = lobby_key(game_id, class);
        if !self.lobbies.contains_key(&key) {
            if self.max_lobbies > 0 && self.lobbies.len() >= self.max_lobbies {
                return Err(JoinError::LobbyLimit);
            }
            self.lobbies.insert(
                key.clone(),
                Lobby {
                    id: key.clone(),
                    class,
                    game_id: game_id.to_string(),
                    max_players: self.max_players_per_lobby,
                    players: HashMap::new(),
                    status: LobbyStatus::Waiting,
                    code: None,
                    private: false,
                    client_created: false,
                },
            );
        }
        Ok(self.lobbies.get_mut(&key).expect("lobby inséré ci-dessus"))
    }

    /// ID interne d'un lobby privé à partir de son code.
    /// ID interne d'un lobby privé : UUID aléatoire, **sans aucun rapport avec
    /// le code** (la possession de l'ID ne doit jamais permettre de join).
    fn private_id() -> String {
        format!("private::{}", online_protocol::new_id())
    }

    /// ID d'un lobby public créé par un joueur. Distinct de l'ID `game::class`
    /// du lobby public par défaut : les deux peuvent coexister sur un node.
    fn public_id() -> String {
        format!("public::{}", online_protocol::new_id())
    }

    /// Capacité d'un lobby créé par un joueur : valeur demandée bornée par la
    /// limite admin par lobby (0 = illimité) puis par le plafond absolu
    /// [`MAX_PRIVATE_PLAYERS`].
    fn created_capacity(&self, max_players: Option<u32>) -> u32 {
        let hard_cap = if self.max_players_per_lobby > 0 {
            self.max_players_per_lobby.min(MAX_PRIVATE_PLAYERS as usize)
        } else {
            MAX_PRIVATE_PLAYERS as usize
        };
        max_players
            .map(|m| (m as usize).clamp(1, hard_cap))
            .unwrap_or(hard_cap) as u32
    }

    /// Recherche un lobby par son code (insensible à la casse).
    pub fn find_by_code(&self, code: &str) -> Option<&Lobby> {
        let wanted = code.trim().to_uppercase();
        if wanted.is_empty() {
            return None;
        }
        self.lobbies
            .values()
            .find(|l| l.code.as_deref() == Some(wanted.as_str()))
    }

    /// Retire les lobbies vides (Waiting) — évite une fuite de lobbies morts
    /// dans les rapports d'état. Appelé après chaque départ.
    pub fn prune_empty(&mut self) {
        self.lobbies.retain(|lobby_id, lobby| {
            let keep = !lobby.players.is_empty();
            if !keep {
                tracing::debug!("lobby retiré (vide): {lobby_id}");
            }
            keep
        });
    }

    /// Statut actuel d'un lobby (id fourni par `find_info` / current_lobby).
    pub fn set_status(&mut self, lobby_id: &str, status: LobbyStatus) {
        if let Some(lobby) = self.lobbies.get_mut(lobby_id) {
            tracing::info!("lobby {} passe à {}", lobby_id, status.as_str());
            lobby.status = status;
        }
    }

    /// Applique une annonce de présence d'un joueur ; seule la présence du
    /// joueur (ou un statut libre) donne le droit de changer le statut.
    pub fn apply_presence(&mut self, uid: &str, lobby_id: &str, state: &str) -> bool {
        let Some(status) = status_from_state(state) else {
            return false;
        };
        let Some(current) = self.find_info(uid) else {
            return false;
        };
        if current.0 != lobby_id {
            return false;
        }
        self.set_status(lobby_id, status);
        true
    }

    /// Vue complète des lobbies pour le rapport d'état vers MAIN.
    pub fn snapshot(&self) -> Vec<ControlLobbyState> {
        self.lobbies
            .values()
            .map(|l| {
                let mut s = l.status;
                if l.max_players > 0 && l.players.len() >= l.max_players {
                    s = LobbyStatus::Full;
                } else if s == LobbyStatus::Full {
                    // La place s'est libérée : le lobby redevient jouable.
                    s = LobbyStatus::Waiting;
                }
                ControlLobbyState {
                    lobby_id: l.id.clone(),
                    game_id: l.game_id.clone(),
                    class: l.class,
                    players: l.players.len() as u32,
                    max_players: l.max_players as u32,
                    status: s,
                    private: l.private,
                    player_list: l
                        .players
                        .values()
                        .map(|p| PlayerInfo {
                            player_uid: p.uid.clone(),
                            username: p.username.clone(),
                        })
                        .collect(),
                }
            })
            .collect()
    }

    /// Lobby d'un joueur NON-AUTHENTIFIÉ (sans token ONLINE).
    ///
    /// Règle : préfère `crack` ; si le lobby crack est sous-peuplé, le joueur
    /// rejoint `cheater` (au lieu d'un lobby crack quasi vide).
    pub fn join_unauth(
        &mut self,
        game_id: &str,
        uid: &str,
        username: &str,
        tx: ClientSink,
        min_crack: usize,
    ) -> Result<JoinOutcome, JoinError> {
        let crack_count = self
            .lobbies
            .get(&lobby_key(game_id, LobbyClass::Crack))
            .map(|l| l.players.len())
            .unwrap_or(0);

        let class = if crack_count >= min_crack {
            LobbyClass::Crack
        } else if self
            .lobbies
            .get(&lobby_key(game_id, LobbyClass::Cheater))
            .map(|l| !l.players.is_empty())
            .unwrap_or(false)
        {
            LobbyClass::Cheater
        } else {
            LobbyClass::Crack
        };

        let moved = class != LobbyClass::Crack;
        let outcome = self.join(game_id, class, uid, username, tx)?;
        Ok(JoinOutcome {
            outcome: outcome.outcome,
            moved,
            class,
            max_players: outcome.max_players,
            code: outcome.code,
        })
    }

    pub fn join(
        &mut self,
        game_id: &str,
        class: LobbyClass,
        uid: &str,
        username: &str,
        tx: ClientSink,
    ) -> Result<JoinOutcome, JoinError> {
        if self.find_info(uid).is_some() {
            return Err(JoinError::AlreadyJoined);
        }
        self.ensure_node_slot()?;

        let (max_players, code) = {
            let lobby = self.get_or_create(game_id, class)?;
            if lobby.is_full() {
                return Err(JoinError::Full);
            }
            lobby.players.insert(
                uid.to_string(),
                Player {
                    uid: uid.to_string(),
                    username: username.to_string(),
                    tx,
                    caps: Caps::default(),
                    pending: None,
                    entitlements: None,
                },
            );
            lobby.effective_status();
            (lobby.max_players as u32, lobby.code.clone())
        };

        let info = info_of(
            self.lobbies
                .get(&lobby_key(game_id, class))
                .expect("lobby créé ci-dessus"),
        );
        Ok(JoinOutcome {
            outcome: info,
            moved: false,
            class,
            max_players,
            code,
        })
    }

    /// Crée un lobby PRIVÉ (code à 6 caractères) et y place le créateur.
    /// Le code est à partager pour que d'autres joueurs rejoignent ce lobby
    /// précis via `join_by_code`.
    pub fn create_private(
        &mut self,
        game_id: &str,
        class: LobbyClass,
        uid: &str,
        username: &str,
        tx: ClientSink,
        max_players: Option<u32>,
    ) -> Result<JoinOutcome, JoinError> {
        if self.find_info(uid).is_some() {
            return Err(JoinError::AlreadyJoined);
        }
        self.ensure_node_slot()?;
        if self.max_lobbies > 0 && self.lobbies.len() >= self.max_lobbies {
            return Err(JoinError::LobbyLimit);
        }

        let requested = self.created_capacity(max_players);
        let capacity = requested as usize;

        // Code unique parmi les lobbies vivants du node.
        let code = loop {
            let candidate = online_protocol::generate_lobby_code();
            if self.find_by_code(&candidate).is_none() {
                break candidate;
            }
        };

        let id = Self::private_id();
        let mut players = HashMap::new();
        players.insert(
            uid.to_string(),
            Player {
                uid: uid.to_string(),
                username: username.to_string(),
                tx,
                caps: Caps::default(),
                pending: None,
                entitlements: None,
            },
        );

        let lobby = Lobby {
            id: id.clone(),
            class,
            game_id: game_id.to_string(),
            max_players: capacity,
            players,
            status: LobbyStatus::Waiting,
            code: Some(code.clone()),
            private: true,
            client_created: true,
        };
        self.lobbies.insert(id.clone(), lobby);

        let info = info_of(self.lobbies.get(&id).expect("lobby privé inséré"));
        Ok(JoinOutcome {
            outcome: info,
            moved: false,
            class,
            max_players: requested,
            code: Some(code),
        })
    }

    /// Crée un lobby PUBLIC avec la capacité demandée et y place le créateur.
    ///
    /// Aucun code n'est généré : le lobby apparaît dans le listing MAIN (via
    /// le rapport d'état du node) et se rejoint avec `join { room_id }`. Son ID
    /// (`public::<uuid>`) est distinct du `game::class` créé par un `join`
    /// aléatoire, pour ne pas remplacer un lobby déjà ouvert.
    pub fn create_public(
        &mut self,
        game_id: &str,
        class: LobbyClass,
        uid: &str,
        username: &str,
        tx: ClientSink,
        max_players: Option<u32>,
    ) -> Result<JoinOutcome, JoinError> {
        if self.find_info(uid).is_some() {
            return Err(JoinError::AlreadyJoined);
        }
        self.ensure_node_slot()?;
        if self.max_lobbies > 0 && self.lobbies.len() >= self.max_lobbies {
            return Err(JoinError::LobbyLimit);
        }

        let requested = self.created_capacity(max_players);
        let id = Self::public_id();
        let mut players = HashMap::new();
        players.insert(
            uid.to_string(),
            Player {
                uid: uid.to_string(),
                username: username.to_string(),
                tx,
                caps: Caps::default(),
                pending: None,
                entitlements: None,
            },
        );

        let lobby = Lobby {
            id: id.clone(),
            class,
            game_id: game_id.to_string(),
            max_players: requested as usize,
            players,
            status: LobbyStatus::Waiting,
            code: None,
            private: false,
            client_created: true,
        };
        self.lobbies.insert(id.clone(), lobby);

        let info = info_of(self.lobbies.get(&id).expect("lobby public inséré"));
        Ok(JoinOutcome {
            outcome: info,
            moved: false,
            class,
            max_players: requested,
            code: None,
        })
    }

    /// Rejoint le lobby dont le code est fourni (lobby privé). Seul le code
    /// donne accès à un lobby privé — voir `join_specific`.
    pub fn join_by_code(
        &mut self,
        code: &str,
        game_id: &str,
        uid: &str,
        username: &str,
        tx: ClientSink,
    ) -> Result<JoinOutcome, JoinError> {
        let wanted = code.trim().to_uppercase();
        let id = self
            .find_by_code(&wanted)
            .map(|l| l.id.clone())
            .ok_or(JoinError::NotFound)?;
        // Accès autorisé : le code a été prouvé ci-dessus.
        self.join_core(&id, game_id, uid, username, tx, false)
    }

    /// Rejoint un lobby précis par son ID (issue du listing MAIN).
    /// Un lobby PRIVÉ n'est jamais joinable par son ID : seul son code l'est.
    pub fn join_specific(
        &mut self,
        lobby_id: &str,
        game_id: &str,
        uid: &str,
        username: &str,
        tx: ClientSink,
    ) -> Result<JoinOutcome, JoinError> {
        self.join_core(lobby_id, game_id, uid, username, tx, true)
    }

    /// Cœur du join par ID. `public_only` interdit l'accès aux lobbies privés :
    /// l'ID d'un lobby privé est un UUID qui peut fuiter (logs, rapports…),
    /// seul le code doit pouvoir y donner accès.
    fn join_core(
        &mut self,
        lobby_id: &str,
        game_id: &str,
        uid: &str,
        username: &str,
        tx: ClientSink,
        public_only: bool,
    ) -> Result<JoinOutcome, JoinError> {
        if self.find_info(uid).is_some() {
            return Err(JoinError::AlreadyJoined);
        }
        self.ensure_node_slot()?;

        // Le lobby doit exister sur CE node et appartenir au jeu de la session.
        let Some(existing) = self.lobbies.get(lobby_id) else {
            return Err(JoinError::NotFound);
        };
        if existing.game_id != game_id {
            return Err(JoinError::NotFound);
        }
        if public_only && existing.private {
            return Err(JoinError::NotFound);
        }
        if existing.is_full() {
            return Err(JoinError::Full);
        }
        let class = existing.class;
        let max_players = existing.max_players as u32;
        let code = existing.code.clone();

        let lobby = self
            .lobbies
            .get_mut(lobby_id)
            .expect("lobby vérifié ci-dessus");
        lobby.players.insert(
            uid.to_string(),
            Player {
                uid: uid.to_string(),
                username: username.to_string(),
                tx,
                caps: Caps::default(),
                pending: None,
                entitlements: None,
            },
        );
        lobby.effective_status();

        let info = info_of(self.lobbies.get(lobby_id).expect("lobby vérifié ci-dessus"));
        Ok(JoinOutcome {
            outcome: info,
            moved: false,
            class,
            max_players,
            code,
        })
    }

    /// Retire un joueur ; renvoie (id lobby, classe, jeu).
    pub fn owns_connection(&self, uid: &str, tx: &ClientSink) -> bool {
        self.lobbies.values().any(|l| l.players.get(uid).is_some_and(|p| p.tx.same_channel(tx)))
    }

    pub fn target_class(&self, target: &str, by_code: bool) -> Option<LobbyClass> {
        (if by_code { self.find_by_code(target) } else { self.lobbies.get(target) }).map(|l| l.class)
    }

    pub fn leave(&mut self, uid: &str) -> Option<(String, LobbyClass, String)> {
        let result = self.find_info(uid).map(|(lid, class)| {
            let game = self
                .lobbies
                .get(&lid)
                .map(|l| l.game_id.clone())
                .unwrap_or_default();
            (lid, class, game)
        });

        if let Some((lid, _, _)) = &result {
            if let Some(lobby) = self.lobbies.get_mut(lid) {
                lobby.players.remove(uid);
            }
        }
        self.prune_empty();
        result
    }

    /// Retire un joueur d'un lobby PRÉCIS (action admin). Renvoie le joueur
    /// expulsé pour que l'appelant lui envoie `kicked` puis ferme sa connexion.
    /// Un uid qui n'est pas dans ce lobby n'est pas retiré d'un autre : le
    /// ciblage admin ne doit jamais frapper à côté.
    pub fn kick(&mut self, lobby_id: &str, uid: &str) -> Option<Player> {
        let removed = self
            .lobbies
            .get_mut(lobby_id)
            .and_then(|lobby| lobby.players.remove(uid));
        if removed.is_some() {
            self.prune_empty();
        }
        removed
    }

    /// Supprime un lobby entier (action admin) et renvoie ses joueurs pour que
    /// l'appelant les déconnecte. Un lobby privé disparaît aussi : son code
    /// devient invalide.
    pub fn delete_lobby(&mut self, lobby_id: &str) -> Option<Lobby> {
        let lobby = self.lobbies.remove(lobby_id);
        if lobby.is_some() {
            tracing::info!("lobby supprimé par l'admin: {lobby_id}");
        }
        lobby
    }

    pub fn find_info(&self, uid: &str) -> Option<(String, LobbyClass)> {
        for (lid, lobby) in &self.lobbies {
            if lobby.players.contains_key(uid) {
                return Some((lid.clone(), lobby.class));
            }
        }
        None
    }

    /// Informations d'un lobby public (id `game::class`) ; sert aux tests.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn info(&self, game_id: &str, class: LobbyClass) -> (String, Vec<PlayerView>, Vec<String>) {
        let key = lobby_key(game_id, class);
        match self.lobbies.get(&key) {
            Some(lobby) => info_of(lobby),
            None => (key, Vec::new(), rules_for(class)),
        }
    }

    /// Attache (ou efface avec `None`) la preuve d'entitlements d'un joueur
    /// déjà présent dans un lobby. Utilisée juste après un `join`/`create_lobby`.
    /// Renvoie `false` si le joueur n'est dans aucun lobby.
    pub fn set_entitlements(&mut self, uid: &str, entitlements: Option<serde_json::Value>) -> bool {
        for lobby in self.lobbies.values_mut() {
            if let Some(player) = lobby.players.get_mut(uid) {
                player.entitlements = entitlements;
                return true;
            }
        }
        false
    }

    /// Vue des joueurs d'un lobby, preuves comprises (`lobby_info`,
    /// `player_joined`). `None` si le lobby n'existe plus.
    pub fn players_of(&self, lobby_id: &str) -> Option<Vec<PlayerView>> {
        self.lobbies.get(lobby_id).map(|lobby| info_of(lobby).1)
    }

    /// Update the negotiated capabilities only on the owning connection.
    pub fn set_caps(&mut self, uid: &str, tx: &ClientSink, caps: Caps) {
        for lobby in self.lobbies.values_mut() {
            if let Some(player) = lobby.players.get_mut(uid) {
                if player.tx.same_channel(tx) { player.caps = caps; }
                return;
            }
        }
    }

    /// Check membership and enqueue/broadcast atomically under the lobby lock.
    /// Pending data belongs to the live Player, so all leave/kick/delete paths
    /// discard it automatically, even if the same UID rejoins before a tick.
    pub fn relay(
        &mut self, lobby_id: &str, uid: &str, tx: &ClientSink,
        data: RelayData, coalesced: bool,
    ) -> bool {
        let Some(lobby) = self.lobbies.get_mut(lobby_id) else { return false; };
        let Some(player) = lobby.players.get_mut(uid) else { return false; };
        if !player.tx.same_channel(tx) { return false; }
        let coalesced = match &data {
            RelayData::Json(_) => coalesced && player.caps.batch,
            RelayData::Binary(_) => {
                if !player.caps.binary || uid.len() > u8::MAX as usize { return false; }
                coalesced
            }
        };
        if coalesced {
            player.pending = Some(data);
            self.dirty_relays.insert(lobby_id.to_string());
            return true;
        }
        let (out, binary) = match data {
            RelayData::Json(json) => (ClientOut::Text(relay::json_single(lobby_id, uid, &json)), false),
            RelayData::Binary(bytes) => {
                let Some(frame) = relay::binary_single(uid, &bytes) else { return false; };
                (ClientOut::Binary(frame), true)
            }
        };
        for (peer_uid, peer) in &lobby.players {
            if peer_uid != uid && (!binary || peer.caps.binary) {
                let _ = peer.tx.send(out.clone());
            }
        }
        true
    }

    pub fn flush_relays(&mut self) {
        for lobby_id in std::mem::take(&mut self.dirty_relays) {
            let Some(lobby) = self.lobbies.get_mut(&lobby_id) else { continue; };
            let mut json = Vec::new();
            let mut binary = Vec::new();
            for (uid, player) in &mut lobby.players {
                match player.pending.take() {
                    Some(RelayData::Json(data)) => json.push(JsonItem::new(&lobby_id, uid, &data)),
                    Some(RelayData::Binary(data)) => {
                        if let Some(item) = BinaryItem::new(uid, &data) { binary.push(item); }
                    }
                    None => {}
                }
            }
            if json.is_empty() && binary.is_empty() { continue; }
            for (uid, peer) in &lobby.players {
                let json_items = json.iter().filter(|item| item.uid != *uid);
                if peer.caps.batch {
                    for frame in relay::json_batches(&lobby_id, json_items) {
                        let _ = peer.tx.send(ClientOut::Text(frame));
                    }
                } else {
                    for item in json_items {
                        let _ = peer.tx.send(ClientOut::Text(item.single.clone()));
                    }
                }
                if peer.caps.binary {
                    let binary_items = binary.iter().filter(|item| item.uid != *uid);
                    if peer.caps.batch {
                        for frame in relay::binary_batches(binary_items) {
                            let _ = peer.tx.send(ClientOut::Binary(frame));
                        }
                    } else {
                        for item in binary_items {
                            let _ = peer.tx.send(ClientOut::Binary(item.single.clone()));
                        }
                    }
                }
            }
        }
    }

    pub fn broadcast_to(&self, lobby_id: &str, exclude_uid: &str, msg: &str) {
        if let Some(lobby) = self.lobbies.get(lobby_id) {
            for (uid, player) in &lobby.players {
                if uid != exclude_uid {
                    let _ = player.tx.send(ClientOut::Text(msg.to_string()));
                }
            }
        }
    }
}

pub struct JoinOutcome {
    pub outcome: (String, Vec<PlayerView>, Vec<String>),
    pub moved: bool,
    pub class: LobbyClass,
    /// Capacité effective du lobby rejoint (peut différer du max global).
    pub max_players: u32,
    /// Code du lobby s'il s'agit d'un lobby privé.
    pub code: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum JoinError {
    AlreadyJoined,
    Full,
    /// Lobby introuvable (code ou ID inconnu, ou autre jeu).
    NotFound,
    /// Quota global de joueurs du node atteint.
    NodeFull,
    /// Quota de lobbies du node atteint.
    LobbyLimit,
}

impl std::fmt::Display for JoinError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyJoined => write!(f, "déjà dans un lobby"),
            Self::Full => write!(f, "lobby plein"),
            Self::NotFound => write!(f, "lobby introuvable"),
            Self::NodeFull => write!(f, "node complet"),
            Self::LobbyLimit => write!(f, "nombre maximum de lobbies atteint"),
        }
    }
}

/// Règles AC/règles annoncées aux joueurs selon la classe de lobby.
fn rules_for(class: LobbyClass) -> Vec<String> {
    match class {
        LobbyClass::Official => vec!["ac:strict".into()],
        LobbyClass::Modded => vec!["ac:modded_ok".into()],
        LobbyClass::Community => vec!["ac:relaxed".into()],
        LobbyClass::Crack => vec!["ac:none".into()],
        LobbyClass::Cheater => vec!["ac:internal_only".into()],
        LobbyClass::Maintenance => vec!["maintenance".into()],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc::unbounded_channel;

    fn tx() -> ClientSink {
        unbounded_channel().0
    }

    #[test]
    fn lobbies_never_cross_games() {
        let mut m = LobbyManager::new(64);
        assert!(m
            .join("mineracer", LobbyClass::Crack, "u1", "a", tx())
            .is_ok());
        assert!(m
            .join("mineracer", LobbyClass::Official, "u2", "b", tx())
            .is_ok());
        assert!(m
            .join("racesurvivors", LobbyClass::Crack, "u3", "c", tx())
            .is_ok());

        // 3 lobbies distincts, jamais partagés entre jeux.
        assert_eq!(m.total_players(), 3);
        assert_eq!(m.snapshot().len() as u32, 3);
        assert_eq!(m.find_info("u1").unwrap().0, "mineracer::crack");
        assert_eq!(m.find_info("u2").unwrap().0, "mineracer::official");
        assert_eq!(m.find_info("u3").unwrap().0, "racesurvivors::crack");

        // Chaque lobby ne contient que ses propres joueurs.
        let (_, players_a, _) = m.info("mineracer", LobbyClass::Crack);
        assert_eq!(players_a.len(), 1);
        let (_, players_b, _) = m.info("racesurvivors", LobbyClass::Crack);
        assert_eq!(players_b.len(), 1);
    }

    #[test]
    fn one_lobby_per_player_per_node() {
        let mut m = LobbyManager::new(64);
        assert!(m
            .join("mineracer", LobbyClass::Official, "u1", "a", tx())
            .is_ok());
        let err = m.join("mineracer", LobbyClass::Crack, "u1", "a", tx());
        assert!(matches!(err, Err(JoinError::AlreadyJoined)));
    }

    #[test]
    fn full_lobby_becomes_full_and_self_heals_on_leave() {
        let mut m = LobbyManager::new(2);
        assert!(m
            .join("mineracer", LobbyClass::Crack, "u1", "a", tx())
            .is_ok());
        assert!(m
            .join("mineracer", LobbyClass::Crack, "u2", "b", tx())
            .is_ok());
        let snap = m.snapshot();
        assert_eq!(snap[0].status, LobbyStatus::Full);

        // Un 3e joueur est refusé : capacité atteinte.
        assert!(matches!(
            m.join("mineracer", LobbyClass::Crack, "u3", "c", tx()),
            Err(JoinError::Full)
        ));

        // Retrait → retour à waiting (place libérée).
        assert!(m.leave("u1").is_some());
        let snap = m.snapshot();
        assert_eq!(snap[0].status, LobbyStatus::Waiting);

        // De nouveau complet après une nouvelle entrée.
        assert!(m
            .join("mineracer", LobbyClass::Crack, "u3", "c", tx())
            .is_ok());
        let snap = m.snapshot();
        assert_eq!(
            snap.iter()
                .find(|l| l.lobby_id == "mineracer::crack")
                .unwrap()
                .status,
            LobbyStatus::Full
        );
    }

    #[test]
    fn presence_marks_in_game_unless_full() {
        let mut m = LobbyManager::new(4);
        assert!(m
            .join("mineracer", LobbyClass::Community, "u1", "a", tx())
            .is_ok());
        assert!(m.apply_presence("u1", "mineracer::community", "in_game"));
        assert_eq!(m.snapshot()[0].status, LobbyStatus::InGame);

        // Un joueur NON membre du lobby ne peut pas en changer le statut.
        assert!(!m.apply_presence("intruder", "mineracer::community", "maintenance"));
        assert_eq!(m.snapshot()[0].status, LobbyStatus::InGame);
        // Un état inconnu est ignoré (statut inchangé).
        assert!(!m.apply_presence("u1", "mineracer::community", "banana"));
        assert_eq!(m.snapshot()[0].status, LobbyStatus::InGame);
    }

    #[test]
    fn empty_lobbies_are_pruned() {
        let mut m = LobbyManager::new(64);
        assert!(m
            .join("mineracer", LobbyClass::Crack, "u1", "a", tx())
            .is_ok());
        assert!(m.leave("u1").is_some());
        assert_eq!(m.snapshot().len() as u32, 0);
        assert_eq!(m.total_players(), 0);
    }

    #[test]
    fn private_lobby_gets_six_char_code_and_joins_by_code() {
        let mut m = LobbyManager::new(64);
        let created = m
            .create_private("mineracer", LobbyClass::Community, "u1", "hôte", tx(), Some(4))
            .expect("création lobby privé");
        let code = created.code.clone().expect("code du lobby privé");
        assert_eq!(code.len(), online_protocol::LOBBY_CODE_LEN);
        assert_eq!(created.max_players, 4);

        // Un second joueur rejoint avec le code.
        let joined = m
            .join_by_code(&code, "mineracer", "u2", "invité", tx())
            .expect("join par code");
        assert_eq!(joined.outcome.0, created.outcome.0);
        assert_eq!(joined.outcome.1.len(), 2);

        // Snapshot : le lobby est marqué privé — mais SANS son code (le code
        // ne quitte jamais le node), et l'ID ne l'embraque pas.
        let snap = m.snapshot();
        assert_eq!(snap.len(), 1);
        assert!(snap[0].private);
        assert_eq!(snap[0].max_players, 4);
        let lobby_id = &created.outcome.0;
        assert!(lobby_id.starts_with("private::"));
        assert!(!lobby_id.contains(&code));
        assert_ne!(*lobby_id, format!("private::{}", code));
    }

    #[test]
    fn private_lobby_is_not_joinable_by_id_only_by_code() {
        let mut m = LobbyManager::new(64);
        let created = m
            .create_private("mineracer", LobbyClass::Community, "u1", "hôte", tx(), Some(4))
            .expect("création");

        // Connaître l'ID (fuite potentielle : logs, rapports, lobby_info)
        // ne doit PAS permettre de rejoindre un lobby privé.
        let code = created.code.clone().expect("code du lobby privé");
        let leaked_id = created.outcome.0.clone();
        assert!(matches!(
            m.join_specific(&leaked_id, "mineracer", "u2", "intrus", tx()),
            Err(JoinError::NotFound)
        ));

        // Seul le code fonctionne.
        assert!(m
            .join_by_code(&code, "mineracer", "u2", "ami", tx())
            .is_ok());
    }

    #[test]
    fn private_lobby_rejects_bad_code_wrong_game_and_overflow() {
        let mut m = LobbyManager::new(64);
        let created = m
            .create_private("mineracer", LobbyClass::Community, "u1", "hôte", tx(), Some(1))
            .expect("création");
        let code = created.code.clone().expect("code du lobby privé");

        // Code inexistant.
        assert!(matches!(
            m.join_by_code("ZZZZZZ", "mineracer", "u2", "b", tx()),
            Err(JoinError::NotFound)
        ));
        // Mauvais jeu pour ce code.
        assert!(matches!(
            m.join_by_code(&code, "autre_jeu", "u2", "b", tx()),
            Err(JoinError::NotFound)
        ));
        // Lobby plein (max_players = 1).
        assert!(matches!(
            m.join_by_code(&code, "mineracer", "u2", "b", tx()),
            Err(JoinError::Full)
        ));
    }

    #[test]
    fn join_specific_uses_listed_lobby_id() {
        let mut m = LobbyManager::new(64);
        assert!(m
            .join("mineracer", LobbyClass::Official, "u1", "a", tx())
            .is_ok());
        // ID public issu du listing (lobby_key).
        assert!(m
            .join_specific("mineracer::official", "mineracer", "u2", "b", tx())
            .is_ok());
        // Lobby inexistant → NotFound.
        assert!(matches!(
            m.join_specific("n'existe-pas", "mineracer", "u3", "c", tx()),
            Err(JoinError::NotFound)
        ));
    }

    #[test]
    fn private_lobby_created_when_already_joined_fails() {
        let mut m = LobbyManager::new(64);
        assert!(m
            .join("mineracer", LobbyClass::Official, "u1", "a", tx())
            .is_ok());
        assert!(matches!(
            m.create_private("mineracer", LobbyClass::Community, "u1", "a", tx(), None),
            Err(JoinError::AlreadyJoined)
        ));
    }

    #[test]
    fn kick_targets_only_the_requested_lobby_and_prunes_when_empty() {
        let mut m = LobbyManager::new(64);
        assert!(m
            .join("mineracer", LobbyClass::Crack, "u1", "a", tx())
            .is_ok());
        assert!(m
            .join("mineracer", LobbyClass::Crack, "u2", "b", tx())
            .is_ok());
        assert!(m
            .join("racesurvivors", LobbyClass::Crack, "u3", "c", tx())
            .is_ok());

        // Mauvais lobby ou mauvais uid : le ciblage admin ne frappe pas à côté.
        assert!(m.kick("racesurvivors::crack", "u1").is_none());
        assert!(m.kick("mineracer::crack", "inconnu").is_none());
        assert_eq!(m.total_players(), 3);

        let kicked = m.kick("mineracer::crack", "u1").expect("joueur présent");
        assert_eq!(kicked.uid, "u1");
        assert_eq!(m.total_players(), 2);
        assert!(m.find_info("u1").is_none());
        assert_eq!(m.find_info("u2").unwrap().0, "mineracer::crack");
        // Le lobby d'un autre jeu n'a pas bougé.
        assert_eq!(m.find_info("u3").unwrap().0, "racesurvivors::crack");

        // Dernier joueur retiré : le lobby vide est élagué.
        assert!(m.kick("mineracer::crack", "u2").is_some());
        assert!(m
            .snapshot()
            .iter()
            .all(|l| l.lobby_id != "mineracer::crack"));
        assert_eq!(m.total_players(), 1);
    }

    #[test]
    fn delete_lobby_returns_players_and_removes_it() {
        let mut m = LobbyManager::new(64);
        assert!(m
            .join("mineracer", LobbyClass::Official, "u1", "a", tx())
            .is_ok());
        assert!(m
            .join("mineracer", LobbyClass::Official, "u2", "b", tx())
            .is_ok());

        let lobby = m
            .delete_lobby("mineracer::official")
            .expect("lobby présent");
        let mut uids: Vec<String> = lobby.players.into_values().map(|p| p.uid).collect();
        uids.sort();
        assert_eq!(uids, vec!["u1".to_string(), "u2".to_string()]);

        // Plus aucun joueur rattaché, plus aucun lobby à supprimer.
        assert!(m.find_info("u1").is_none());
        assert!(m.find_info("u2").is_none());
        assert_eq!(m.total_players(), 0);
        assert!(m.delete_lobby("mineracer::official").is_none());
    }

    #[test]
    fn public_lobby_created_with_capacity_is_listed_and_joinable_by_id() {
        let mut m = LobbyManager::new(64);
        let created = m
            .create_public("mineracer", LobbyClass::Community, "u1", "hôte", tx(), Some(6))
            .expect("création lobby public");
        assert!(created.code.is_none());
        assert_eq!(created.max_players, 6);

        let lobby_id = created.outcome.0.clone();
        assert!(lobby_id.starts_with("public::"));
        // L'ID est distinct du lobby `game::class` créé par un join aléatoire.
        assert_ne!(lobby_id, "mineracer::community");

        let snap = m.snapshot();
        assert_eq!(snap.len(), 1);
        assert!(!snap[0].private); // donc listé par MAIN
        assert_eq!(snap[0].max_players, 6);

        // Rejoint par `room_id` (listing) : un lobby public n'a pas de code.
        let joined = m
            .join_specific(&lobby_id, "mineracer", "u2", "invité", tx())
            .expect("join public par id");
        assert_eq!(joined.outcome.0, lobby_id);
        assert_eq!(joined.outcome.1.len(), 2);

        // Le lobby public par défaut du jeu reste intact et distinct.
        assert!(m
            .join("mineracer", LobbyClass::Community, "u3", "c", tx())
            .is_ok());
        assert_eq!(m.snapshot().len(), 2);
    }

    #[test]
    fn created_lobby_capacity_is_clamped_and_never_raised_by_admin_limits() {
        let mut m = LobbyManager::with_limits(8, 0, 0);
        let created = m
            .create_public("mineracer", LobbyClass::Official, "u1", "a", tx(), Some(64))
            .expect("création");
        // Valeur demandée bornée par la limite admin par lobby.
        assert_eq!(created.max_players, 8);

        m.set_limits(ControlLimits {
            max_players: 0,
            max_players_per_lobby: 4,
            max_lobbies: 0,
        });
        assert_eq!(m.snapshot()[0].max_players, 4);

        // Remonter la limite admin n'agrandit pas la capacité choisie.
        m.set_limits(ControlLimits {
            max_players: 0,
            max_players_per_lobby: 16,
            max_lobbies: 0,
        });
        assert_eq!(m.snapshot()[0].max_players, 4);
    }

    #[test]
    fn entitlements_are_relayed_with_players_and_never_sent_to_main() {
        let mut m = LobbyManager::new(64);
        let joined = m
            .join("mineracer", LobbyClass::Community, "u1", "a", tx())
            .expect("join");
        let lobby_id = joined.outcome.0.clone();

        let proof = serde_json::json!({ "player_uid": "u1", "game_id": "mineracer" });
        assert!(m.set_entitlements("u1", Some(proof.clone())));
        assert!(!m.set_entitlements("inconnu", Some(proof.clone())));

        // Les pairs voient la preuve dans la vue joueurs.
        let players = m.players_of(&lobby_id).expect("lobby présent");
        assert_eq!(players.len(), 1);
        assert_eq!(players[0].entitlements.as_ref(), Some(&proof));

        // Le rapport d'état vers MAIN ne la contient jamais (vue PlayerInfo).
        let snap = m.snapshot();
        assert_eq!(snap[0].player_list.len(), 1);
        assert_eq!(snap[0].player_list[0].player_uid, "u1");

        // Un second joueur qui rejoint reçoit la preuve du premier.
        m.join("mineracer", LobbyClass::Community, "u2", "b", tx())
            .expect("join u2");
        let players = m.players_of(&lobby_id).expect("lobby présent");
        let u1 = players
            .iter()
            .find(|p| p.player_uid == "u1")
            .expect("u1 présent");
        assert_eq!(u1.entitlements.as_ref(), Some(&proof));
    }
}

#[cfg(test)]
mod relay_tests {
    use super::*;
    use axum::body::Bytes;
    use serde_json::{json, Value};
    use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};

    fn join(m: &mut LobbyManager, game: &str, uid: &str, caps: Caps) -> (ClientSink, UnboundedReceiver<ClientOut>) {
        let (tx, rx) = unbounded_channel();
        m.join(game, LobbyClass::Crack, uid, uid, tx.clone()).unwrap();
        m.set_caps(uid, &tx, caps);
        (tx, rx)
    }

    fn text(rx: &mut UnboundedReceiver<ClientOut>) -> Value {
        let ClientOut::Text(msg) = rx.try_recv().expect("text message") else { panic!("expected text"); };
        serde_json::from_str(&msg).unwrap()
    }

    fn binary(rx: &mut UnboundedReceiver<ClientOut>) -> Bytes {
        let ClientOut::Binary(msg) = rx.try_recv().expect("binary message") else { panic!("expected binary"); };
        msg
    }

    #[test]
    fn mixed_clients_coalesce_latest_and_preserve_legacy_events() {
        let mut m = LobbyManager::new(64);
        let caps = Caps { binary: true, batch: true };
        let (a, mut a_rx) = join(&mut m, "g", "a", caps);
        let (b, mut b_rx) = join(&mut m, "g", "b", caps);
        let (_, mut old) = join(&mut m, "g", "old", Caps::default());
        let (_, mut other) = join(&mut m, "other", "other", caps);
        let lobby = lobby_key("g", LobbyClass::Crack);
        assert!(m.relay(&lobby, "a", &a, RelayData::Json("1".into()), true));
        assert!(m.relay(&lobby, "a", &a, RelayData::Json("2".into()), true));
        assert!(m.relay(&lobby, "b", &b, RelayData::Json("3".into()), true));
        assert!(old.try_recv().is_err());
        assert!(m.relay(&lobby, "a", &a, RelayData::Json("\"event\"".into()), false));
        assert_eq!(text(&mut b_rx)["payload"]["data"], json!("event"));
        assert_eq!(text(&mut old)["payload"]["data"], json!("event"));
        m.flush_relays();
        assert_eq!(text(&mut a_rx)["payload"]["items"], json!([{"from":"b","data":3}]));
        assert_eq!(text(&mut b_rx)["payload"]["items"], json!([{"from":"a","data":2}]));
        let mut legacy = vec![text(&mut old), text(&mut old)];
        legacy.sort_by_key(|v| v["payload"]["data"].as_i64().unwrap());
        assert_eq!(legacy[0]["payload"]["data"], json!(2));
        assert_eq!(legacy[1]["payload"]["data"], json!(3));
        assert!(other.try_recv().is_err());
        m.flush_relays();
        assert!(old.try_recv().is_err());
    }

    #[test]
    fn binary_frames_only_reach_binary_peers_and_fallback_is_single() {
        let mut m = LobbyManager::new(64);
        let batch = Caps { binary: true, batch: true };
        let (a, mut a_rx) = join(&mut m, "g", "a", batch);
        let (_, mut b) = join(&mut m, "g", "b", batch);
        let (_, mut c) = join(&mut m, "g", "c", Caps { binary: true, batch: false });
        let (_, mut old) = join(&mut m, "g", "old", Caps { binary: false, batch: true });
        let lobby = lobby_key("g", LobbyClass::Crack);
        assert!(m.relay(&lobby, "a", &a, RelayData::Binary(Bytes::from_static(&[0, 255])), false));
        assert_eq!(&binary(&mut b)[..], &[2, 1, 97, 0, 255]);
        assert_eq!(&binary(&mut c)[..], &[2, 1, 97, 0, 255]);
        assert!(m.relay(&lobby, "a", &a, RelayData::Binary(Bytes::from_static(&[1])), true));
        assert!(m.relay(&lobby, "a", &a, RelayData::Binary(Bytes::from_static(&[2])), true));
        m.flush_relays();
        assert_eq!(&binary(&mut b)[..], &[4, 0, 1, 1, 97, 0, 0, 0, 1, 2]);
        assert_eq!(&binary(&mut c)[..], &[2, 1, 97, 2]);
        assert!(old.try_recv().is_err());
        assert!(a_rx.try_recv().is_err());
    }

    #[test]
    fn queued_state_is_removed_on_kick_leave_or_delete_and_old_socket_cannot_send() {
        let mut m = LobbyManager::new(64);
        let caps = Caps { binary: true, batch: true };
        let (a, _) = join(&mut m, "g", "a", caps);
        let (_, mut b) = join(&mut m, "g", "b", caps);
        let lobby = lobby_key("g", LobbyClass::Crack);
        assert!(m.relay(&lobby, "a", &a, RelayData::Json("1".into()), true));
        assert!(m.kick(&lobby, "a").is_some());
        let (new_a, _) = join(&mut m, "g", "a", caps);
        assert!(!m.relay(&lobby, "a", &a, RelayData::Json("2".into()), true));
        m.flush_relays();
        assert!(b.try_recv().is_err());

        assert!(m.relay(&lobby, "a", &new_a, RelayData::Json("3".into()), true));
        assert!(m.leave("a").is_some());
        let (new_a, _) = join(&mut m, "g", "a", caps);
        m.flush_relays();
        assert!(b.try_recv().is_err());

        assert!(m.relay(&lobby, "a", &new_a, RelayData::Json("4".into()), true));
        assert!(m.delete_lobby(&lobby).is_some());
        let (_, mut new_b) = join(&mut m, "g", "b", caps);
        let (_, _) = join(&mut m, "g", "a", caps);
        m.flush_relays();
        assert!(new_b.try_recv().is_err());
    }
}
