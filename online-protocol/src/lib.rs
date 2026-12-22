//! ROCKNITE-ONLINE V2 — protocole partagé entre CLIENT, NODE et MAIN.
//!
//! Un seul format sur le wire : une enveloppe JSON
//! `{ v, op, id?, payload }` pour CLIENT ⇄ NODE, et des structures typées
//! pour NODE ⇄ MAIN (WS de contrôle + HTTP interne).
//!
//! Cette crate ne dépend d'aucun framework : elle est le contrat de
//! communication du système.

use serde::{Deserialize, Serialize};

/// Version du protocole. Toute rupture incompatible l'incrémente.
pub const PROTOCOL_VERSION: u32 = 1;

/// Type du jeu « générique » quand le node n'est pas lié à un jeu spécifique.
pub const GAME_GENERIC: &str = "generic";

/// Chemin WS exposé par un NODE pour les clients.
pub const WS_PATH_CLIENT: &str = "/ws";

/// Chemin WS exposé par MAIN pour le canal de contrôle des NODES.
pub const WS_PATH_CONTROL: &str = "/v1/online/control";

/// Classe de lobby. Énum extensible (les nodes peuvent en définir d'autres via
/// leurs règles, mais ces cinq-là sont normalisées).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LobbyClass {
    Official,
    Modded,
    Community,
    Crack,
    Cheater,
    Maintenance,
}

impl LobbyClass {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Official => "official",
            Self::Modded => "modded",
            Self::Community => "community",
            Self::Crack => "crack",
            Self::Cheater => "cheater",
            Self::Maintenance => "maintenance",
        }
    }
}

/// Niveau de confiance d'un node. Un node `community` est considéré non fiable :
/// il ne reçoit jamais le token de compte ni de privilège d'administration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrustLevel {
    Official,
    Community,
}

/// Espèce de client déclarée. `modded_client` ≠ flag triche :
/// `Modded` oriente vers des environnements moddés, jamais vers une sanction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClientKind {
    Vanilla,
    Modded,
    Custom,
    Crack,
}

/// Statut opérationnel d'un node dans le registre de MAIN.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeStatus {
    Online,
    Offline,
}

/// Statut d'un lobby, remonté par le node qui l'héberge. États volontairement
/// peu nombreux : `waiting`, `in_game`, `full`, `maintenance`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LobbyStatus {
    Waiting,
    InGame,
    Full,
    Maintenance,
}

impl LobbyStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Waiting => "waiting",
            Self::InGame => "in_game",
            Self::Full => "full",
            Self::Maintenance => "maintenance",
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Enveloppe commune CLIENT ⇄ NODE
// ─────────────────────────────────────────────────────────────────────────────

/// Enveloppe JSON de tout message CLIENT ⇄ NODE.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Envelope {
    pub v: u32,
    pub op: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
}

impl Envelope {
    pub fn new(op: &str) -> Self {
        Self {
            v: PROTOCOL_VERSION,
            op: op.to_string(),
            id: None,
            payload: None,
        }
    }

    pub fn with_id(op: &str, id: impl Into<String>) -> Self {
        Self {
            v: PROTOCOL_VERSION,
            op: op.to_string(),
            id: Some(id.into()),
            payload: None,
        }
    }

    pub fn with_payload<T: Serialize>(op: &str, payload: &T) -> Self {
        Self {
            v: PROTOCOL_VERSION,
            op: op.to_string(),
            id: None,
            payload: serde_json::to_value(payload).ok(),
        }
    }

    /// Décoder le payload en structure typée.
    pub fn payload_as<T: for<'de> Deserialize<'de>>(&self) -> Option<T> {
        self.payload
            .as_ref()
            .and_then(|v| serde_json::from_value(v.clone()).ok())
    }
}

impl std::fmt::Display for Envelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match serde_json::to_string(self) {
            Ok(s) => f.write_str(&s),
            Err(_) => write!(f, "{{}}"),
        }
    }
}

// Opcodes CLIENT → NODE.
pub const OP_HELLO: &str = "hello";
pub const OP_AUTH: &str = "auth";
pub const OP_JOIN: &str = "join";
pub const OP_CREATE_LOBBY: &str = "create_lobby";
pub const OP_LEAVE: &str = "leave";
pub const OP_RELAY: &str = "relay";
pub const OP_PING: &str = "ping";
pub const OP_PRESENCE: &str = "presence";

/// Opcodes NODE → MAIN (WS de contrôle).
pub const OP_STATE_REPORT: &str = "state_report";

/// Opcode MAIN → NODE : liste de jeux imposée par l'admin (node officielle).
pub const OP_CONTROL_GAMES_UPDATE: &str = "update_games";

/// Opcode MAIN → NODE : action d'administration (limites, kick, suppression de
/// lobby). Réservée aux nodes officielles pilotées depuis le panel.
pub const OP_CONTROL_ADMIN_ACTION: &str = "admin_action";

// Opcodes NODE → CLIENT.
pub const OP_HELLO_ACK: &str = "hello_ack";
pub const OP_AUTH_OK: &str = "auth_ok";
pub const OP_NOTICE: &str = "notice";
pub const OP_LOBBY_INFO: &str = "lobby_info";
pub const OP_LOBBY_CREATED: &str = "lobby_created";
pub const OP_PLAYER_JOINED: &str = "player_joined";
pub const OP_PLAYER_LEFT: &str = "player_left";
pub const OP_DATA_RELAY: &str = "data_relay";
pub const OP_PONG: &str = "pong";
pub const OP_ERROR: &str = "error";
pub const OP_KICKED: &str = "kicked";

/// Codes de notice (infos non bloquantes envoyées au client).
pub const NOTICE_NO_TOKEN: &str = "no_token";
pub const NOTICE_MOVED_LOBBY: &str = "moved_lobby";

// ─────────────────────────────────────────────────────────────────────────────
// Payloads CLIENT → NODE
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hello {
    pub version: u32,
    pub build: Option<String>,
    pub game_id: String,
    pub client_kind: ClientKind,
    pub modded_client: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Auth {
    /// Token ONLINE (jamais le token de compte).
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Join {
    pub game_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lobby_class: Option<LobbyClass>,
    /// ID d'un lobby déjà listé (join sur un lobby spécifique).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub room_id: Option<String>,
    /// Code à 6 caractères d'un lobby PRIVÉ (créé via `create_lobby`).
    /// Prioritaire sur `room_id` : si présent, le node rejoint le lobby
    /// correspondant, jamais le lobby public « aléatoire » de la classe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// Pseudo demandé (anonyme/crack uniquement) — pour un compte
    /// authentifié, le pseudo du compte fait autorité et ce champ est ignoré.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// Preuve d'entitlements signée par MAIN (facultative). Le node ne la
    /// vérifie PAS : il la relaie telle quelle aux pairs du lobby, qui la
    /// valident avec la clé publique de MAIN. Filtrée par
    /// [`sanitize_entitlements`] (objet JSON, taille bornée, uid/jeu cohérents).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entitlements: Option<serde_json::Value>,
}

/// Demande de création d'un lobby ; le créateur y est placé automatiquement.
/// Par défaut (comportement historique) le lobby est PRIVÉ : le node génère un
/// code à 6 caractères. Avec `public: true` il est PUBLIC : listé par MAIN et
/// rejoignable par son `lobby_id`, sans code.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateLobby {
    pub game_id: String,
    /// Capacité du lobby (défaut : max_players du node). Bornée par le node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_players: Option<u32>,
    /// Classe demandée — MAIN reste fait autorité pour un joueur authentifié.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lobby_class: Option<LobbyClass>,
    /// `true` : lobby PUBLIC (listé, rejoignable par `room_id`).
    /// `false` (défaut) : lobby privé, accessible uniquement par son code.
    #[serde(default)]
    pub public: bool,
    /// Pseudo demandé (anonyme/crack uniquement).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// Preuve d'entitlements du créateur (facultative), relayée aux joueurs
    /// qui rejoignent ensuite le lobby. Voir [`Join::entitlements`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entitlements: Option<serde_json::Value>,
}

/// Réponse NODE → CLIENT à `create_lobby`. `code` n'est présent que pour un
/// lobby PRIVÉ ; un lobby public se rejoint par son `lobby_id` (listing MAIN).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LobbyCreated {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub lobby_id: String,
    pub game_id: String,
    pub lobby_class: LobbyClass,
    pub max_players: u32,
    pub players: Vec<PlayerView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Relay {
    pub lobby_id: String,
    /// Payload opaque du jeu. Le node ne parse jamais `data`.
    pub data: serde_json::Value,
}

/// Annonce d'état de jeu par un joueur (`in_game`, `waiting`…). Le node met
/// à jour le statut du lobby correspondant (visible dans le listing via MAIN).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Presence {
    pub lobby_id: String,
    pub state: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Ping {
    pub ts: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Pong {
    pub ts: i64,
}

// ─────────────────────────────────────────────────────────────────────────────
// Payloads NODE → CLIENT
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HelloAck {
    pub node_id: String,
    pub node_name: String,
    pub server_ts: i64,
    pub version: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthOk {
    pub player_uid: String,
    pub username: String,
    pub lobby_class: LobbyClass,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Notice {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lobby_class: Option<LobbyClass>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LobbyInfo {
    pub lobby_id: String,
    pub lobby_class: LobbyClass,
    pub game_id: String,
    /// UID du joueur courant (celui qui reçoit le message).
    pub player_uid: String,
    pub players: Vec<PlayerView>,
    pub max_players: u32,
    pub rules: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlayerInfo {
    pub player_uid: String,
    pub username: String,
}

/// Taille maximale (octets JSON) de la preuve d'entitlements qu'un node
/// accepte de relayer. Au-delà, la preuve est ignorée : un node ne charge pas
/// de payload arbitraire dans ses snapshots de lobby.
pub const MAX_ENTITLEMENTS_BYTES: usize = 8192;

/// Joueur tel qu'annoncé aux AUTRES joueurs d'un lobby. Contrairement à
/// [`PlayerInfo`] (vue minimale des heartbeats vers MAIN), il peut porter la
/// preuve d'entitlements fournie par le joueur.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlayerView {
    pub player_uid: String,
    pub username: String,
    /// Preuve opaque pour le node : seuls les clients la vérifient (clé
    /// publique MAIN + `player_uid`/`game_id` couverts par la signature).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entitlements: Option<serde_json::Value>,
}

/// Filtre la preuve d'entitlements fournie par un client avant de la relayer.
///
/// Le node ne peut pas la valider (pas de clé, pas de crypto côté relais) : il
/// se contente de refuser ce qui ne peut pas être la preuve de CE joueur dans
/// CE lobby, et de borner la taille.
///
/// * objet JSON uniquement (pas de tableau/chaîne/nombre) ;
/// * `player_uid` == uid effectif de la connexion ;
/// * `game_id` == jeu du lobby ;
/// * taille sérialisée <= [`MAX_ENTITLEMENTS_BYTES`].
///
/// Renvoie `None` si la preuve est absente ou rejetée : le joueur apparaît
/// alors sans entitlements (les pairs n'affichent rien de non vérifié).
pub fn sanitize_entitlements(
    raw: Option<serde_json::Value>,
    player_uid: &str,
    game_id: &str,
) -> Option<serde_json::Value> {
    let value = raw?;
    let obj = value.as_object()?;
    if obj.get("player_uid").and_then(|v| v.as_str()) != Some(player_uid) {
        return None;
    }
    if obj.get("game_id").and_then(|v| v.as_str()) != Some(game_id) {
        return None;
    }
    let encoded = serde_json::to_vec(&value).ok()?;
    if encoded.len() > MAX_ENTITLEMENTS_BYTES {
        return None;
    }
    Some(value)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlayerJoined {
    pub lobby_id: String,
    pub player: PlayerView,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlayerLeft {
    pub lobby_id: String,
    pub player_uid: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataRelay {
    pub lobby_id: String,
    pub from: String,
    pub data: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorMsg {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Kicked {
    pub lobby_id: String,
    pub reason: String,
}

// ─────────────────────────────────────────────────────────────────────────────
// NODE ⇄ MAIN — WS de contrôle
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlRegister {
    pub node_key: String,
    pub node_id: String,
    pub name: String,
    pub url: String,
    pub region: String,
    pub games: Vec<String>,
    pub lobby_classes: Vec<LobbyClass>,
    pub trust: TrustLevel,
    pub max_players: u32,
    pub version: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlRegisterAck {
    pub node_id: String,
    pub server_ts: i64,
}

/// Liste des jeux acceptés par un node, imposée par MAIN (depuis le panel).
/// Les jeux sont des PRODUCT ID du catalogue. Le node doit remplacer sa liste
/// locale par celle reçue et la répercuter sur son filtrage.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlGamesUpdate {
    pub games: Vec<String>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Limites d'un node, imposées par l'admin (panel).
// ─────────────────────────────────────────────────────────────────────────────

/// Capacités effectives d'un node.
///
/// `0` signifie « illimité » pour chaque champ. Ces valeurs sont poussées par
/// MAIN quand l'admin les modifie et renvoyées dans chaque rapport d'état : le
/// panel affiche ainsi les limites réellement appliquées, jamais une copie
/// locale potentiellement divergente.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlLimits {
    /// Nombre total de joueurs simultanés sur le node (0 = illimité).
    #[serde(default)]
    pub max_players: u32,
    /// Nombre maximum de joueurs par lobby (0 = illimité).
    #[serde(default)]
    pub max_players_per_lobby: u32,
    /// Nombre maximum de lobbies hébergés (0 = illimité).
    #[serde(default)]
    pub max_lobbies: u32,
}

/// Action d'administration MAIN → NODE. Le tag `action` rend le message lisible
/// dans les logs et extensible sans casser les nodes plus anciens (qui
/// ignorent simplement une action inconnue).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum ControlAdminAction {
    /// Remplace les limites du node. Envoyer toutes les valeurs évite les
    /// mises à jour partielles ambiguës.
    SetLimits { limits: ControlLimits },
    /// Retire un joueur d'un lobby précis et ferme sa connexion.
    KickPlayer {
        lobby_id: String,
        player_uid: String,
        #[serde(default)]
        reason: Option<String>,
    },
    /// Supprime un lobby et ferme les connexions de tous ses joueurs.
    DeleteLobby {
        lobby_id: String,
        #[serde(default)]
        reason: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlHeartbeat {
    pub node_id: String,
    pub current_players: u32,
}

/// État agrégé d'un lobby hébergé par un node, dans un rapport NODE → MAIN.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlLobbyState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub lobby_id: String,
    pub game_id: String,
    pub class: LobbyClass,
    pub players: u32,
    pub max_players: u32,
    pub status: LobbyStatus,
    /// `true` pour un lobby privé créé par un joueur. Il n'est JAMAIS listé
    /// publiquement et le code associé ne quitte jamais le node : le rapport
    /// ne porte que ce marqueur (l'ID est un UUID sans rapport avec le code).
    #[serde(default)]
    pub private: bool,
    /// Journal des joueurs présents, pour l'administration (kick ciblé depuis
    /// le panel). Vide sur les rapports d'anciens nodes : le panel doit savoir
    /// gérer l'absence de cette information.
    #[serde(default)]
    pub player_list: Vec<PlayerInfo>,
}

/// Optional, process-level resource readings; rates exclude transport headers.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeResources {
    pub cpu_percent: Option<f64>,
    pub rss_bytes: Option<u64>,
    pub rx_bytes_per_sec: Option<u64>,
    pub tx_bytes_per_sec: Option<u64>,
}

/// Instantané des métriques d'un node, attaché au rapport d'état NODE → MAIN.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeMetricsSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<NodeResources>,
    pub connections: u32,
    pub connections_rejected: u64,
    pub relay_messages_total: u64,
    pub relay_bytes_total: u64,
    pub auth_cache_hits_total: u64,
    pub auth_cache_misses_total: u64,
    pub main_connection_status: u64,
}

/// Rapport d'état périodique NODE → MAIN. MAIN ne fait aucune interrogation
/// active : les nodes poussent leurs états locaux (robustesse anti-polling).
/// La perte/coupure de ce rapport n'impacte jamais le gameplay local du node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlStateReport {
    pub node_id: String,
    pub current_players: u32,
    pub lobbies: Vec<ControlLobbyState>,
    #[serde(default)]
    pub metrics: NodeMetricsSnapshot,
    /// Limites actuellement appliquées par le node. Absent d'un ancien
    /// rapport → zéro (illimité) ; le panel le signale comme « inconnu ».
    #[serde(default)]
    pub limits: ControlLimits,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlPing {
    pub ts: i64,
}

/// Signal rare envoyé par MAIN aux nodes : un joueur a été flaggé/banni
/// globalement → les nodes peuvent éjecter la session concernée.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlGlobalFlag {
    pub player_uid: String,
    pub flag: String,
}

// ─────────────────────────────────────────────────────────────────────────────
// NODE ⇄ MAIN — HTTP interne (request/response)
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidateRequest {
    pub token: String,
    pub node_id: String,
    pub game_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidateResponse {
    pub valid: bool,
    /// UID public (par session, stable tant que la session vit).
    pub player_uid: Option<String>,
    pub username: Option<String>,
    pub lobby_class: Option<LobbyClass>,
    pub game_id: Option<String>,
    pub expires_at: Option<i64>,
    /// Restriction globale active (ban/cheater) — décidée par MAIN uniquement.
    pub global_restriction: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefusalRequest {
    pub node_id: String,
    pub node_key: String,
    pub player_uid: Option<String>,
    pub reason: String,
    pub lobby_class: Option<LobbyClass>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvidenceRequest {
    pub node_id: String,
    pub node_key: String,
    pub player_uid: String,
    pub category: String,
    pub data: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmptyOk {
    pub ok: bool,
}

// ─────────────────────────────────────────────────────────────────────────────
// Registre de nodes exposé publiquement (fetch par les clients)
// ─────────────────────────────────────────────────────────────────────────────

/// Entrée de la liste publique `GET /nodes.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublicNodeEntry {
    pub id: String,
    pub name: String,
    pub url: String,
    pub region: String,
    pub games: Vec<String>,
    pub lobby_classes: Vec<LobbyClass>,
    pub trust: TrustLevel,
    pub max_players: u32,
    pub current_players: u32,
    pub version: u32,
    pub ttl: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublicNodeList {
    pub generated_at: i64,
    pub ttl: i64,
    pub nodes: Vec<PublicNodeEntry>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Aide
// ─────────────────────────────────────────────────────────────────────────────

/// Génère un identifiant unique (uuid v4).
pub fn new_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// Longueur d'un code de lobby privé.
pub const LOBBY_CODE_LEN: usize = 6;

/// Alphabet des codes de lobby : lettres majuscules + chiffres, sans caractère
/// ambigu (pas de `0`/`O` ni `1`/`I`) pour faciliter le partage oral.
const LOBBY_CODE_ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

/// Génère un code de lobby privé à 6 caractères (ex: `K7QX2M`).
pub fn generate_lobby_code() -> String {
    let uuid = uuid::Uuid::new_v4();
    uuid.as_bytes()
        .iter()
        .take(LOBBY_CODE_LEN)
        .map(|b| LOBBY_CODE_ALPHABET[*b as usize % LOBBY_CODE_ALPHABET.len()] as char)
        .collect()
}

/// Timestamp unix courant, secondes.
pub fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Normalise un pseudo choisi par un joueur anonyme (crack).
/// Retourne `None` si absent ou invalide ; le node retombe alors sur un
/// pseudo généré (`joueur-…`). 2..=20 caractères `[A-Za-z0-9 _.-]`.
pub fn normalize_nickname(raw: Option<&str>) -> Option<String> {
    let s = raw.map(str::trim).filter(|s| !s.is_empty())?;
    if (2..=20).contains(&s.len())
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, ' ' | '_' | '-' | '.'))
    {
        Some(s.to_string())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nickname_normalization() {
        assert_eq!(normalize_nickname(None), None);
        assert_eq!(normalize_nickname(Some("  ")), None);
        assert_eq!(normalize_nickname(Some("x")), None);
        assert_eq!(normalize_nickname(Some("a".repeat(21).as_str())), None);
        assert_eq!(normalize_nickname(Some("  pikachu  ")).as_deref(), Some("pikachu"));
        assert_eq!(normalize_nickname(Some("Kirby_X-2.")).as_deref(), Some("Kirby_X-2."));
        assert_eq!(normalize_nickname(Some("pécho")), None); // non-ascii
        assert_eq!(normalize_nickname(Some("a<b")), None); // < interdit
    }

    #[test]
    fn envelope_payload_roundtrip() {
        let hello = Hello {
            version: 1,
            build: Some("1.0.0".into()),
            game_id: "game_x".into(),
            client_kind: ClientKind::Modded,
            modded_client: true,
        };
        let env = Envelope::with_payload(OP_HELLO, &hello);
        let s = serde_json::to_string(&env).unwrap();
        let back: Envelope = serde_json::from_str(&s).unwrap();
        assert_eq!(back.op, OP_HELLO);
        let decoded: Hello = back.payload_as().expect("payload decode");
        assert_eq!(decoded.client_kind, ClientKind::Modded);
        assert!(decoded.modded_client);
    }

    #[test]
    fn lobby_class_str() {
        assert_eq!(LobbyClass::Crack.as_str(), "crack");
    }

    #[test]
    fn lobby_status_str() {
        assert_eq!(LobbyStatus::InGame.as_str(), "in_game");
        assert_eq!(LobbyStatus::Full.as_str(), "full");
    }

    #[test]
    fn lobby_codes_are_six_valid_chars() {
        for _ in 0..64 {
            let code = generate_lobby_code();
            assert_eq!(code.len(), LOBBY_CODE_LEN);
            assert!(code
                .chars()
                .all(|c| LOBBY_CODE_ALPHABET.contains(&(c as u8))));
        }
    }

    #[test]
    fn join_accepts_optional_private_code() {
        let json = r#"{"game_id":"g1","code":"K7QX2M"}"#;
        let join: Join = serde_json::from_str(json).unwrap();
        assert_eq!(join.code.as_deref(), Some("K7QX2M"));
        assert!(join.room_id.is_none());
    }

    #[test]
    fn lobby_state_defaults_keep_old_reports_compatible() {
        // Un rapport d'un node non mis à jour (sans `private`) doit rester lisible.
        let json = r#"{"lobby_id":"g::official","game_id":"g","class":"official","players":1,"max_players":8,"status":"waiting"}"#;
        let s: ControlLobbyState = serde_json::from_str(json).unwrap();
        assert!(!s.private);
    }

    #[test]
    fn private_lobby_ids_never_expose_the_code() {
        // L'ID d'un lobby privé est un UUID indépendant du code : la possession
        // de l'ID ne doit jamais permettre de retrouver le code.
        let code = generate_lobby_code();
        let id = format!("private::{}", new_id());
        assert!(!id.contains(&code));
        assert_ne!(id, format!("private::{code}"));
    }

    #[test]
    fn state_report_roundtrip() {
        let r = ControlStateReport {
            node_id: "n1".into(),
            current_players: 2,
            lobbies: vec![ControlLobbyState {
                mode: None, name: None,
                lobby_id: "mineracer::official".into(),
                game_id: "mineracer".into(),
                class: LobbyClass::Official,
                players: 2,
                max_players: 64,
                status: LobbyStatus::Waiting,
                private: false,
                player_list: vec![PlayerInfo {
                    player_uid: "u1".into(),
                    username: "alice".into(),
                }],
            }],
            metrics: NodeMetricsSnapshot {
                resources: None,
                connections: 3,
                connections_rejected: 1,
                relay_messages_total: 5,
                relay_bytes_total: 1200,
                auth_cache_hits_total: 2,
                auth_cache_misses_total: 1,
                main_connection_status: 1,
            },
            limits: ControlLimits {
                max_players: 64,
                max_players_per_lobby: 8,
                max_lobbies: 4,
            },
        };
        let s = serde_json::to_string(&r).unwrap();
        let back: ControlStateReport = serde_json::from_str(&s).unwrap();
        assert_eq!(back.lobbies[0].status, LobbyStatus::Waiting);
        assert_eq!(back.lobbies[0].player_list[0].username, "alice");
        assert_eq!(back.metrics.relay_messages_total, 5);
        assert_eq!(back.limits.max_lobbies, 4);
    }

    #[test]
    fn admin_action_roundtrip() {
        let action = ControlAdminAction::SetLimits {
            limits: ControlLimits {
                max_players: 100,
                max_players_per_lobby: 16,
                max_lobbies: 8,
            },
        };
        let env = Envelope::with_payload(OP_CONTROL_ADMIN_ACTION, &action);
        let text = env.to_string();
        let back: Envelope = serde_json::from_str(&text).unwrap();
        assert_eq!(back.op, OP_CONTROL_ADMIN_ACTION);
        let decoded: ControlAdminAction = back.payload_as().unwrap();
        match decoded {
            ControlAdminAction::SetLimits { limits } => {
                assert_eq!(limits.max_players, 100);
                assert_eq!(limits.max_players_per_lobby, 16);
            }
            _ => panic!("mauvais type d'action"),
        }

        // Le tag `action` est stable sur le wire (les nodes JS le lisent tel quel).
        let kick = ControlAdminAction::KickPlayer {
            lobby_id: "g::official".into(),
            player_uid: "u1".into(),
            reason: None,
        };
        let val = serde_json::to_value(&kick).unwrap();
        assert_eq!(val["action"], "kick_player");
        assert_eq!(val["lobby_id"], "g::official");
    }

    #[test]
    fn validate_response_roundtrip() {
        let r = ValidateResponse {
            valid: true,
            player_uid: Some("u".into()),
            username: Some("alice".into()),
            lobby_class: Some(LobbyClass::Official),
            game_id: Some("game_x".into()),
            expires_at: Some(12345),
            global_restriction: None,
        };
        let s = serde_json::to_string(&r).unwrap();
        let back: ValidateResponse = serde_json::from_str(&s).unwrap();
        assert_eq!(back.lobby_class, Some(LobbyClass::Official));
    }

    #[test]
    fn entitlements_are_sanitized_before_relay() {
        let proof = serde_json::json!({
            "version": 1,
            "key_id": "main-v1",
            "player_uid": "u1",
            "game_id": "game_x",
            "items": ["dlc-a"],
            "signature": "AA=="
        });
        // Preuve cohérente : relayée telle quelle (le node ne la vérifie pas).
        assert!(sanitize_entitlements(Some(proof.clone()), "u1", "game_x").is_some());
        // uid ou jeu différents : jamais relayée — le node ne sert pas de
        // relais pour la preuve d'un autre joueur.
        assert!(sanitize_entitlements(Some(proof.clone()), "u2", "game_x").is_none());
        assert!(sanitize_entitlements(Some(proof.clone()), "u1", "autre").is_none());
        // Non-objet (tableau, chaîne, nombre…).
        assert!(sanitize_entitlements(Some(serde_json::json!([1, 2])), "u1", "game_x").is_none());
        assert!(sanitize_entitlements(Some(serde_json::json!("x")), "u1", "game_x").is_none());
        // Trop grosse : refusée avant d'entrer dans un snapshot de lobby.
        let big = serde_json::json!({
            "player_uid": "u1",
            "game_id": "game_x",
            "items": ["x".repeat(MAX_ENTITLEMENTS_BYTES)],
        });
        assert!(sanitize_entitlements(Some(big), "u1", "game_x").is_none());
        assert!(sanitize_entitlements(None, "u1", "game_x").is_none());
    }

    #[test]
    fn join_and_create_lobby_accept_optional_entitlements() {
        // Rétrocompatible : un client qui ne l'envoie pas reste valide.
        let join: Join = serde_json::from_str(r#"{"game_id":"g1"}"#).unwrap();
        assert!(join.entitlements.is_none());

        let join: Join = serde_json::from_str(
            r#"{"game_id":"g1","entitlements":{"player_uid":"u1","game_id":"g1"}}"#,
        )
        .unwrap();
        assert_eq!(join.entitlements.unwrap()["player_uid"], "u1");

        let create: CreateLobby = serde_json::from_str(
            r#"{"game_id":"g1","public":true,"entitlements":{"player_uid":"u1"}}"#,
        )
        .unwrap();
        assert!(create.public);
        assert_eq!(create.entitlements.unwrap()["player_uid"], "u1");
    }
}

/// A label is plain text. Reject controls, line separators and bidi overrides.
pub fn valid_lobby_name(name: &str) -> bool {
    name.chars().count() <= 48 && !name.chars().any(|c| c.is_control() ||
        matches!(c, '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
}
