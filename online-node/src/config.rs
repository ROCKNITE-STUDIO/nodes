use online_protocol::{ControlRegister, LobbyClass, TrustLevel};

pub struct Config {
    pub node_id: String,
    pub name: String,
    pub key: String,
    /// URL publique du node (wss://... en prod) — figée dans la liste PUBLIC_.
    pub url: String,
    pub region: String,
    pub games: Vec<String>,
    pub trust: TrustLevel,
    pub max_players: u32,
    /// Nombre total de joueurs simultanés acceptés sur le node (0 = illimité).
    pub max_total_players: u32,
    /// Nombre maximum de lobbies hébergés (0 = illimité).
    pub max_lobbies: u32,
    /// Intervalle des pings WebSocket envoyés aux clients.
    pub client_ping_interval: u64,
    /// Délai sans aucun message avant de considérer une connexion morte.
    pub client_idle_timeout: u64,
    pub version: u32,
    pub listen: String,
    pub main_control_url: String,
    pub main_validate_url: String,
    pub heartbeat_interval: u64,
    pub validate_cache_ttl: u64,
    pub min_crack_players: usize,
    pub max_relay_bytes: usize,
    pub batch_hz: u32,
    pub http_status: bool,
}

/// Charge la configuration : $SERVICE_CONFIG_ENV > service.config.env > .env.
/// Le node est un binaire autonome (sans la crate `shared`).
pub(crate) fn load_env_file() {
    let explicit = std::env::var("SERVICE_CONFIG_ENV")
        .ok()
        .filter(|p| !p.trim().is_empty());
    // Même fusion que shared::config_env : les fichiers sont chargés dans
    // l'ordre de priorité et dotenvy ne réécrit jamais une variable déjà
    // définie. Un service.config.env partiel ne supprime donc pas le reste.
    let mut candidates: Vec<String> = Vec::new();
    if let Some(path) = explicit {
        candidates.push(path);
    }
    for path in ["service.config.env", ".env"] {
        if !candidates.iter().any(|p| p == path) {
            candidates.push(path.to_string());
        }
    }

    for path in candidates {
        if std::path::Path::new(&path).is_file() {
            if let Err(e) = dotenvy::from_filename(&path) {
                eprintln!("warning: failed to load config file '{path}': {e}");
            }
        }
    }
}

impl Config {
    pub fn load() -> Self {
        load_env_file();

        let games = serde_json::from_str::<Vec<String>>(&var_or("NODE_GAMES", "[\"generic\"]"))
            .unwrap_or_else(|_| vec![online_protocol::GAME_GENERIC.to_string()]);

        let trust = if var_or("NODE_TRUST", "community") == "official" {
            TrustLevel::Official
        } else {
            TrustLevel::Community
        };

        Self {
            node_id: var_or("NODE_ID", "local-node"),
            name: var_or("NODE_NAME", "Node local"),
            key: std::env::var("NODE_KEY").ok().filter(|s| !s.is_empty() && s != "dev-key-placeholder" && s != "CHANGE_ME_A_STRONG_RANDOM_SECRET").unwrap_or_else(|| format!("{}{}", online_protocol::new_id(), online_protocol::new_id())),
            url: var_or("NODE_URL", "ws://127.0.0.1:5001"),
            region: var_or("NODE_REGION", "dev"),
            games,
            trust,
            max_players: var_or("NODE_MAX_PLAYERS", "64").parse().unwrap_or(64),
            max_total_players: var_or("NODE_MAX_TOTAL_PLAYERS", "0").parse().unwrap_or(0),
            max_lobbies: var_or("NODE_MAX_LOBBIES", "0").parse().unwrap_or(0),
            client_ping_interval: var_or("CLIENT_PING_INTERVAL_SECS", "25")
                .parse()
                .unwrap_or(25),
            client_idle_timeout: var_or("CLIENT_IDLE_TIMEOUT_SECS", "90")
                .parse()
                .unwrap_or(90),
            version: var_or("NODE_VERSION", "1").parse().unwrap_or(1),
            listen: var_or("NODE_LISTEN", "0.0.0.0:5001"),
            main_control_url: var_or("MAIN_CONTROL_URL", "ws://127.0.0.1:4001/v1/online/control"),
            main_validate_url: var_or(
                "MAIN_VALIDATE_URL",
                "http://127.0.0.1:4001/v1/online/internal/validate-session",
            ),
            heartbeat_interval: var_or("HEARTBEAT_INTERVAL_SECS", "10")
                .parse()
                .unwrap_or(10),
            validate_cache_ttl: var_or("VALIDATE_CACHE_TTL_SECS", "300")
                .parse()
                .unwrap_or(300),
            min_crack_players: var_or("MIN_CRACK_PLAYERS", "3").parse().unwrap_or(3),
            max_relay_bytes: var_or("MAX_RELAY_BYTES", "65536").parse().unwrap_or(65536),
            batch_hz: var_or("BATCH_HZ", "30").parse::<i32>().ok().filter(|n| *n != 0).unwrap_or(30).clamp(5, 60) as u32,
            http_status: !matches!(var_or("NODE_HTTP_STATUS", "1").to_ascii_lowercase().as_str(), "0" | "false" | "off" | "no"),
        }
    }

    pub fn validate_main_urls(&self) -> Result<(), &'static str> {
        if main_endpoint_ok(&self.main_control_url, "wss", "ws")
            && main_endpoint_ok(&self.main_validate_url, "https", "http") { Ok(()) }
        else { Err("MAIN URLs must use TLS except local loopback development") }
    }

    /// Registre tel qu'envoyé à MAIN au moment du handshake de contrôle.
    pub fn control_register(&self) -> ControlRegister {
        ControlRegister {
            node_key: self.key.clone(),
            node_id: self.node_id.clone(),
            name: self.name.clone(),
            url: self.url.clone(),
            region: self.region.clone(),
            games: self.games.clone(),
            lobby_classes: vec![
                LobbyClass::Official,
                LobbyClass::Modded,
                LobbyClass::Community,
                LobbyClass::Crack,
                LobbyClass::Cheater,
            ],
            trust: self.trust,
            max_players: self.max_players,
            version: self.version,
        }
    }
}

fn var_or(key: &str, fallback: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| fallback.to_string())
}

fn main_endpoint_ok(raw: &str, secure: &str, local: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(raw) else { return false; };
    if url.host_str().is_none() || !url.username().is_empty() || url.password().is_some() { return false; }
    url.scheme() == secure || (url.scheme() == local && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]" | "::1")))
}
#[cfg(test)]
mod endpoint_tests {
    use super::*;
    #[test] fn tls_required_remotely() {
        assert!(main_endpoint_ok("wss://example.org/control", "wss", "ws"));
        assert!(main_endpoint_ok("ws://127.0.0.1:4001/control", "wss", "ws"));
        assert!(!main_endpoint_ok("ws://example.org/control", "wss", "ws"));
        assert!(!main_endpoint_ok("wss://name:password@example.org", "wss", "ws"));
    }
}
