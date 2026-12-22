use std::collections::HashMap;
use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use online_protocol::{
    ControlAdminAction, ControlGamesUpdate, ControlRegister, ControlStateReport, Envelope, Kicked,
    PlayerLeft, ValidateRequest, ValidateResponse, OP_CONTROL_ADMIN_ACTION,
    OP_CONTROL_GAMES_UPDATE, OP_KICKED, OP_PLAYER_LEFT,
};
use rand::Rng;
use serde::Deserialize;
use tokio::sync::RwLock;
use tokio::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::Message;

use crate::config::Config;
use crate::lobby::{ClientOut, LobbyManager};
use crate::metrics::NodeMetrics;

/// Liste des jeux acceptés par le node — mutable à chaud. MAIN peut l'imposer
/// via `update_games` (node officielle pilotée depuis le panel) ; le filtrage
/// des lobbies et le registre local s'appuient dessus, jamais sur `Config`.
#[derive(Clone, Default)]
pub struct GamesHandle(Arc<RwLock<Vec<String>>>);

impl GamesHandle {
    pub fn new(games: Vec<String>) -> Self {
        Self(Arc::new(RwLock::new(games)))
    }
    pub async fn current(&self) -> Vec<String> {
        self.0.read().await.clone()
    }
    pub async fn set(&self, games: Vec<String>) {
        *self.0.write().await = games;
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Canal de contrôle vers MAIN (heartbeat/état + reconnexion backoff)
// ─────────────────────────────────────────────────────────────────────────────

/// Boucle cœur du canal de contrôle. Reconnecte en backoff exponentiel + jitter.
/// Remonte périodiquement l'état du node (lobbies + métriques) en
/// `state_report` : MAIN n'exploite jamais de données fraîches à la demande.
pub async fn control_loop(
    reg: ControlRegister,
    config: Arc<Config>,
    current: PlayersGauge,
    games: GamesHandle,
    lobbies: Arc<tokio::sync::Mutex<LobbyManager>>,
    metrics: Arc<NodeMetrics>,
) {
    let mut backoff = Duration::from_secs(1);
    let cap = Duration::from_secs(30);

    loop {
        metrics
            .main_connection_status
            .store(0, std::sync::atomic::Ordering::Relaxed);
        match run_control_session(
            &reg,
            config.clone(),
            current.clone(),
            games.clone(),
            lobbies.clone(),
            metrics.clone(),
        )
        .await
        {
            Ok(()) => {
                tracing::debug!("canal de contrôle fermé par MAIN (reconnexion)");
            }
            Err(e) => {
                tracing::warn!("canal de contrôle perdu : {e}");
            }
        }

        // Backoff exponentiel + jitter : jamais de flood vers MAIN.
        let jitter = rand::thread_rng().gen_range(0..=1000_u64);
        tokio::time::sleep(backoff + Duration::from_millis(jitter)).await;
        backoff = (backoff * 2).min(cap);
    }
}

async fn run_control_session(
    reg: &ControlRegister,
    config: Arc<Config>,
    current: PlayersGauge,
    games: GamesHandle,
    lobbies: Arc<tokio::sync::Mutex<LobbyManager>>,
    metrics: Arc<NodeMetrics>,
) -> Result<(), String> {
    let (ws, _resp) = tokio_tungstenite::connect_async(&config.main_control_url)
        .await
        .map_err(|e| e.to_string())?;
    let (mut write, mut read) = ws.split();

    // Register
    let register = Envelope::with_payload("register", reg);
    write
        .send(Message::Text(register.to_string()))
        .await
        .map_err(|e| e.to_string())?;

    // Ack attendu (register_ack) avant les rapports d'état.
    let ack = tokio::time::timeout(Duration::from_secs(12), read.next()).await
        .map_err(|_| "Registration timeout".to_string())?
        .ok_or_else(|| "aucun ack".to_string())?.map_err(|e| e.to_string())?;
    let Message::Text(t) = ack else { return Err("Invalid registration acknowledgement".into()); };
    let env: Envelope = serde_json::from_str(&t).map_err(|e| e.to_string())?;
    if env.op != "register_ack" || !env.payload_as::<online_protocol::ControlRegisterAck>()
        .is_some_and(|a| a.node_id == reg.node_id) {
        return Err("Registration rejected by MAIN".into());
    }

    tracing::info!("connecté à MAIN ({})", config.main_control_url);
    metrics
        .main_connection_status
        .store(1, std::sync::atomic::Ordering::Relaxed);

    let mut last_hb = Instant::now();
    loop {
        tokio::select! {
            msg = read.next() => {
                match msg {
                    Some(Ok(Message::Text(t))) => {
                        // Ordres entrants de MAIN (jamais de polling) :
                        // update_games impose la liste locale des jeux,
                        // admin_action applique les réglages du panel.
                        match serde_json::from_str::<Envelope>(&t) {
                            Ok(env) if env.op == OP_CONTROL_GAMES_UPDATE => {
                                if let Some(g) = env.payload_as::<ControlGamesUpdate>() {
                                    games.set(g.games).await;
                                    tracing::info!(
                                        "MAIN impose les jeux: {:?}",
                                        games.current().await
                                    );
                                }
                            }
                            Ok(env) if env.op == OP_CONTROL_ADMIN_ACTION => {
                                if let Some(action) = env.payload_as::<ControlAdminAction>() {
                                    apply_admin_action(
                                        &lobbies,
                                        &current,
                                        action,
                                    )
                                    .await;
                                    // Rapport immédiat : le panel voit le résultat
                                    // sans attendre le prochain heartbeat.
                                    if !push_report(
                                        &mut write,
                                        reg,
                                        &current,
                                        &lobbies,
                                        &metrics,
                                    )
                                    .await
                                    {
                                        break;
                                    }
                                    last_hb = Instant::now();
                                }
                            }
                            _ => tracing::debug!("de MAIN: {t}"),
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(e)) => return Err(e.to_string()),
                    _ => {}
                }
            }
            _ = tokio::time::sleep_until(last_hb + Duration::from_secs(config.heartbeat_interval)) => {
                // Rapport d'état complet (lobbies + métriques) poussé à MAIN.
                // MAIN est la seule consommatrice ; ce push est non bloquant et
                // sans incidence sur le gameplay.
                if !push_report(&mut write, reg, &current, &lobbies, &metrics).await {
                    break;
                }
                last_hb = Instant::now();
                tracing::debug!("state_report vers MAIN");
            }
        }
    }
    Ok(())
}

/// Construit et envoie un rapport d'état complet.
async fn push_report(
    write: &mut futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        Message,
    >,
    reg: &ControlRegister,
    current: &PlayersGauge,
    lobbies: &Arc<tokio::sync::Mutex<LobbyManager>>,
    metrics: &Arc<NodeMetrics>,
) -> bool {
    let (lobby_snapshot, limits) = {
        let guard = lobbies.lock().await;
        (guard.snapshot(), guard.limits())
    };
    let report = ControlStateReport {
        node_id: reg.node_id.clone(),
        current_players: current.get().await,
        lobbies: lobby_snapshot,
        metrics: metrics.snapshot(),
        limits,
    };
    let env = Envelope::with_payload("state_report", &report);
    write.send(Message::Text(env.to_string())).await.is_ok()
}

/// Applique un ordre d'administration reçu de MAIN (panel).
async fn apply_admin_action(
    lobbies: &Arc<tokio::sync::Mutex<LobbyManager>>,
    current: &PlayersGauge,
    action: ControlAdminAction,
) {
    match action {
        ControlAdminAction::SetLimits { limits } => {
            let mut guard = lobbies.lock().await;
            guard.set_limits(limits.clone());
            tracing::info!(
                "limites imposées par MAIN: {} joueurs max, {} par lobby, {} lobbies max",
                limits.max_players,
                limits.max_players_per_lobby,
                limits.max_lobbies
            );
        }
        ControlAdminAction::KickPlayer {
            lobby_id,
            player_uid,
            reason,
        } => {
            let removed = lobbies.lock().await.kick(&lobby_id, &player_uid);
            if let Some(player) = removed {
                tracing::info!("joueur {player_uid} expulsé du lobby {lobby_id} par l'admin");
                send_kicked(&player, &lobby_id, reason.as_deref());
                // Les autres membres voient le départ (le joueur lui-même est
                // déjà sorti ; on exclut son uid de toute façon).
                let left = Envelope::with_payload(
                    OP_PLAYER_LEFT,
                    &PlayerLeft {
                        lobby_id: lobby_id.clone(),
                        player_uid: player_uid.clone(),
                    },
                );
                lobbies
                    .lock()
                    .await
                    .broadcast_to(&lobby_id, &player_uid, &left.to_string());
            } else {
                tracing::warn!(
                    "kick admin ignoré : {player_uid} absent du lobby {lobby_id}"
                );
            }
        }
        ControlAdminAction::DeleteLobby { lobby_id, reason } => {
            let deleted = lobbies.lock().await.delete_lobby(&lobby_id);
            if let Some(lobby) = deleted {
                tracing::info!(
                    "lobby {lobby_id} supprimé par l'admin ({} joueurs déconnectés)",
                    lobby.players.len()
                );
                for player in lobby.players.values() {
                    send_kicked(player, &lobby_id, reason.as_deref());
                }
            } else {
                tracing::warn!("suppression admin ignorée : lobby {lobby_id} inconnu");
            }
        }
    }
    // On relâche le verrou des lobbies AVANT d'attendre celui de la jauge :
    // ne jamais tenir le mutex global à travers un `.await` inutile.
    let total = lobbies.lock().await.total_players();
    current.set(total).await;
}

/// Notifie un joueur qu'il est expulsé puis ferme sa connexion WebSocket.
fn send_kicked(player: &crate::lobby::Player, lobby_id: &str, reason: Option<&str>) {
    let env = Envelope::with_payload(
        OP_KICKED,
        &Kicked {
            lobby_id: lobby_id.to_string(),
            reason: reason
                .filter(|r| !r.trim().is_empty())
                .unwrap_or("expulsé par un administrateur")
                .to_string(),
        },
    );
    let _ = player.tx.send(ClientOut::Text(env.to_string()));
    let _ = player.tx.send(ClientOut::Close);
}

// ─────────────────────────────────────────────────────────────────────────────
// Validation HTTP des sessions (avec cache court) — jamais de polling
// ─────────────────────────────────────────────────────────────────────────────

/// Enveloppe minimale de réponse, local au node (pas de dépendance à `shared`).
#[derive(Debug, Deserialize)]
struct MainEnvelope<T> {
    data: Option<T>,
}

#[derive(Clone)]
pub struct MainApi {
    config: Arc<Config>,
    client: reqwest::Client,
    cache: Arc<RwLock<HashMap<String, CachedValid>>>,
    metrics: Arc<NodeMetrics>,
}

struct CachedValid {
    resp: ValidateResponse,
    expires_at: Instant,
}

impl MainApi {
    pub fn new(config: Arc<Config>, metrics: Arc<NodeMetrics>) -> Self {
        Self {
            config,
            client: reqwest::Client::builder().timeout(Duration::from_secs(8))
                .redirect(reqwest::redirect::Policy::none()).build().expect("HTTP client"),
            cache: Arc::new(RwLock::new(HashMap::new())),
            metrics,
        }
    }

    pub async fn redeem_invite(&self, token: &str, game: &str, id: &str) -> Option<(String,String)> {
        if id.len() != 36 { return None; }
        let url = reqwest::Url::parse(&self.config.main_validate_url).ok()?.join("redeem-invite").ok()?;
        self.client.post(url).header("X-Node-Key", &self.config.key)
            .json(&serde_json::json!({"token":token,"game_id":game,"id":id,"node_id":self.config.node_id}))
            .send().await.ok()?.error_for_status().ok()?.json::<MainEnvelope<(String,String)>>().await.ok()?.data
    }

    /// Valide un token ONLINE. Ne transmet aucune information sensible de plus
    /// que le strict nécessaire.
    pub async fn validate(
        &self,
        token: &str,
        game_id: &str,
    ) -> Result<ValidateResponse, ValidationError> {
        let key = shared_hash(&format!("{token}::{game_id}"));

        // Cache : évite de marteler MAIN (pas de cascade en cas de pic).
        {
            let cache = self.cache.read().await;
            if let Some(c) = cache.get(&key) {
                if c.expires_at > Instant::now() {
                    tracing::debug!("validation (cache)");
                    self.metrics
                        .auth_cache_hits
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    return Ok(c.resp.clone());
                }
            }
        }
        self.metrics
            .auth_cache_misses
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let body = ValidateRequest {
            token: token.to_string(),
            node_id: self.config.node_id.clone(),
            game_id: game_id.to_string(),
        };

        let resp = self
            .client
            .post(&self.config.main_validate_url)
            .header("X-Node-Key", &self.config.key)
            .json(&body)
            .send()
            .await
            .map_err(|e| ValidationError::Transient(e.to_string()))?;

        let status = resp.status();
        if !status.is_success() {
            return Err(ValidationError::Transient(format!(
                "MAIN validate → HTTP {status}"
            )));
        }

        let envelope: MainEnvelope<ValidateResponse> = resp
            .json()
            .await
            .map_err(|e| ValidationError::Transient(e.to_string()))?;
        let Some(validation) = envelope.data else {
            return Err(ValidationError::Transient(
                "MAIN validate : réponse vide".into(),
            ));
        };

        let mut validation = validation;
        let ttl = validation.expires_at
            .map(|e| e.saturating_sub(online_protocol::unix_now()).max(0) as u64).unwrap_or(0);
        if validation.valid && ttl == 0 { validation.valid = false; }
        let ttl = self.config.validate_cache_ttl.min(ttl).min(60);
        if !token.starts_with("ron_d_") && validation.valid && validation.global_restriction.is_none() && ttl > 0 {
            let mut cache = self.cache.write().await;
            if cache.len() >= 8192 { cache.retain(|_, v| v.expires_at > Instant::now()); }
            if cache.len() >= 8192 { cache.clear(); }
            cache.insert(key, CachedValid { resp: validation.clone(), expires_at: Instant::now() + Duration::from_secs(ttl) });
        }

        Ok(validation)
    }
}

fn shared_hash(token: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(token.as_bytes()))
}

#[derive(Debug)]
pub enum ValidationError {
    /// MAIN injoignable (ou erreur) → ne peut pas conclure.
    Transient(String),
}

// ─────────────────────────────────────────────────────────────────────────────
// Jauge de joueurs (partagée contrôle/files purs)
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Default, Clone)]
pub struct PlayersGauge(Arc<RwLock<u32>>);

impl PlayersGauge {
    pub fn new() -> Self {
        Self(Arc::new(RwLock::new(0)))
    }
    pub async fn set(&self, v: u32) {
        *self.0.write().await = v;
    }
    pub async fn get(&self) -> u32 {
        *self.0.read().await
    }
}
