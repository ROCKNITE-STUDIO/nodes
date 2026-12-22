use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::Response;
use online_protocol::{
    Auth, AuthOk, CreateLobby, Envelope, ErrorMsg, HelloAck, Join, LobbyClass,
    LobbyCreated, LobbyInfo, Notice, Ping, PlayerJoined, PlayerLeft, PlayerView, Presence, Relay,
    OP_AUTH_OK, OP_CREATE_LOBBY, OP_ERROR, OP_HELLO_ACK, OP_LOBBY_CREATED,
    OP_LOBBY_INFO, OP_NOTICE, OP_PLAYER_JOINED, OP_PLAYER_LEFT,
};
use tokio::sync::mpsc::{unbounded_channel, UnboundedSender};

use crate::config::Config;
use crate::lobby::{ClientOut, JoinError, LobbyManager};
use crate::main_client::{GamesHandle, MainApi, PlayersGauge, ValidationError};
use crate::metrics::NodeMetrics;
use crate::relay::{self, Caps, RelayData};

#[derive(Clone)]
pub struct NodeState {
    pub config: Arc<Config>,
    pub games: GamesHandle,
    pub main_api: Arc<MainApi>,
    pub gauge: PlayersGauge,
    pub lobbies: Arc<tokio::sync::Mutex<LobbyManager>>,
    pub metrics: Arc<NodeMetrics>,
    pub relay_ready: Arc<tokio::sync::Notify>,
}

impl NodeState {
    pub fn new(config: Arc<Config>, games: GamesHandle) -> Self {
        let metrics = NodeMetrics::new();
        let main_api = Arc::new(MainApi::new(config.clone(), metrics.clone()));
        let lobbies = LobbyManager::with_limits(
            config.max_players as usize,
            config.max_total_players as usize,
            config.max_lobbies as usize,
        );
        Self {
            config,
            games,
            main_api,
            gauge: PlayersGauge::new(),
            lobbies: Arc::new(tokio::sync::Mutex::new(lobbies)),
            metrics,
            relay_ready: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

pub async fn ws_client(State(state): State<NodeState>, ws: WebSocketUpgrade) -> Response {
    ws.max_message_size(1024 * 1024).max_frame_size(1024 * 1024).on_upgrade(move |socket| handle_client(socket, state))
}

struct ClientCtx {
    state: NodeState,
    sock: WebSocket,
    tx: UnboundedSender<ClientOut>,
    hello: Option<ClientHello>,
    controls: bool,
    chat_v1: bool,
    caps: Caps,
    /// Identité authentifiée (si token ONLINE valide).
    identity: Option<Identity>,
    /// Lobby actuel.
    current_lobby: Option<String>,
    /// UID public (déterminé à l'authentification ou généré pour crack).
    uid: String,
    username: String,
    notified_no_token: bool,
}

impl ClientCtx {
    async fn send_payload(&mut self, message: Message) -> Result<(), axum::Error> {
        let len = match &message {
            Message::Text(text) => text.len(),
            Message::Binary(bytes) => bytes.len(),
            _ => 0,
        };
        self.sock.send(message).await?;
        self.state.metrics.sent(len);
        Ok(())
    }
}

// Match Node.js: game_id is the only required hello payload field.
#[derive(serde::Deserialize)]
struct ClientHello { game_id: String }

struct Identity {
    delegated_session: Option<String>,
    pub uid: String,
    pub username: String,
    pub class: LobbyClass,
    /// `game_id` autoritatif : celui lié à la session (décidé par MAIN).
    pub game_id: String,
    pub expires_at: i64,
}

async fn handle_client(socket: WebSocket, state: NodeState) {
    state
        .metrics
        .connections
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let (tx, mut rx) = unbounded_channel::<ClientOut>();

    // Détection des connexions mortes (« half-open ») : un client qui perd le
    // réseau ne ferme pas toujours son WebSocket, donc sans heartbeat le node le
    // garderait indéfiniment dans son lobby. On envoie un ping WS et on coupe
    // toute connexion restée muette au-delà du délai.
    let ping_interval = std::time::Duration::from_secs(
        state.config.client_ping_interval.max(1),
    );
    let idle_timeout =
        std::time::Duration::from_secs(state.config.client_idle_timeout.max(ping_interval.as_secs() * 2));
    let mut last_activity = tokio::time::Instant::now();
    let mut ping_timer = tokio::time::interval(ping_interval);
    ping_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut ctx = ClientCtx {
        state,
        sock: socket,
        tx,
        hello: None,
        controls: false,
        chat_v1: false,
        caps: Caps::default(),
        identity: None,
        current_lobby: None,
        uid: String::new(),
        username: String::new(),
        notified_no_token: false,
    };

    loop {
        tokio::select! {
            incoming = ctx.sock.recv() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        ctx.state.metrics.received(text.len());
                        last_activity = tokio::time::Instant::now();
                        if let Err(()) = on_message(&mut ctx, &text).await {
                            break;
                        }
                    }
                    Some(Ok(Message::Binary(data))) => {
                        ctx.state.metrics.received(data.len());
                        last_activity = tokio::time::Instant::now();
                        if on_binary(&mut ctx, data).await.is_err() { break; }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Ping(p))) => {
                        last_activity = tokio::time::Instant::now();
                        let _ = ctx.sock.send(Message::Pong(p)).await;
                    }
                    // Un pong prouve que le peer est vivant même s'il ne parle pas.
                    Some(Ok(_)) => {
                        last_activity = tokio::time::Instant::now();
                    }
                    Some(Err(_)) => break,
                }
            }
            _ = ping_timer.tick() => {
                if ctx.identity.as_ref().is_some_and(|id| id.expires_at <= online_protocol::unix_now()) { break; }
                if let Some(id) = &mut ctx.identity {
                    if let Some(token) = &id.delegated_session {
                        let Ok(check) = ctx.state.main_api.validate(token, &id.game_id).await else { break; };
                        if !check.valid || check.global_restriction.is_some() || check.player_uid.as_ref() != Some(&id.uid)
                            || check.game_id.as_ref() != Some(&id.game_id) {
                            break;
                        }
                        let Some(expiry) = check.expires_at else { break; };
                        id.expires_at = expiry;
                    }
                }
                if last_activity.elapsed() >= idle_timeout {
                    tracing::info!(
                        "connexion cliente inactive depuis {}s — fermeture (uid={:?})",
                        last_activity.elapsed().as_secs(),
                        ctx.uid
                    );
                    break;
                }
                if ctx.sock.send(Message::Ping(Vec::new().into())).await.is_err() {
                    break;
                }
            }
            Some(out) = rx.recv() => {
                match out {
                    ClientOut::Text(text) => {
                        if ctx.send_payload(Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                    ClientOut::Binary(data) => {
                        if ctx.send_payload(Message::Binary(data)).await.is_err() { break; }
                    }
                    ClientOut::Close => {
                        let _ = ctx.sock.send(Message::Close(None)).await;
                        break;
                    }
                }
            }
        }
    }

    // Nettoyage : sortie du lobby + annonce.
    let left = {
        let mut lobbies = ctx.state.lobbies.lock().await;
        if lobbies.owns_connection(&ctx.uid, &ctx.tx) { lobbies.leave(&ctx.uid) } else { None }
    };
    if let Some((lobby_id, _class, _game)) = left {
        if !ctx.uid.is_empty() {
            let env = Envelope::with_payload(
                OP_PLAYER_LEFT,
                &PlayerLeft {
                    lobby_id: lobby_id.clone(),
                    player_uid: ctx.uid.clone(),
                },
            );
            ctx.state
                .lobbies
                .lock()
                .await
                .broadcast_to(&lobby_id, &ctx.uid, &env.to_string());
        }
    }
    ctx.state
        .gauge
        .set(gauge_count(ctx.state.clone()).await)
        .await;
    let _ = ctx;
    ctx.state
        .metrics
        .connections
        .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
}

async fn gauge_count(state: NodeState) -> u32 {
    state.lobbies.lock().await.total_players()
}

fn uid_for(random: bool) -> String {
    if random {
        format!(
            "anon_{}",
            online_protocol::new_id()
                .replace('-', "")
                .chars()
                .take(16)
                .collect::<String>()
        )
    } else {
        String::new()
    }
}

async fn on_message(ctx: &mut ClientCtx, text: &str) -> Result<(), ()> {
    if ctx.identity.as_ref().is_some_and(|id| id.expires_at <= online_protocol::unix_now()) { return Err(()); }
    let env: Envelope = match serde_json::from_str(text) {
        Ok(e) => e,
        Err(_) => {
            let _ = ctx.send_payload(Message::Text(
                    Envelope::with_payload(
                        OP_ERROR,
                        &ErrorMsg {
                            code: "bad_json".into(),
                            message: "message JSON invalide".into(),
                        },
                    )
                    .to_string()
                    .into(),
                ))
                .await;
            return Ok(());
        }
    };

    match env.op.as_str() {
        "hello" => op_hello(ctx, &env).await,
        "auth" => op_auth(ctx, &env).await,
        "join" => op_join(ctx, &env).await,
        OP_CREATE_LOBBY => op_create_lobby(ctx, &env).await,
        "chat" => {
            let Some(payload) = env.payload.as_ref() else { return relay_error(ctx,"bad_chat","Message invalide").await; };
            let result = ctx.state.lobbies.lock().await.chat(&ctx.uid, &ctx.tx, payload);
            if let Err(code) = result { return relay_error(ctx,code,"Message de chat refusé").await; }
            Ok(())
        }
        "ban_voice" | "unban_voice" | "list_bans" | "unban_player" | "ban_chat" | "unban_chat" |
        "update_lobby" | "kick_player" | "ban_player" => {
            let Some(payload) = env.payload.as_ref() else {
                return relay_error(ctx, "bad_update", "Commande invalide").await;
            };
            let result = ctx.state.lobbies.lock().await.manage(&ctx.uid, &ctx.tx, &env.op, payload);
            if let Err(code) = result { return relay_error(ctx, code, "Commande de lobby refusée").await; }
            ctx.state.gauge.set(gauge_count(ctx.state.clone()).await).await;
            Ok(())
        }
        "leave" => op_leave(ctx, &env).await,
        "relay" => op_relay(ctx, &env).await,
        "presence" => op_presence(ctx, &env).await,
        "ping" => op_ping(ctx, &env).await,
        _ => {
            let _ = ctx.send_payload(Message::Text(
                    Envelope::with_payload(
                        OP_ERROR,
                        &ErrorMsg {
                            code: "unknown_op".into(),
                            message: format!("op inconnue: {}", env.op),
                        },
                    )
                    .to_string()
                    .into(),
                ))
                .await;
            Ok(())
        }
    }
}

async fn reply(ctx: &mut ClientCtx, env: Envelope) -> Result<(), ()> {
    ctx.send_payload(Message::Text(env.to_string().into()))
        .await
        .map_err(|_| ())
}

/// Version pouvant être utilisée en expression/`return` : `reply!(ctx, env)`.
macro_rules! reply {
    ($($t:tt)*) => {
        reply($($t)*).await
    };
}

async fn op_hello(ctx: &mut ClientCtx, env: &Envelope) -> Result<(), ()> {
    if ctx.hello.is_some() { return Err(()); }
    let Some(hello) = env.payload_as::<ClientHello>() else {
        return reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "bad_hello".into(),
                    message: "payload hello invalide".into(),
                },
            ),
        );
    };

    ctx.hello = Some(hello);
    ctx.caps = env.payload.as_ref().map(Caps::from_hello).unwrap_or_default();
    // UID temporaire en attendant une éventuelle authentification.
    if ctx.uid.is_empty() {
        let key = env.payload.as_ref().and_then(|p| p["guest_key"].as_str());
        ctx.uid = match key.filter(|k| k.len() == 64 && k.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))) {
            Some(key) => {
                use sha2::{Digest, Sha256};
                format!("anon_{}", &format!("{:x}", Sha256::digest(key.as_bytes()))[..32])
            }
            None => uid_for(true),
        };
        ctx.username = format!("joueur-{}", &ctx.uid[5..ctx.uid.len().min(21)]);
    }

    let mut ack = Envelope::with_payload(
        OP_HELLO_ACK,
        &HelloAck {
            node_id: ctx.state.config.node_id.clone(),
            node_name: ctx.state.config.name.clone(),
            server_ts: online_protocol::unix_now(),
            version: ctx.state.config.version,
        },
    );
    ctx.controls = env.payload.as_ref().is_some_and(|p| p["lobby_controls"] == true);
    if ctx.controls {
        ctx.chat_v1 = env.payload.as_ref().is_some_and(|p| p["chat_v1"] == true);
        if let Some(payload) = ack.payload.as_mut() {
            payload["lobby_controls"] = true.into();
            payload["moderation_v1"] = true.into();
            payload["chat_v1"] = ctx.chat_v1.into();
            payload["voice_v1"] = ctx.caps.voice.into();
        }
    }
    if ctx.caps.negotiated() {
        if let Some(serde_json::Value::Object(payload)) = ack.payload.as_mut() {
            payload.insert("caps".into(), serde_json::json!({
                "binary": ctx.caps.binary, "batch": ctx.caps.batch,
                "batch_hz": ctx.state.config.batch_hz,
            }));
        }
    }
    reply!(ctx, ack)
}

async fn op_auth(ctx: &mut ClientCtx, env: &Envelope) -> Result<(), ()> {
    if ctx.hello.is_none() {
        return reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "hello_first".into(),
                    message: "envoyez `hello` avant `auth`".into(),
                },
            ),
        );
    }
    if ctx.identity.is_some() || ctx.current_lobby.is_some() { return Err(()); }
    let Some(auth) = env.payload_as::<Auth>() else {
        return reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "bad_auth".into(),
                    message: "payload auth invalide".into(),
                },
            ),
        );
    };

    let game_id = ctx
        .hello
        .as_ref()
        .map(|h| h.game_id.clone())
        .unwrap_or_default();
    match ctx.state.main_api.validate(&auth.token, &game_id).await {
        Ok(validation) if validation.valid => {
            let Some(uid) = validation.player_uid else {
                return reply!(
                    ctx,
                    Envelope::with_payload(
                        OP_ERROR,
                        &ErrorMsg {
                            code: "bad_validation".into(),
                            message: "réponse de validation invalide".into(),
                        },
                    ),
                );
            };

            // Isolation game_id : le `hello.game_id` doit correspondre au jeu
            // lié à la session (autorité = validation de MAIN). Un token émis
            // pour un jeu ne sert JAMAIS sur un autre jeu.
            let session_game = validation.game_id.clone().unwrap_or_default();
            if session_game.is_empty() || session_game != game_id {
                ctx.state
                    .metrics
                    .connections_rejected
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return reply!(
                    ctx,
                    Envelope::with_payload(
                        OP_ERROR,
                        &ErrorMsg {
                            code: "game_mismatch".into(),
                            message: "la session est liée à un autre jeu".into(),
                        },
                    ),
                );
            }

            if validation.global_restriction.is_some() {
                let _ = reply!(ctx, Envelope::with_payload(OP_ERROR, &ErrorMsg {
                    code: "restricted".into(), message: "restriction globale active".into(),
                }));
                return Err(());
            }
            let Some(class) = validation.lobby_class else { return Err(()); };
            let Some(expires_at) = validation.expires_at.filter(|e| *e > online_protocol::unix_now()) else { return Err(()); };
            ctx.identity = Some(Identity {
                delegated_session: auth.token.starts_with("ron_d_").then_some(auth.token),
                uid: uid.clone(),
                username: validation
                    .username
                    .clone()
                    .unwrap_or_else(|| "joueur".into()),
                class,
                game_id: session_game,
                expires_at,
            });
            ctx.uid = uid.clone();
            ctx.username = ctx
                .identity
                .as_ref()
                .map(|i| i.username.clone())
                .unwrap_or_default();

            let id = ctx.identity.as_ref().unwrap();
            reply!(
                ctx,
                Envelope::with_payload(
                    OP_AUTH_OK,
                    &AuthOk {
                        player_uid: uid.clone(),
                        username: id.username.clone(),
                        lobby_class: id.class,
                    },
                ),
            )
        }
        Ok(_) => invalid_token(ctx).await,
        Err(ValidationError::Transient(msg)) => reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "main_unreachable".into(),
                    message: format!("impossible de valider la session : {msg}"),
                },
            ),
        ),
    }
}

async fn invalid_token(ctx: &mut ClientCtx) -> Result<(), ()> {
    // Token invalide/expiré → comportement « sans token » : lobby crack.
    ctx.identity = None;
    reply!(
        ctx,
        Envelope::with_payload(
            OP_NOTICE,
            &Notice {
                code: "no_token".into(),
                message: "Session invalide ou absente — vous serez placé en lobby crack.".into(),
                lobby_class: Some(LobbyClass::Crack),
            },
        ),
    )
}

/// Résout le jeu effectif d'une demande (`join` / `create_lobby`) :
/// session MAIN pour un authentifié, liste des jeux du node pour un anonyme.
/// Les erreurs sont déjà répondues au client (`Err(())`).
async fn resolve_game_id(ctx: &mut ClientCtx, requested: &str) -> Result<String, ()> {
    if let Some(id) = ctx.identity.as_ref() {
        if requested != id.game_id {
            ctx.state
                .metrics
                .connections_rejected
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            reply!(
                ctx,
                Envelope::with_payload(
                    OP_ERROR,
                    &ErrorMsg {
                        code: "game_mismatch".into(),
                        message: "jeu demandé différent de celui de la session".into(),
                    },
                ),
            )?;
            return Err(());
        }
        return Ok(id.game_id.clone());
    }

    // Liste des jeux acceptés = celle imposée par MAIN (update_games) ou
    // la liste initiale ; `generic` reste un wildcard.
    let supported = ctx
        .state
        .games
        .current()
        .await
        .iter()
        .any(|x| *x == requested || *x == online_protocol::GAME_GENERIC);
    if !supported {
        reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "unsupported_game".into(),
                    message: format!("jeu non supporté par ce node : {requested}"),
                },
            ),
        )?;
        return Err(());
    }
    Ok(requested.to_string())
}

/// Classe effective d'un lobby pour un joueur donné : MAIN fait autorité pour
/// un authentifié (seul crack/cheater reste au choix), un anonyme reste en
/// lobby crack/cheater.
fn class_allowed(ctx: &ClientCtx, class: LobbyClass) -> bool {
    matches!(class, LobbyClass::Crack | LobbyClass::Cheater)
        || ctx.identity.as_ref().is_some_and(|id| id.class == class)
}
fn effective_class(ctx: &ClientCtx, requested: Option<LobbyClass>) -> LobbyClass {
    match &ctx.identity {
        Some(id) => {
            let r = requested.unwrap_or(id.class);
            if matches!(r, LobbyClass::Crack | LobbyClass::Cheater) {
                r
            } else {
                id.class
            }
        }
        None => match requested {
            Some(LobbyClass::Cheater) => LobbyClass::Cheater,
            _ => LobbyClass::Crack,
        },
    }
}

/// create_lobby : crée un lobby et y place le créateur. PRIVÉ par défaut (code
/// à 6 caractères renvoyé via `lobby_created`) ; PUBLIC si `payload.public`,
/// c'est-à-dire listé par MAIN et rejoignable par `room_id`, sans code.
async fn op_create_lobby(ctx: &mut ClientCtx, env: &Envelope) -> Result<(), ()> {
    if ctx.hello.is_none() {
        return reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "hello_first".into(),
                    message: "envoyez `hello` avant `create_lobby`".into(),
                },
            ),
        );
    }
    let Some(req) = env.payload_as::<CreateLobby>() else {
        return reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "bad_create_lobby".into(),
                    message: "payload create_lobby invalide".into(),
                },
            ),
        );
    };

    let game_id = resolve_game_id(ctx, &req.game_id).await?;
    let class = effective_class(ctx, req.lobby_class);
    let options = if ctx.controls {
        let p = env.payload.as_ref().expect("parsed create_lobby");
        if p.get("mode").is_some_and(|v| !matches!(v.as_str(), Some("p2p" | "host"))) ||
            p.get("name").is_some_and(|v| !v.as_str().is_some_and(online_protocol::valid_lobby_name)) {
            return relay_error(ctx, "bad_create_lobby", "Options de lobby invalides").await;
        }
        Some((p["mode"] == "host", p["name"].as_str().unwrap_or("").trim().to_owned()))
    } else { None };

    let (uid, username) = effective_identity(ctx);
    let username = match (
        &ctx.identity,
        online_protocol::normalize_nickname(req.username.as_deref()),
    ) {
        (None, Some(nick)) => {
            ctx.username = nick.clone();
            nick
        }
        _ => username,
    };

    // Preuve d'entitlements du créateur : relayée telle quelle, jamais
    // vérifiée par le node. Rejetée si elle ne correspond pas à ce joueur/ce jeu.
    let entitlements =
        online_protocol::sanitize_entitlements(req.entitlements.clone(), &uid, &game_id);

    let created = {
        let mut lobbies = ctx.state.lobbies.lock().await;
        let result = if req.public {
            lobbies.create_public(&game_id, class, &uid, &username, ctx.tx.clone(), req.max_players)
        } else {
            lobbies.create_private(&game_id, class, &uid, &username, ctx.tx.clone(), req.max_players)
        };
        if let (Ok(created), Some((host, name))) = (&result, options) {
            let share_code = env.payload.as_ref().is_some_and(|p| p["share_code"] == true);
            lobbies.configure(&created.outcome.0, &uid, host, name, ctx.chat_v1, share_code, ctx.caps.voice);
        }
        if result.is_ok() { lobbies.set_caps(&uid, &ctx.tx, ctx.caps); }
        result
    };

    let created = match created {
        Ok(c) => c,
        Err(JoinError::AlreadyJoined) => {
            return reply!(
                ctx,
                Envelope::with_payload(
                    OP_ERROR,
                    &ErrorMsg {
                        code: "already_joined".into(),
                        message: "vous êtes déjà dans un lobby".into(),
                    },
                ),
            );
        }
        Err(err) => {
            return reply!(
                ctx,
                Envelope::with_payload(
                    OP_ERROR,
                    &ErrorMsg {
                        code: "create_lobby_failed".into(),
                        message: err.to_string(),
                    },
                ),
            );
        }
    };

    ctx.uid = uid;
    ctx.username = username;

    let (lobby_id, players, rules) = created.outcome.clone();
    ctx.current_lobby = Some(lobby_id.clone());

    // La preuve du créateur rejoint son entrée de lobby : elle est servie aux
    // joueurs qui rejoignent ensuite via `lobby_info` / `player_joined`.
    let players = {
        let mut lobbies = ctx.state.lobbies.lock().await;
        lobbies.set_entitlements(&ctx.uid, entitlements.clone());
        lobbies.players_of(&lobby_id).unwrap_or(players)
    };

    // 1) Le code à partager avec les autres joueurs.
    let _ = reply!(
        ctx,
        Envelope::with_payload(
            OP_LOBBY_CREATED,
            &LobbyCreated {
                code: created.code.clone(),
                lobby_id: lobby_id.clone(),
                game_id: game_id.clone(),
                lobby_class: created.class,
                max_players: created.max_players,
                players: players.clone(),
            },
        ),
    );

    // 2) Même chemin que `join` : infos du lobby + annonce aux membres.
    let _ = reply!(
        ctx,
        Envelope::with_payload(
            OP_LOBBY_INFO,
            &LobbyInfo {
                lobby_id: lobby_id.clone(),
                lobby_class: created.class,
                game_id: game_id.clone(),
                player_uid: ctx.uid.clone(),
                players: players.clone(),
                max_players: created.max_players,
                rules,
            },
        ),
    );

    let joined = Envelope::with_payload(
        OP_PLAYER_JOINED,
        &PlayerJoined {
            lobby_id: lobby_id.clone(),
            player: PlayerView {
                player_uid: ctx.uid.clone(),
                username: ctx.username.clone(),
                entitlements: entitlements.clone(),
            },
        },
    );
    {
        let lobbies = ctx.state.lobbies.lock().await;
        if lobbies.owns_connection(&ctx.uid, &ctx.tx) {
            lobbies.notify_member(&lobby_id, &ctx.uid);
            lobbies.broadcast_to(&lobby_id, &ctx.uid, &joined.to_string());
        }
    }

    ctx.state
        .gauge
        .set(gauge_count(ctx.state.clone()).await)
        .await;
    Ok(())
}

async fn op_join(ctx: &mut ClientCtx, env: &Envelope) -> Result<(), ()> {
    if ctx.hello.is_none() {
        return reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "hello_first".into(),
                    message: "envoyez `hello` avant `join`".into(),
                },
            ),
        );
    }
    let Some(join) = env.payload_as::<Join>() else {
        return reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "bad_join".into(),
                    message: "payload join invalide".into(),
                },
            ),
        );
    };

    // Jeu effectif : pour un joueur authentifié, celui de la SESSION (auto-
    // rité MAIN), jamais le champ client. Pour un anonyme, le champ client
    // reste accepté mais borné par les jeux hébergés par ce node.
    let game_id = resolve_game_id(ctx, &join.game_id).await?;

    // Identité effective (authentifiée via MAIN, ou anonyme).
    let (uid, username) = effective_identity(ctx);
    // Pseudo choisi par un anonyme (crack) : autorisé, sinon pseudo généré.
    let username = match (
        &ctx.identity,
        online_protocol::normalize_nickname(join.username.as_deref()),
    ) {
        (None, Some(nick)) => {
            ctx.username = nick.clone();
            nick
        }
        _ => username,
    };

    // Preuve d'entitlements : relayée telle quelle, jamais vérifiée par le
    // node. Rejetée si elle ne correspond pas à ce joueur/ce jeu.
    let entitlements =
        online_protocol::sanitize_entitlements(join.entitlements.clone(), &uid, &game_id);

    // Join par CODE (lobby privé) ou par ID de lobby listé : ces cibles font
    // foi, la classe du lobby est celle du lobby ciblé.
    let invitation = join.code.as_deref().and_then(|c| c.strip_prefix("invite:"));
    let redeemed = match (invitation, ctx.identity.as_ref().and_then(|i| i.delegated_session.as_deref())) {
        (Some(id), Some(token)) => ctx.state.main_api.redeem_invite(token, &game_id, id).await,
        _ => None,
    };
    let specific: Option<String> = join
        .code
        .as_ref()
        .map(|c| c.trim().to_uppercase())
        .filter(|c| !c.is_empty())
        .map(|c| format!("code:{c}"))
        .or_else(|| join.room_id.as_ref().map(|r| format!("id:{r}")));

    let outcome = {
        let mut lobbies = ctx.state.lobbies.lock().await;
        let result = match &specific {
            _ if invitation.is_some() => match redeemed {
                Some((room, sender)) if lobbies.target_class(&room, false, ctx.controls).is_some_and(|c| class_allowed(ctx, c)) =>
                    lobbies.join_invited(&room, &sender, &game_id, &uid, &username, ctx.tx.clone()),
                _ => Err(JoinError::NotFound),
            },
            Some(target) => {
                if let Some(code) = target.strip_prefix("code:") {
                    if !lobbies.target_class(code, true, ctx.controls).is_some_and(|c| class_allowed(ctx, c)) {
                        Err(JoinError::NotFound)
                    } else { lobbies.join_by_code(code, &game_id, &uid, &username, ctx.tx.clone()) }
                } else if let Some(room) = target.strip_prefix("id:") {
                    if !lobbies.target_class(room, false, ctx.controls).is_some_and(|c| class_allowed(ctx, c)) {
                        Err(JoinError::NotFound)
                    } else { lobbies.join_specific(room, &game_id, &uid, &username, ctx.tx.clone()) }
                } else {
                    unreachable!("target construit ci-dessus")
                }
            }
            None => match &ctx.identity {
                Some(id) => {
                    let requested = join.lobby_class.unwrap_or(id.class);
                    // MAIN décide ; crack/cheater choisi par le joueur reste possible.
                    let class = if matches!(requested, LobbyClass::Crack | LobbyClass::Cheater) {
                        requested
                    } else {
                        id.class
                    };
                    lobbies.join(&game_id, class, &uid, &username, ctx.tx.clone())
                }
                None => lobbies.join_unauth(
                    &game_id,
                    &uid,
                    &username,
                    ctx.tx.clone(),
                    ctx.state.config.min_crack_players,
                ),
            },
        };
        if result.is_ok() { lobbies.set_caps(&uid, &ctx.tx, ctx.caps); }
        result
    };

    let outcome = match outcome {
        Err(JoinError::Banned) => return relay_error(ctx, "lobby_banned", "Exclu de ce lobby").await,
        Ok(o) => o,
        Err(JoinError::AlreadyJoined) => {
            ctx.state
                .metrics
                .connections_rejected
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return reply!(
                ctx,
                Envelope::with_payload(
                    OP_ERROR,
                    &ErrorMsg {
                        code: "already_joined".into(),
                        message: "vous êtes déjà dans un lobby".into(),
                    },
                ),
            );
        }
        Err(JoinError::Full) => {
            ctx.state
                .metrics
                .connections_rejected
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return reply!(
                ctx,
                Envelope::with_payload(
                    OP_ERROR,
                    &ErrorMsg {
                        code: "lobby_full".into(),
                        message: "lobby complet sur ce node".into(),
                    },
                ),
            );
        }
        Err(JoinError::NotFound) => {
            ctx.state
                .metrics
                .connections_rejected
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return reply!(
                ctx,
                Envelope::with_payload(
                    OP_ERROR,
                    &ErrorMsg {
                        code: "lobby_not_found".into(),
                        message: "lobby introuvable (code ou identifiant invalide)".into(),
                    },
                ),
            );
        }
        Err(JoinError::NodeFull) => {
            ctx.state
                .metrics
                .connections_rejected
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return reply!(
                ctx,
                Envelope::with_payload(
                    OP_ERROR,
                    &ErrorMsg {
                        code: "node_full".into(),
                        message: "ce node a atteint son nombre maximum de joueurs".into(),
                    },
                ),
            );
        }
        Err(JoinError::LobbyLimit) => {
            ctx.state
                .metrics
                .connections_rejected
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return reply!(
                ctx,
                Envelope::with_payload(
                    OP_ERROR,
                    &ErrorMsg {
                        code: "lobby_limit".into(),
                        message: "ce node a atteint son nombre maximum de lobbies".into(),
                    },
                ),
            );
        }
    };

    ctx.uid = uid;
    ctx.username = username;

    // Avertissement « sans token » pour les non-authentifiés.
    if ctx.identity.is_none()
        && !ctx.notified_no_token
        && (outcome.moved || outcome.class == LobbyClass::Crack)
    {
        ctx.notified_no_token = true;
        let _ = reply!(
            ctx,
            Envelope::with_payload(
                OP_NOTICE,
                &Notice {
                    code: "no_token".into(),
                    message: format!(
                        "Aucun token valide — placement en lobby {}.",
                        outcome.class.as_str()
                    ),
                    lobby_class: Some(outcome.class),
                },
            ),
        );
    }

    let (lobby_id, players, rules) = outcome.outcome;
    ctx.current_lobby = Some(lobby_id.clone());

    // Même chose que pour `create_lobby` : la preuve du joueur est attachée à
    // son entrée, puis la liste des joueurs est relue (les pairs déjà présents
    // reçoivent la preuve dans `player_joined`, les suivants dans `lobby_info`).
    let players = {
        let mut lobbies = ctx.state.lobbies.lock().await;
        lobbies.set_entitlements(&ctx.uid, entitlements.clone());
        lobbies.players_of(&lobby_id).unwrap_or(players)
    };

    let _ = reply!(
        ctx,
        Envelope::with_payload(
            OP_LOBBY_INFO,
            &LobbyInfo {
                lobby_id: lobby_id.clone(),
                lobby_class: outcome.class,
                game_id: game_id.clone(),
                player_uid: ctx.uid.clone(),
                players: players.clone(),
                max_players: outcome.max_players,
                rules,
            },
        ),
    );

    // Annonce aux autres membres.
    let joined = Envelope::with_payload(
        OP_PLAYER_JOINED,
        &PlayerJoined {
            lobby_id: lobby_id.clone(),
            player: PlayerView {
                player_uid: ctx.uid.clone(),
                username: ctx.username.clone(),
                entitlements: entitlements.clone(),
            },
        },
    );
    {
        let lobbies = ctx.state.lobbies.lock().await;
        if lobbies.owns_connection(&ctx.uid, &ctx.tx) {
            lobbies.notify_member(&lobby_id, &ctx.uid);
            lobbies.broadcast_to(&lobby_id, &ctx.uid, &joined.to_string());
        }
    }

    ctx.state
        .gauge
        .set(gauge_count(ctx.state.clone()).await)
        .await;
    Ok(())
}

/// UID + pseudo effectif, qu'on soit authentifié ou anonyme (crack).
/// Nécessite `hello` déjà reçu.
fn effective_identity(ctx: &mut ClientCtx) -> (String, String) {
    if let Some(id) = &ctx.identity {
        return (id.uid.clone(), id.username.clone());
    }
    if ctx.uid.is_empty() {
        ctx.uid = uid_for(true);
        ctx.username = format!("joueur-{}", &ctx.uid[5..]);
    }
    (ctx.uid.clone(), ctx.username.clone())
}

async fn op_leave(ctx: &mut ClientCtx, _env: &Envelope) -> Result<(), ()> {
    let removed = {
        let mut lobbies = ctx.state.lobbies.lock().await;
        if lobbies.owns_connection(&ctx.uid, &ctx.tx) { lobbies.leave(&ctx.uid) } else { None }
    };
    if let Some((lobby_id, _class, _game)) = removed {
        ctx.current_lobby = None;
        let env = Envelope::with_payload(
            OP_PLAYER_LEFT,
            &PlayerLeft {
                lobby_id: lobby_id.clone(),
                player_uid: ctx.uid.clone(),
            },
        );
        ctx.state
            .lobbies
            .lock()
            .await
            .broadcast_to(&lobby_id, &ctx.uid, &env.to_string());
    }
    ctx.state
        .gauge
        .set(gauge_count(ctx.state.clone()).await)
        .await;
    Ok(())
}

async fn op_relay(ctx: &mut ClientCtx, env: &Envelope) -> Result<(), ()> {
    let Some(relay) = env.payload_as::<Relay>() else {
        return reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "bad_relay".into(),
                    message: "payload relay invalide".into(),
                },
            ),
        );
    };

    // Limite de taille : protège le node d'un abus.
    let raw = relay.data.to_string();
    if raw.len() > ctx.state.config.max_relay_bytes {
        return reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "relay_too_large".into(),
                    message: "message relay trop volumineux".into(),
                },
            ),
        );
    }

    // Le node ne parse jamais `data` : relais borgne vers les membres du lobby.
    let Some(lobby_id) = ctx.current_lobby.clone() else {
        return reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "not_joined".into(),
                    message: "rejoignez un lobby avant de relay".into(),
                },
            ),
        );
    };
    if relay.lobby_id != lobby_id {
        ctx.state
            .metrics
            .connections_rejected
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "wrong_lobby".into(),
                    message: "lobby_id ne correspond pas à votre lobby".into(),
                },
            ),
        );
    }

    if (relay.data["t"] == "opus16" || (relay.data["t"] == "multi_forward" &&
        relay.data["packet"]["t"] == "opus16")) && ctx.state.lobbies.lock().await.dedicated_voice(&lobby_id) {
        return Ok(());
    }
    if (relay.data["t"] == "chat" || (relay.data["t"] == "multi_forward" &&
        relay.data["packet"]["t"] == "chat")) && ctx.state.lobbies.lock().await.dedicated_chat(&lobby_id) {
        return relay_error(ctx,"use_chat","Utilisez la commande chat").await;
    }
    let batch = ctx.caps.batch
        && env.payload.as_ref().and_then(|p| p.get("batch")).and_then(serde_json::Value::as_bool) == Some(true);
    let len = raw.len();
    dispatch_relay(ctx, &lobby_id, RelayData::Json(raw), len, batch).await
}

async fn relay_error(ctx: &mut ClientCtx, code: &str, message: &str) -> Result<(), ()> {
    reply!(ctx, Envelope::with_payload(OP_ERROR, &ErrorMsg {
        code: code.into(), message: message.into(),
    }))
}

async fn on_binary(ctx: &mut ClientCtx, frame: axum::body::Bytes) -> Result<(), ()> {
    if ctx.identity.as_ref().is_some_and(|id| id.expires_at <= online_protocol::unix_now()) {
        return Err(());
    }
    if frame.first() == Some(&relay::VOICE) && ctx.caps.voice {
        if let Some(id) = ctx.current_lobby.as_deref() {
            if frame.len() - 1 <= ctx.state.config.max_relay_bytes {
                ctx.state.lobbies.lock().await.voice(id, &ctx.uid, &ctx.tx, &frame[1..]);
            }
        }
        return Ok(());
    }
    if !ctx.caps.binary {
        return relay_error(ctx, "binary_not_negotiated", "relay binaire non négocié (hello.binary)").await;
    }
    let Some(&kind) = frame.first() else { return Ok(()); };
    if !matches!(kind, relay::RELAY | relay::COALESCED) {
        return relay_error(ctx, "unknown_binary_op", "op binaire inconnue").await;
    }
    let len = frame.len() - 1;
    if len > ctx.state.config.max_relay_bytes {
        return relay_error(ctx, "relay_too_large", "message relay trop volumineux").await;
    }
    let Some(lobby_id) = ctx.current_lobby.clone() else {
        return relay_error(ctx, "not_joined", "rejoignez un lobby avant de relay").await;
    };
    if ctx.uid.len() > u8::MAX as usize {
        return relay_error(ctx, "bad_relay", "uid trop long pour le relay binaire").await;
    }
    dispatch_relay(ctx, &lobby_id, RelayData::Binary(frame.slice(1..)), len, kind == relay::COALESCED).await
}

async fn dispatch_relay(
    ctx: &mut ClientCtx, lobby_id: &str, data: RelayData, len: usize, batch: bool,
) -> Result<(), ()> {
    // Membership check and dispatch happen under one lock: no relay after an
    // admin kick, and no accidentally sending an old socket's data.
    let accepted = ctx.state.lobbies.lock().await.relay(lobby_id, &ctx.uid, &ctx.tx, data, batch);
    if !accepted {
        return relay_error(ctx, "not_in_lobby", "vous n'êtes pas membre de ce lobby").await;
    }
    ctx.state.metrics.relay_messages.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    ctx.state.metrics.relay_bytes.fetch_add(len as u64, std::sync::atomic::Ordering::Relaxed);
    if batch { ctx.state.relay_ready.notify_one(); }
    Ok(())
}

/// Sleep when no state is pending, then flush once per tick. Notifications
/// during the sleep coalesce; there is never a tick task per client.
pub async fn relay_loop(state: NodeState) {
    let interval = std::time::Duration::from_secs_f64(1.0 / f64::from(state.config.batch_hz));
    loop {
        state.relay_ready.notified().await;
        tokio::time::sleep(interval).await;
        state.lobbies.lock().await.flush_relays();
    }
}

/// Annonce d'état de jeu (`in_game`, `waiting`…) → mise à jour du statut du
/// lobby (affiché par MAIN dans le listing). Pure information ; un mauvais
/// `state` ou un lobby inconnu est ignoré sans bruit.
async fn op_presence(ctx: &mut ClientCtx, env: &Envelope) -> Result<(), ()> {
    let Some(presence) = env.payload_as::<Presence>() else {
        return reply!(
            ctx,
            Envelope::with_payload(
                OP_ERROR,
                &ErrorMsg {
                    code: "bad_presence".into(),
                    message: "payload presence invalide".into(),
                },
            ),
        );
    };
    let mut lobbies = ctx.state.lobbies.lock().await;
    if lobbies.owns_connection(&ctx.uid, &ctx.tx) {
        lobbies.apply_presence(&ctx.uid, &presence.lobby_id, &presence.state);
    }
    Ok(())
}

async fn op_ping(ctx: &mut ClientCtx, env: &Envelope) -> Result<(), ()> {
    let ts = env
        .payload_as::<Ping>()
        .map(|p| p.ts)
        .unwrap_or_else(online_protocol::unix_now);
    // Pong avec le même timestamp pour la mesure de latence.
    ctx.send_payload(Message::Text(
            Envelope::with_payload("pong", &Ping { ts })
                .to_string()
                .into(),
        ))
        .await
        .map_err(|_| ())
}

#[cfg(test)]
mod websocket_relay_tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{json, Value};
    use tokio_tungstenite::{connect_async, tungstenite::Message as WireMessage, MaybeTlsStream, WebSocketStream};
    use tokio::net::TcpStream;

    type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

    async fn send(socket: &mut Socket, op: &str, payload: Value) {
        socket.send(WireMessage::Text(json!({"v":1,"op":op,"payload":payload}).to_string())).await.unwrap();
    }

    async fn receive(socket: &mut Socket, op: &str) -> Value {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                match socket.next().await.unwrap().unwrap() {
                    WireMessage::Text(text) => {
                        let value: Value = serde_json::from_str(&text).unwrap();
                        if value["op"] == op { return value["payload"].clone(); }
                    }
                    WireMessage::Ping(data) => socket.send(WireMessage::Pong(data)).await.unwrap(),
                    WireMessage::Close(_) => panic!("unexpected close"),
                    _ => {}
                }
            }
        }).await.expect("timed out receiving JSON")
    }

    async fn receive_binary(socket: &mut Socket) -> Vec<u8> {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                match socket.next().await.unwrap().unwrap() {
                    WireMessage::Binary(data) => return data,
                    WireMessage::Ping(data) => socket.send(WireMessage::Pong(data)).await.unwrap(),
                    WireMessage::Close(_) => panic!("unexpected close"),
                    _ => {}
                }
            }
        }).await.expect("timed out receiving binary")
    }

    #[tokio::test]
    async fn hosted_lobby_negotiation_and_moderation() {
        let mut config = Config::load();
        config.max_players = 64;
        config.max_total_players = 64;
        config.max_lobbies = 64;
        config.max_relay_bytes = 16;
        config.min_crack_players = 64;
        config.batch_hz = 30;
        config.client_ping_interval = 25;
        config.client_idle_timeout = 90;
        let config = Arc::new(config);
        let state = NodeState::new(config, GamesHandle::new(vec!["generic".into()]));
        let batcher = tokio::spawn(relay_loop(state.clone()));
        let app = axum::Router::new().route("/ws", axum::routing::get(ws_client)).with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap(); });
        let url = format!("ws://{addr}/ws");
        let (mut a, _) = connect_async(url.as_str()).await.unwrap();
        let (mut b, _) = connect_async(url.as_str()).await.unwrap();
        let (mut legacy, _) = connect_async(url.as_str()).await.unwrap();
        for socket in [&mut a, &mut b] {
            send(socket,"hello",json!({"game_id":"generic","lobby_controls":true,"chat_v1":true,"voice_v1":true})).await;
            assert_eq!(receive(socket,"hello_ack").await["lobby_controls"],true);
        }
        send(&mut legacy,"hello",json!({"game_id":"generic"})).await;
        assert!(receive(&mut legacy,"hello_ack").await.get("lobby_controls").is_none());
        send(&mut a,"create_lobby",json!({"game_id":"generic","public":true,"mode":"host","name":"Coop"})).await;
        let state = receive(&mut a,"lobby_state").await;
        assert_eq!(state["mode"],"host");
        let id = &state["lobby_id"];
        let join = json!({"game_id":"generic","room_id":id});
        send(&mut legacy,"join",join.clone()).await;
        assert_eq!(receive(&mut legacy,"error").await["code"],"lobby_not_found");
        send(&mut b,"join",join.clone()).await;
        let peer = receive(&mut b,"lobby_info").await;
        assert_eq!(receive(&mut b,"lobby_state").await["host_uid"],state["owner_uid"]);
        let target = json!({"lobby_id":id,"player_uid":peer["player_uid"]});
        assert_eq!(state["voice_v1"],true);
        send(&mut a,"ban_voice",target.clone()).await;
        assert_eq!(receive(&mut b,"lobby_state").await["voice_banned"],true);
        assert_eq!(receive(&mut a,"ban_list").await["voice"][0]["player_uid"],peer["player_uid"]);
        b.send(WireMessage::Binary(vec![5, 1])).await.unwrap();
        send(&mut b, "ping", json!({"ts":1})).await;
        receive(&mut b,"pong").await;
        send(&mut a,"unban_voice",target.clone()).await;
        assert_eq!(receive(&mut b,"lobby_state").await["voice_banned"],false);
        b.send(WireMessage::Binary(vec![5, 2])).await.unwrap();
        let voice = receive_binary(&mut a).await;
        let uid = peer["player_uid"].as_str().unwrap().as_bytes();
        assert_eq!(voice, [&[6,uid.len() as u8][..],uid,&[2]].concat());
        let chat = json!({"lobby_id":id,"from":"fake","text":"Salut"});
        send(&mut b,"chat",chat.clone()).await;
        assert_eq!(receive(&mut a,"chat_message").await["from"],peer["player_uid"]);
        send(&mut b,"chat",chat.clone()).await;
        assert_eq!(receive(&mut b,"error").await["code"],"chat_rate");
        send(&mut b,"list_bans",target.clone()).await;
        assert_eq!(receive(&mut b,"error").await["code"],"not_owner");
        send(&mut a,"ban_chat",target.clone()).await;
        assert_eq!(receive(&mut b,"lobby_state").await["chat_banned"],true);
        assert_eq!(receive(&mut a,"ban_list").await["chat"][0]["player_uid"],peer["player_uid"]);
        send(&mut b,"chat",chat).await;
        assert_eq!(receive(&mut b,"error").await["code"],"chat_banned");
        send(&mut b,"relay",json!({"lobby_id":id,"data":{"t":"chat"}})).await;
        assert_eq!(receive(&mut b,"error").await["code"],"use_chat");
        send(&mut a,"unban_chat",target.clone()).await;
        assert_eq!(receive(&mut b,"lobby_state").await["chat_banned"],false);
        assert_eq!(receive(&mut a,"ban_list").await["chat"],json!([]));
        send(&mut a,"ban_player",json!({"lobby_id":id,"player_uid":peer["player_uid"]})).await;
        assert_eq!(receive(&mut b,"kicked").await["reason"],"banned");
        send(&mut b,"join",join.clone()).await;
        assert_eq!(receive(&mut b,"error").await["code"],"lobby_banned");
        assert_eq!(receive(&mut a,"ban_list").await["players"][0]["player_uid"],peer["player_uid"]);
        send(&mut a,"unban_player",target).await;
        assert_eq!(receive(&mut a,"ban_list").await["players"],json!([]));
        send(&mut b,"join",join).await;
        assert_eq!(receive(&mut b,"lobby_info").await["player_uid"],peer["player_uid"]);
        server.abort();
        batcher.abort();
    }

    #[tokio::test]
    async fn rust_websocket_negotiation_and_relay_match_nodejs() {
        let mut config = Config::load();
        config.max_players = 64;
        config.max_total_players = 64;
        config.max_lobbies = 64;
        config.max_relay_bytes = 16;
        config.min_crack_players = 64;
        config.batch_hz = 30;
        config.client_ping_interval = 25;
        config.client_idle_timeout = 90;
        let config = Arc::new(config);
        let state = NodeState::new(config, GamesHandle::new(vec!["generic".into()]));
        let batcher = tokio::spawn(relay_loop(state.clone()));
        let app = axum::Router::new().route("/ws", axum::routing::get(ws_client)).with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap(); });
        let url = format!("ws://{addr}/ws");
        let (mut a, _) = connect_async(url.as_str()).await.unwrap();
        let (mut b, _) = connect_async(url.as_str()).await.unwrap();
        let (mut legacy, _) = connect_async(url.as_str()).await.unwrap();
        send(&mut a, "hello", json!({"game_id":"generic","binary":true,"batch":true})).await;
        send(&mut b, "hello", json!({"game_id":"generic","binary":true,"batch":true})).await;
        send(&mut legacy, "hello", json!({"game_id":"generic"})).await;
        assert_eq!(receive(&mut a, "hello_ack").await["caps"], json!({"binary":true,"batch":true,"batch_hz":30}));
        assert_eq!(receive(&mut b, "hello_ack").await["caps"]["batch"], true);
        assert!(receive(&mut legacy, "hello_ack").await.get("caps").is_none());

        a.send(WireMessage::Binary(vec![1, 3])).await.unwrap();
        assert_eq!(receive(&mut a, "error").await["code"], "not_joined");
        legacy.send(WireMessage::Binary(vec![1, 3])).await.unwrap();
        assert_eq!(receive(&mut legacy, "error").await["code"], "binary_not_negotiated");
        a.send(WireMessage::Binary(vec![2])).await.unwrap();
        assert_eq!(receive(&mut a, "error").await["code"], "unknown_binary_op");
        a.send(WireMessage::Binary(vec![1; 18])).await.unwrap();
        assert_eq!(receive(&mut a, "error").await["code"], "relay_too_large");

        send(&mut a, "join", json!({"game_id":"generic"})).await;
        let info = receive(&mut a, "lobby_info").await;
        let lobby = info["lobby_id"].as_str().unwrap();
        let uid = info["player_uid"].as_str().unwrap();
        send(&mut b, "join", json!({"game_id":"generic"})).await;
        assert_eq!(receive(&mut b, "lobby_info").await["lobby_id"], lobby);
        send(&mut legacy, "join", json!({"game_id":"generic"})).await;
        assert_eq!(receive(&mut legacy, "lobby_info").await["lobby_id"], lobby);

        send(&mut a, "relay", json!({"lobby_id":"wrong","data":1})).await;
        assert_eq!(receive(&mut a, "error").await["code"], "wrong_lobby");
        a.send(WireMessage::Binary(vec![1, 0, 255])).await.unwrap();
        let frame = receive_binary(&mut b).await;
        assert_eq!(&frame[..], &relay::binary_single(uid, &[0,255]).unwrap()[..]);

        send(&mut a, "relay", json!({"lobby_id":lobby,"batch":true,"data":{"x":2}})).await;
        assert_eq!(receive(&mut b, "data_relay_batch").await["items"], json!([{"from":uid,"data":{"x":2}}]));
        assert_eq!(receive(&mut legacy, "data_relay").await["data"], json!({"x":2}));
        a.send(WireMessage::Binary(vec![3, 42])).await.unwrap();
        let frame = receive_binary(&mut b).await;
        assert_eq!(&frame[..3], &[4,0,1]);
        assert_eq!(frame.last(), Some(&42));

        // Legacy client attempting to opt into batching per-message gets ordinary relay.
        send(&mut legacy, "relay", json!({"lobby_id":lobby,"batch":true,"data":9})).await;
        assert_eq!(receive(&mut b, "data_relay").await["data"], 9);
        server.abort();
        batcher.abort();
    }
}
