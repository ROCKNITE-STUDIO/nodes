mod client_server;
mod config;
mod lobby;
mod main_client;
mod metrics;
mod relay;
mod shutdown;

use std::sync::Arc;

use axum::routing::get;
use axum::Router;

#[tokio::main]
async fn main() {
    config::load_env_file();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let config = Arc::new(config::Config::load());
    config.validate_main_urls().expect("Invalid MAIN endpoints (TLS required outside loopback)");

    // Liste des jeux acceptés : mutable à chaud (MAIN peut l'imposer via
    // update_games pour les nodes officielles pilotées depuis le panel).
    let games = main_client::GamesHandle::new(config.games.clone());

    let state = client_server::NodeState::new(config.clone(), games.clone());

    tokio::spawn(client_server::relay_loop(state.clone()));

    // Canal de contrôle vers MAIN : état + reconnexion backoff.
    // Ce task ne bloque jamais le serveur de clients.
    let reg = config.control_register();
    tokio::spawn(main_client::control_loop(
        reg,
        config.clone(),
        state.gauge.clone(),
        games.clone(),
        state.lobbies.clone(),
        state.metrics.clone(),
    ));

    // Serveur WSS clients (relay).
    let mut app = Router::new()
        .route(
            online_protocol::WS_PATH_CLIENT,
            get(client_server::ws_client),
        );
    if config.http_status {
        app = app.route("/healthz", get(health)).route("/health", get(health)).route("/status", get(status));
    }
    let app = app.with_state(state.clone());

    let listener = tokio::net::TcpListener::bind(&config.listen)
        .await
        .expect("bind node");
    tracing::info!(
        "NODE {} écoute sur {} (jeux: {:?}, confiance: {:?})",
        config.node_id,
        config.listen,
        config.games,
        config.trust
    );

    tokio::select! {
        result = async { axum::serve(listener, app).await } => result.expect("serveur node"),
        _ = shutdown::wait(state) => {}
    }
}

async fn health() -> impl axum::response::IntoResponse {
    ([("cache-control", "no-store"), ("access-control-allow-origin", "*")], axum::Json(serde_json::json!({"status":"ok"})))
}
async fn status(axum::extract::State(state): axum::extract::State<client_server::NodeState>) -> impl axum::response::IntoResponse {
    let games = state.games.current().await;
    let lobbies = state.lobbies.lock().await;
    let limits = lobbies.limits();
    let body = serde_json::json!({
        "status": "online", "node_id": state.config.node_id, "name": state.config.name,
        "region": state.config.region, "trust": state.config.trust, "version": state.config.version,
        "version_label": format!("v{}", state.config.version), "beta": false,
        "games": games, "players": lobbies.total_players(), "lobbies": lobbies.lobby_count(),
        "max_players": limits.max_players, "max_lobbies": limits.max_lobbies,
        "main_connected": state.metrics.main_connection_status.load(std::sync::atomic::Ordering::Relaxed) == 1,
        "transport": "rust", "caps": {"batch": true, "binary": true, "batch_hz": state.config.batch_hz},
        "server_ts": online_protocol::unix_now()
    });
    ([("cache-control", "no-store"), ("access-control-allow-origin", "*")], axum::Json(body))
}
