use axum::{
    body::Body,
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use bytes::Bytes;
use futures_util::StreamExt;
use reqwest::Client;
use std::{net::SocketAddr, path::PathBuf, sync::Arc};
use tower_http::{
    compression::CompressionLayer,
    cors::CorsLayer,
    services::ServeDir,
    trace::TraceLayer,
};

#[derive(Clone)]
struct AppState {
    client: Client,
    api_url: String,
    api_key: String,
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let api_key = std::env::var("ANYMODEL_KEY").expect("ANYMODEL_KEY is required in .env");
    let api_url = std::env::var("ANYMODEL_URL")
        .unwrap_or_else(|_| "https://generativelanguage.googleapis.com/v1beta".into());
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080);

    let state = Arc::new(AppState {
        client: Client::builder()
            .timeout(std::time::Duration::from_secs(120))
            .build()
            .expect("failed to build HTTP client"),
        api_url,
        api_key,
    });

    let serve_dir = ServeDir::new("dist").not_found_service(
        ServeDir::new("dist").call_fallback(&axum::routing::get(fallback_to_index)),
    );

    let app = Router::new()
        .route("/api/chat", post(chat_proxy))
        .route("/api/health", get(health))
        // Явно отдаём иконку, если браузер просит /icon.ico или /favicon.ico
        .route("/icon.ico", get(icon_ico))
        .route("/favicon.ico", get(icon_ico))
        .nest_service("/", serve_dir)
        .layer(CompressionLayer::new())
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    tracing::info!("listening on http://{addr}");
    tracing::info!("serving static files from ./dist");

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn fallback_to_index() -> impl IntoResponse {
    match tokio::fs::read("dist/index.html").await {
        Ok(data) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
            .body(Body::from(data))
            .unwrap(),
        Err(e) => {
            tracing::error!("failed to read dist/index.html: {e}");
            (StatusCode::NOT_FOUND, "index.html not found").into_response()
        }
    }
}

async fn icon_ico() -> impl IntoResponse {
    // Ищем icon.ico в dist/, рядом с бинарником и в корне проекта
    let candidates = [
        PathBuf::from("dist/icon.ico"),
        std::env::current_exe()
            .ok()
            .and_then(|p| p.parent().map(|d| d.join("icon.ico")))
            .unwrap_or_else(|| PathBuf::from("icon.ico")),
        PathBuf::from("icon.ico"),
    ];

    for path in candidates {
        if let Ok(data) = tokio::fs::read(&path).await {
            return Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "image/x-icon")
                .header(header::CACHE_CONTROL, "public, max-age=86400")
                .body(Body::from(data))
                .unwrap();
        }
    }

    (StatusCode::NOT_FOUND, "icon.ico not found").into_response()
}

async fn health() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

async fn chat_proxy(
    State(state): State<Arc<AppState>>,
    body: Bytes,
) -> Response {
    let payload: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            tracing::error!("Invalid JSON received: {}", e);
            return (StatusCode::BAD_REQUEST, "invalid json").into_response();
        }
    };

    if let Some(obj) = payload.as_object() {
        tracing::info!(
            "Incoming request keys: {:?}, model: {:?}",
            obj.keys().collect::<Vec<_>>(),
            obj.get("model")
        );
    }

    let upstream = state
        .client
        .post(&state.api_url)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {}", state.api_key))
        .header(header::USER_AGENT, "Diary-Proxy/1.0")
        .body(body)
        .send()
        .await;

    let upstream = match upstream {
        Ok(r) => r,
        Err(e) => {
            tracing::error!("Upstream connection error: {e}");
            return (StatusCode::BAD_GATEWAY, "upstream connection error").into_response();
        }
    };

    let status = upstream.status();

    if status.is_client_error() || status.is_server_error() {
        let err_bytes = upstream.bytes().await.unwrap_or_else(|_| Bytes::from("Upstream error"));
        let err_text = String::from_utf8_lossy(&err_bytes);

        tracing::error!("Upstream API returned {}: {}", status, err_text);

        return Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(err_bytes))
            .unwrap();
    }

    let content_type = upstream
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("text/event-stream")
        .to_string();

    let stream = upstream.bytes_stream().map(|r| {
        r.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
    });

    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, "no-cache")
        .header(header::CONNECTION, "keep-alive")
        .body(Body::from_stream(stream))
        .unwrap()
}
