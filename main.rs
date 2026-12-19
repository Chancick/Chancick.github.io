use axum::{
    body::Body,
    extract::State,
    http::{header, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use bytes::Bytes;
use futures_util::StreamExt;
use reqwest::Client;
use std::{net::SocketAddr, sync::Arc};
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
        .unwrap_or_else(|_| "https://anymodel.org/v1/chat/completions".into());
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080);

    let state = Arc::new(AppState {
        client: Client::builder()
            .timeout(std::time::Duration::from_secs(90))
            .build()
            .expect("failed to build HTTP client"),
        api_url,
        api_key,
    });

    // Статика из папки dist/. Если файл не найден — отдаём index.html (SPA fallback).
    let serve_dir = ServeDir::new("dist").not_found_service(
        ServeDir::new("dist").call_fallback(&axum::routing::get(fallback_to_index)),
    );

    let app = Router::new()
        .route("/api/chat", post(chat_proxy))
        .route("/api/health", get(health))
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

/// SPA fallback: если файл не найден в dist/, отдаём index.html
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

async fn health() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

/// Проксирование запроса к LLM. Поддерживает SSE-стриминг.
async fn chat_proxy(
    State(state): State<Arc<AppState>>,
    body: Bytes,
) -> Response {
    // Валидируем JSON
    if serde_json::from_slice::<serde_json::Value>(&body).is_err() {
        return (StatusCode::BAD_REQUEST, "invalid json").into_response();
    }

    let upstream = state
        .client
        .post(&state.api_url)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {}", state.api_key))
        .body(body)
        .send()
        .await;

    let upstream = match upstream {
        Ok(r) => r,
        Err(e) => {
            tracing::error!("upstream error: {e}");
            return (StatusCode::BAD_GATEWAY, "upstream error").into_response();
        }
    };

    let status = upstream.status();
    let content_type = upstream
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("text/event-stream")
        .to_string();

    // Стримим байты как есть — SSE работает через это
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
