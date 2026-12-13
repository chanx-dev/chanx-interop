//! Serves the twin for the differential and cross-server tests of chanx-interop:
//!
//! ```text
//! cargo run --bin twin -- -addr :8093 [-redis redis://localhost:6387,redis://localhost:6388]
//! ```

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use chanx::layers::redis::{RedisPubSubLayer, RedisPubSubOptions};
use chanx::{Engine, Publisher};
use chanx_interop_rs::{AnnouncementEvent, AnnouncementPayload, PostPayload, RoomEvent, RoomTopic, mount};

fn flag(name: &str) -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    let at = args
        .iter()
        .position(|a| a.trim_start_matches('-') == name && a.starts_with('-'))?;
    args.get(at + 1).cloned()
}

fn failed(err: chanx::Error) -> (StatusCode, String) {
    (StatusCode::INTERNAL_SERVER_ERROR, err.to_string())
}

async fn announce(
    State(publisher): State<Publisher>,
    Path(room): Path<String>,
    Json(payload): Json<AnnouncementPayload>,
) -> Result<StatusCode, (StatusCode, String)> {
    let event = AnnouncementEvent { payload };
    publisher
        .broadcast_event(event, [format!("room.{room}")])
        .await
        .map_err(failed)?;
    Ok(StatusCode::ACCEPTED)
}

async fn topic(
    State(publisher): State<Publisher>,
    Path(room): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    Json(payload): Json<PostPayload>,
) -> Result<StatusCode, (StatusCode, String)> {
    let seq = query.get("seq").and_then(|s| s.parse().ok());
    publisher
        .broadcast_topic::<RoomTopic>(&format!("room:{room}"), RoomEvent { payload })
        .maybe_seq(seq)
        .await
        .map_err(failed)?;
    Ok(StatusCode::ACCEPTED)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = flag("addr").unwrap_or_else(|| ":8093".to_string());
    let addr = if addr.starts_with(':') {
        format!("127.0.0.1{addr}")
    } else {
        addr
    };

    let mut builder = Engine::builder();
    if let Some(hosts) = flag("redis").filter(|h| !h.is_empty()) {
        let mut options = RedisPubSubOptions::default();
        options.hosts = hosts.split(',').map(str::to_string).collect();
        options.prefix = flag("prefix").unwrap_or_else(|| "chanxtwin".to_string());
        builder = builder.layer(Arc::new(RedisPubSubLayer::new(options).await?));
    }
    let engine = builder.build();
    mount(&engine)?;

    let app = Router::new()
        .route("/announce/{room}", post(announce))
        .route("/topic/{room}", post(topic))
        .with_state(engine.publisher())
        .merge(chanx_axum::router(&engine));
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    eprintln!("twin listening on {addr}");
    let shutdown = async move {
        let _ = tokio::signal::ctrl_c().await;
        engine.shutdown().await;
    };
    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(shutdown)
        .await?;
    Ok(())
}
