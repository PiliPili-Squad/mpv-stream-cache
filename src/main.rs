mod cache;
mod session;

use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use cache::parse_range_header;
use serde::{Deserialize, Serialize};
use session::{RegisterRequest, SessionManager, ThumbPolicy};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

#[derive(Clone)]
struct AppState {
    manager: Arc<SessionManager>,
    port: u16,
}

#[derive(Serialize)]
struct RegisterResponse {
    sid: u64,
    main_url: String,
    thumb_url: String,
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    sessions: usize,
    cache_bytes: usize,
    max_cache_bytes: usize,
    cached_chunks: usize,
    thumb_hits: u64,
    thumb_misses: u64,
    upstream_requests: u64,
    thumb_on_demand_fetches: u64,
    thumb_on_demand_canceled: u64,
}

#[derive(Deserialize)]
struct PolicyRequest {
    thumb_policy: ThumbPolicy,
}

#[derive(Serialize)]
struct PolicyResponse {
    sid: u64,
    thumb_policy: ThumbPolicy,
}

#[derive(Deserialize)]
struct StreamQuery {
    role: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct PrefetchRequest {
    head_mb: Option<u64>,
    tail_mb: Option<u64>,
}

fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/api/health", get(health_handler))
        .route("/api/register", post(register_handler))
        .route("/api/session/{sid}/policy", post(policy_handler))
        .route("/api/session/{sid}/heartbeat", post(heartbeat_handler))
        .route("/api/session/{sid}/prefetch", post(prefetch_handler))
        .route("/api/unregister/{sid}", delete(unregister_handler))
        .route("/stream/{sid}", get(stream_handler).head(stream_handler))
        .with_state(state)
}

async fn health_handler(State(state): State<AppState>) -> Json<HealthResponse> {
    let (cache_bytes, max_cache_bytes, cached_chunks) = state.manager.cache.stats();
    let (
        thumb_hits,
        thumb_misses,
        upstream_requests,
        thumb_on_demand_fetches,
        thumb_on_demand_canceled,
    ) = state.manager.aggregate_stats();
    Json(HealthResponse {
        status: "ok",
        sessions: state.manager.session_count(),
        cache_bytes,
        max_cache_bytes,
        cached_chunks,
        thumb_hits,
        thumb_misses,
        upstream_requests,
        thumb_on_demand_fetches,
        thumb_on_demand_canceled,
    })
}

async fn policy_handler(
    State(state): State<AppState>,
    Path(sid): Path<u64>,
    Json(req): Json<PolicyRequest>,
) -> Result<Json<PolicyResponse>, StatusCode> {
    let Some(sess) = state.manager.get(sid) else {
        return Err(StatusCode::NOT_FOUND);
    };
    sess.set_thumb_policy(req.thumb_policy);
    Ok(Json(PolicyResponse {
        sid,
        thumb_policy: req.thumb_policy,
    }))
}

async fn register_handler(
    State(state): State<AppState>,
    Json(req): Json<RegisterRequest>,
) -> Result<Json<RegisterResponse>, (StatusCode, String)> {
    let sess = state
        .manager
        .register(req)
        .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let sid = sess.id;
    Ok(Json(RegisterResponse {
        sid,
        main_url: format!("http://127.0.0.1:{}/stream/{sid}?role=main", state.port),
        thumb_url: format!("http://127.0.0.1:{}/stream/{sid}?role=thumb", state.port),
    }))
}

async fn heartbeat_handler(
    State(state): State<AppState>,
    Path(sid): Path<u64>,
) -> Response {
    let Some(sess) = state.manager.heartbeat(sid) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut builder = Response::builder().status(StatusCode::NO_CONTENT);
    if let Some(resolved) = sess.resolved_url() {
        if let Ok(val) = axum::http::HeaderValue::from_str(&resolved) {
            builder = builder.header("X-Resolved-Url", val);
        }
    }
    if let Some(expired_code) = sess.upstream_expired_status() {
        if let Ok(val) = axum::http::HeaderValue::from_str(&expired_code.to_string()) {
            builder = builder.header("X-Upstream-Expired", val);
        }
    }
    builder
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::NO_CONTENT.into_response())
}

async fn prefetch_handler(
    State(state): State<AppState>,
    Path(sid): Path<u64>,
    body: Bytes,
) -> StatusCode {
    let Some(sess) = state.manager.get(sid) else {
        return StatusCode::NOT_FOUND;
    };

    let req = if body.iter().all(|b| b.is_ascii_whitespace()) {
        PrefetchRequest::default()
    } else {
        match serde_json::from_slice::<PrefetchRequest>(&body) {
            Ok(parsed) => parsed,
            Err(_) => return StatusCode::BAD_REQUEST,
        }
    };

    let (_, max_cache_bytes, _) = state.manager.cache.stats();
    let max_cache_mb = (max_cache_bytes / (1024 * 1024)) as u64;
    let budget_mb = max_cache_mb / 2;

    let already_started = sess
        .prefetch_target_head_mb
        .load(std::sync::atomic::Ordering::Acquire)
        > 0
        || sess
            .prefetch_target_tail_mb
            .load(std::sync::atomic::Ordering::Acquire)
            > 0;
    let tail_mb = match req.tail_mb {
        Some(v) => v.min(8).min(budget_mb),
        None if already_started => 0,
        None => 2u64.min(budget_mb),
    };
    let max_head_mb = budget_mb.saturating_sub(tail_mb);
    let head_mb = match req.head_mb {
        Some(v) => v.min(max_head_mb),
        None if already_started => 0,
        None => 16u64.min(max_head_mb),
    };
    let _ = sess.start_prefetch(Arc::clone(&state.manager), head_mb, tail_mb);
    StatusCode::ACCEPTED
}

async fn unregister_handler(
    State(state): State<AppState>,
    Path(sid): Path<u64>,
) -> StatusCode {
    if state.manager.unregister(sid) {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

async fn stream_handler(
    State(state): State<AppState>,
    method: Method,
    Path(sid): Path<u64>,
    Query(query): Query<StreamQuery>,
    headers: HeaderMap,
) -> Response {
    let Some(sess) = state.manager.get(sid) else {
        return StatusCode::NOT_FOUND.into_response();
    };

    let role = query.role.as_deref().unwrap_or("main");
    let is_thumb = role.eq_ignore_ascii_case("thumb");

    if !is_thumb {
        // Main playback takes over: stop any background prefetch to avoid duplicate
        // concurrent upstream connections while preserving all already-cached chunks.
        sess.cancel_prefetch();
    }

    // In CacheOnly mode, thumb requests must not trigger an upstream probe before main opens
    let total_size = if is_thumb
        && sess.thumb_policy() == session::ThumbPolicy::CacheOnly
        && !sess.metadata_ready.load(std::sync::atomic::Ordering::Acquire)
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    } else {
        match sess.ensure_metadata().await {
            Ok(sz) => sz,
            Err(code) => return code.into_response(),
        }
    };

    let content_type = sess
        .content_type
        .read()
        .map(|s| s.clone())
        .unwrap_or_else(|_| "application/octet-stream".to_string());

    if method == Method::HEAD {
        let mut builder = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type)
            .header(header::ACCEPT_RANGES, "bytes");
        if total_size > 0 {
            builder = builder.header(header::CONTENT_LENGTH, total_size.to_string());
        }
        return builder.body(Body::empty()).unwrap();
    }

    if total_size == 0 {
        return StatusCode::BAD_GATEWAY.into_response();
    }

    let range_hdr = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok());
    let has_range = range_hdr.is_some();

    let (start, end) = match parse_range_header(range_hdr, total_size) {
        Ok(r) => r,
        Err(_) => {
            return Response::builder()
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(header::CONTENT_RANGE, format!("bytes */{total_size}"))
                .body(Body::empty())
                .unwrap();
        }
    };

    let (actual_end, rx) = if is_thumb {
        match sess.stream_thumb(start, end, total_size).await {
            Ok(pair) => pair,
            Err(code) => return code.into_response(),
        }
    } else {
        (end, sess.stream_main(start, end, total_size))
    };

    let content_len = actual_end - start + 1;
    let is_partial = has_range || actual_end + 1 < total_size || start > 0;
    let status = if is_partial {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };

    let body_stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });

    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, content_len.to_string());

    if is_partial {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{actual_end}/{total_size}"),
        );
    }

    builder.body(Body::from_stream(body_stream)).unwrap()
}

struct CliArgs {
    port: u16,
    max_cache_mb: usize,
    idle_timeout_secs: u64,
}

fn parse_args() -> CliArgs {
    parse_args_from(std::env::args().skip(1))
}

fn parse_args_from<I>(it: I) -> CliArgs
where
    I: IntoIterator<Item = String>,
{
    let mut args = CliArgs {
        port: 17832,
        max_cache_mb: 512,
        idle_timeout_secs: 5,
    };
    let mut it = it.into_iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--port" => {
                if let Some(v) = it.next().and_then(|s| s.parse().ok()) {
                    args.port = v;
                }
            }
            "--max-cache-mb" => {
                if let Some(v) = it.next().and_then(|s| s.parse().ok()) {
                    args.max_cache_mb = v;
                }
            }
            "--idle-timeout-secs" => {
                if let Some(v) = it.next().and_then(|s| s.parse().ok()) {
                    args.idle_timeout_secs = v;
                }
            }
            _ => {}
        }
    }
    args
}

#[tokio::main]
async fn main() {
    let cli = parse_args();
    let addr = SocketAddr::from(([127, 0, 0, 1], cli.port));
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("mpv-stream-cache: failed to bind {addr}: {e}");
            std::process::exit(1);
        }
    };
    let actual_port = listener.local_addr().unwrap().port();
    let manager = Arc::new(SessionManager::new(
        cli.max_cache_mb.saturating_mul(1024 * 1024),
    ));
    let state = AppState {
        manager: Arc::clone(&manager),
        port: actual_port,
    };

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let mut shutdown_timeout_rx = shutdown_tx.subscribe();
    {
        let mgr = Arc::clone(&manager);
        let timeout = Duration::from_secs(cli.idle_timeout_secs);
        let stale_ttl = Duration::from_secs(cli.idle_timeout_secs.max(60) * 5);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            loop {
                interval.tick().await;
                mgr.reap_stale_sessions(stale_ttl);
                if cli.idle_timeout_secs > 0
                    && mgr.session_count() == 0
                    && mgr.idle_duration() >= timeout
                {
                    let _ = shutdown_tx.send(true);
                    break;
                }
            }
        });
    }

    let app = build_router(state);
    let server = axum::serve(listener, app).with_graceful_shutdown(async move {
        let _ = shutdown_rx.wait_for(|&v| v).await;
    });
    tokio::select! {
        _ = server => {}
        _ = async {
            let _ = shutdown_timeout_rx.wait_for(|&v| v).await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        } => {
            eprintln!("mpv-stream-cache: graceful shutdown timed out after 5s, forcing exit");
        }
    }
}

#[cfg(test)]
mod integration_tests {
    use super::*;
    use bytes::Bytes;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    /// Spawns a mock Emby 302 server -> signed CDN range server (12 MiB) and verifies:
    /// 1. 302 redirect is followed and cached.
    /// 2. Early disconnect after 8 KiB on Chunk 0 still completes & pins Chunk 0 (non-faststart MP4).
    /// 3. `role=main` reading middle chunk 5 populates shared ChunkCache.
    /// 4. `role=thumb` hits Chunk 0 & Chunk 5 with ZERO additional upstream requests.
    /// 5. `role=thumb` on uncached non-edge Chunk 6 returns 503 with ZERO additional upstream requests.
    #[tokio::test]
    async fn test_302_shared_cache_and_zero_upstream_thumb() {
        let total_len: usize = 12 * 1024 * 1024 + 12345; // ~12.01 MiB (chunks 4..7 are non-edge)
        let payload: Arc<Vec<u8>> = Arc::new(
            (0..total_len)
                .map(|i| ((i.wrapping_mul(31) ^ (i >> 8)) & 0xFF) as u8)
                .collect(),
        );
        let redirect_hits = Arc::new(AtomicUsize::new(0));
        let cdn_hits = Arc::new(AtomicUsize::new(0));

        // Mock upstream server with /emby/video (302) -> /cdn/file (Range 206)
        let r_hits = Arc::clone(&redirect_hits);
        let c_hits = Arc::clone(&cdn_hits);
        let data_ref = Arc::clone(&payload);

        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_port = upstream_listener.local_addr().unwrap().port();

        let upstream_app = Router::new()
            .route(
                "/emby/video",
                get(move || {
                    let r_hits = Arc::clone(&r_hits);
                    async move {
                        r_hits.fetch_add(1, Ordering::Relaxed);
                        Response::builder()
                            .status(StatusCode::FOUND)
                            .header(
                                header::LOCATION,
                                format!("http://127.0.0.1:{upstream_port}/cdn/file"),
                            )
                            .body(Body::empty())
                            .unwrap()
                    }
                }),
            )
            .route(
                "/cdn/file",
                get(move |headers: HeaderMap| {
                    let c_hits = Arc::clone(&c_hits);
                    let data = Arc::clone(&data_ref);
                    async move {
                        c_hits.fetch_add(1, Ordering::Relaxed);
                        let total = data.len() as u64;
                        let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
                        let (s, e) = parse_range_header(range, total).unwrap();
                        let slice = Bytes::copy_from_slice(&data[s as usize..=e as usize]);
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(header::CONTENT_TYPE, "video/mp4")
                            .header(header::ACCEPT_RANGES, "bytes")
                            .header(header::CONTENT_RANGE, format!("bytes {s}-{e}/{total}"))
                            .header(header::CONTENT_LENGTH, slice.len().to_string())
                            .body(Body::from(slice))
                            .unwrap()
                    }
                }),
            );

        tokio::spawn(async move {
            axum::serve(upstream_listener, upstream_app).await.unwrap();
        });

        // Start our stream cache proxy
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let manager = Arc::new(SessionManager::new(64 * 1024 * 1024));
        let proxy_app = build_router(AppState {
            manager: Arc::clone(&manager),
            port: proxy_port,
        });
        tokio::spawn(async move {
            axum::serve(proxy_listener, proxy_app).await.unwrap();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();

        // 1. Register session (explicitly disable proxy for localhost test)
        let reg_body = serde_json::json!({
            "url": format!("http://127.0.0.1:{upstream_port}/emby/video"),
            "upstream_proxy": "none",
            "thumb_policy": "cache_only"
        })
        .to_string();
        let reg_bytes = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(reg_body)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let reg: serde_json::Value = serde_json::from_slice(&reg_bytes).unwrap();

        let main_url = reg["main_url"].as_str().unwrap();
        let thumb_url = reg["thumb_url"].as_str().unwrap();
        let sid = reg["sid"].as_u64().unwrap();

        // 2a. Simulate mpv opening non-faststart MP4: reads only first 8 KiB then disconnects/seeks
        let head_resp = client
            .get(main_url)
            .header(header::RANGE, "bytes=0-8191")
            .send()
            .await
            .unwrap();
        assert_eq!(head_resp.status(), StatusCode::PARTIAL_CONTENT);
        let head_bytes = head_resp.bytes().await.unwrap();
        assert_eq!(head_bytes.len(), 8192);
        assert_eq!(&head_bytes[..], &payload[0..8192]);

        // 2b. Main player seeks to Chunk 5 (5 MiB .. 6.5 MiB)
        let c5_start = 5 * 1024 * 1024;
        let c5_end = c5_start + 1024 * 1024 - 1;
        let main_resp = client
            .get(main_url)
            .header(header::RANGE, format!("bytes={c5_start}-{c5_end}"))
            .send()
            .await
            .unwrap();
        assert_eq!(main_resp.status(), StatusCode::PARTIAL_CONTENT);
        let main_bytes = main_resp.bytes().await.unwrap();
        assert_eq!(main_bytes.len(), 1024 * 1024);
        assert_eq!(&main_bytes[..], &payload[c5_start..=c5_end]);

        let cdn_after_main = cdn_hits.load(Ordering::Relaxed);
        assert!(cdn_after_main >= 2);
        let redir_after_main = redirect_hits.load(Ordering::Relaxed);
        // 302 should only be hit ONCE (during metadata probe), then cached!
        assert_eq!(redir_after_main, 1);

        // 3a. Thumb reads Chunk 0 (edge chunk; even if main only read 8KiB, thumb opens cleanly)
        let thumb_head = client
            .get(thumb_url)
            .header(header::RANGE, "bytes=0-8191")
            .send()
            .await
            .unwrap();
        assert_eq!(thumb_head.status(), StatusCode::PARTIAL_CONTENT);
        let thumb_head_bytes = thumb_head.bytes().await.unwrap();
        assert_eq!(&thumb_head_bytes[..], &payload[0..8192]);

        // 3b. Thumb reads from Chunk 5 (cached non-edge body) -> 206 & ZERO upstream hits
        let cdn_before_body_thumb = cdn_hits.load(Ordering::Relaxed);
        let thumb_resp = client
            .get(thumb_url)
            .header(header::RANGE, format!("bytes={}-", c5_start + 512000))
            .send()
            .await
            .unwrap();
        assert_eq!(thumb_resp.status(), StatusCode::PARTIAL_CONTENT);
        let thumb_bytes = thumb_resp.bytes().await.unwrap();
        assert_eq!(thumb_bytes.len(), 1024 * 1024 - 512000);
        assert_eq!(&thumb_bytes[..], &payload[c5_start + 512000..c5_start + 1024 * 1024]);
        assert_eq!(cdn_hits.load(Ordering::Relaxed), cdn_before_body_thumb);
        assert_eq!(redirect_hits.load(Ordering::Relaxed), redir_after_main);

        // 4. Thumb reads from Chunk 6 (uncached non-edge body) -> 503 & ZERO upstream hits
        let c6_start = 6 * 1024 * 1024 + 1000;
        let uncached_resp = client
            .get(thumb_url)
            .header(header::RANGE, format!("bytes={c6_start}-"))
            .send()
            .await
            .unwrap();
        assert_eq!(uncached_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(cdn_hits.load(Ordering::Relaxed), cdn_before_body_thumb);

        // 5. Unregister cleans up session and cache
        let del = client
            .delete(format!("http://127.0.0.1:{proxy_port}/api/unregister/{sid}"))
            .send()
            .await
            .unwrap();
        assert_eq!(del.status(), StatusCode::NO_CONTENT);
        assert_eq!(manager.cache.stats().0, 0);
    }

    /// Contract tests for R03 (`POST /api/session/{sid}/policy` hot-switch + 404/422)
    /// and R04 (`GET /api/health` backward-compatible + new on_demand telemetry fields).
    #[tokio::test]
    async fn test_r03_r04_policy_hot_switch_and_health_schema() {
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let manager = Arc::new(SessionManager::new(16 * 1024 * 1024));
        let proxy_app = build_router(AppState {
            manager: Arc::clone(&manager),
            port: proxy_port,
        });
        tokio::spawn(async move {
            axum::serve(proxy_listener, proxy_app).await.unwrap();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();

        // Register session with default policy (cache_only)
        let reg_bytes = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(
                serde_json::json!({
                    "url": "http://127.0.0.1:9/dummy.mp4",
                    "upstream_proxy": "none"
                })
                .to_string(),
            )
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let reg: serde_json::Value = serde_json::from_slice(&reg_bytes).unwrap();
        let sid = reg["sid"].as_u64().unwrap();

        // [R03] Valid hot-switch to on_demand -> 200 OK
        let resp_on = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid}/policy"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(r#"{"thumb_policy":"on_demand"}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(resp_on.status(), StatusCode::OK);
        let body_on: serde_json::Value =
            serde_json::from_slice(&resp_on.bytes().await.unwrap()).unwrap();
        assert_eq!(body_on["sid"].as_u64(), Some(sid));
        assert_eq!(body_on["thumb_policy"].as_str(), Some("on_demand"));
        assert_eq!(manager.get(sid).unwrap().thumb_policy(), ThumbPolicy::OnDemand);

        // [R03] Valid hot-switch back to cache_only -> 200 OK
        let resp_off = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid}/policy"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(r#"{"thumb_policy":"cache_only"}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(resp_off.status(), StatusCode::OK);
        let body_off: serde_json::Value =
            serde_json::from_slice(&resp_off.bytes().await.unwrap()).unwrap();
        assert_eq!(body_off["sid"].as_u64(), Some(sid));
        assert_eq!(body_off["thumb_policy"].as_str(), Some("cache_only"));
        assert_eq!(manager.get(sid).unwrap().thumb_policy(), ThumbPolicy::CacheOnly);

        // [R03] Non-existent session -> 404 Not Found
        let resp_404 = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/999999/policy"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(r#"{"thumb_policy":"on_demand"}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(resp_404.status(), StatusCode::NOT_FOUND);

        // [R03] Invalid enum value -> 422 Unprocessable Entity (or 400 Bad Request)
        let resp_invalid = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid}/policy"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(r#"{"thumb_policy":"invalid_mode"}"#)
            .send()
            .await
            .unwrap();
        assert!(
            resp_invalid.status() == StatusCode::UNPROCESSABLE_ENTITY
                || resp_invalid.status() == StatusCode::BAD_REQUEST,
            "expected 400 or 422, got {}",
            resp_invalid.status()
        );

        // [R04] GET /api/health keeps all legacy fields and exposes new on_demand fields
        let health_bytes = client
            .get(format!("http://127.0.0.1:{proxy_port}/api/health"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let health: serde_json::Value = serde_json::from_slice(&health_bytes).unwrap();
        assert_eq!(health["status"].as_str(), Some("ok"));
        assert_eq!(health["sessions"].as_u64(), Some(1));
        assert!(health["cache_bytes"].is_u64());
        assert!(health["max_cache_bytes"].is_u64());
        assert!(health["cached_chunks"].is_u64());
        assert!(health["thumb_hits"].is_u64());
        assert!(health["thumb_misses"].is_u64());
        assert!(health["upstream_requests"].is_u64());
        assert_eq!(health["thumb_on_demand_fetches"].as_u64(), Some(0));
        assert_eq!(health["thumb_on_demand_canceled"].as_u64(), Some(0));
    }

    /// Contract test for R13 & R15:
    /// In `OnDemand` mode with a slow upstream, issuing 2 concurrent uncached `role=thumb`
    /// requests cancels the first in-flight request (returns 503, increments
    /// `thumb_on_demand_canceled >= 1`, and does NOT cache partial bytes of the canceled chunk),
    /// while the second request succeeds with 206.
    #[tokio::test]
    async fn test_r13_on_demand_single_concurrency_preempt_cancel() {
        let total_len: usize = 12 * 1024 * 1024;
        let payload: Arc<Vec<u8>> = Arc::new(
            (0..total_len)
                .map(|i| ((i.wrapping_mul(17) ^ (i >> 7)) & 0xFF) as u8)
                .collect(),
        );
        let first_req_started = Arc::new(Notify::new());

        let data_ref = Arc::clone(&payload);
        let started_ref = Arc::clone(&first_req_started);
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_port = upstream_listener.local_addr().unwrap().port();

        let upstream_app = Router::new().route(
            "/slow.mp4",
            get(move |headers: HeaderMap| {
                let data = Arc::clone(&data_ref);
                let started = Arc::clone(&started_ref);
                async move {
                    let total = data.len() as u64;
                    let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
                    let (s, e) = parse_range_header(range, total).unwrap();
                    let len = (e - s + 1) as usize;

                    // Chunk 5 (5 MiB) streams slowly in 64 KiB pieces so req2 can preempt it
                    if s == 5 * 1024 * 1024 {
                        started.notify_one();
                        let slice = Bytes::copy_from_slice(&data[s as usize..=e as usize]);
                        let stream = futures_util::stream::unfold(
                            (slice, 0usize),
                            |(buf, pos)| async move {
                                if pos >= buf.len() {
                                    return None;
                                }
                                tokio::time::sleep(Duration::from_millis(30)).await;
                                let next_end = (pos + 64 * 1024).min(buf.len());
                                let out = buf.slice(pos..next_end);
                                Some((Ok::<Bytes, std::io::Error>(out), (buf, next_end)))
                            },
                        );
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(header::CONTENT_TYPE, "video/mp4")
                            .header(header::ACCEPT_RANGES, "bytes")
                            .header(header::CONTENT_RANGE, format!("bytes {s}-{e}/{total}"))
                            .header(header::CONTENT_LENGTH, len.to_string())
                            .body(Body::from_stream(stream))
                            .unwrap()
                    } else {
                        let slice = Bytes::copy_from_slice(&data[s as usize..=e as usize]);
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(header::CONTENT_TYPE, "video/mp4")
                            .header(header::ACCEPT_RANGES, "bytes")
                            .header(header::CONTENT_RANGE, format!("bytes {s}-{e}/{total}"))
                            .header(header::CONTENT_LENGTH, slice.len().to_string())
                            .body(Body::from(slice))
                            .unwrap()
                    }
                }
            }),
        );
        tokio::spawn(async move {
            axum::serve(upstream_listener, upstream_app).await.unwrap();
        });

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let manager = Arc::new(SessionManager::new(64 * 1024 * 1024));
        let proxy_app = build_router(AppState {
            manager: Arc::clone(&manager),
            port: proxy_port,
        });
        tokio::spawn(async move {
            axum::serve(proxy_listener, proxy_app).await.unwrap();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let reg_bytes = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(
                serde_json::json!({
                    "url": format!("http://127.0.0.1:{upstream_port}/slow.mp4"),
                    "upstream_proxy": "none",
                    "thumb_policy": "on_demand"
                })
                .to_string(),
            )
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let reg: serde_json::Value = serde_json::from_slice(&reg_bytes).unwrap();
        let sid = reg["sid"].as_u64().unwrap();
        let thumb_url = reg["thumb_url"].as_str().unwrap().to_string();

        // Prime metadata via HEAD
        let head = client.head(&thumb_url).send().await.unwrap();
        assert_eq!(head.status(), StatusCode::OK);

        // [R13] Fire request 1 for slow uncached chunk 5
        let c1 = client.clone();
        let u1 = thumb_url.clone();
        let req1 = tokio::spawn(async move {
            c1.get(&u1)
                .header(header::RANGE, format!("bytes={}-", 5 * 1024 * 1024))
                .send()
                .await
                .unwrap()
        });

        // Wait until upstream has started streaming chunk 5, then give it one 64KiB piece
        first_req_started.notified().await;
        tokio::time::sleep(Duration::from_millis(50)).await;

        // [R13] Fire request 2 for uncached chunk 7 -> must preempt & cancel request 1
        let c7_start = 7 * 1024 * 1024;
        let resp2 = client
            .get(&thumb_url)
            .header(header::RANGE, format!("bytes={c7_start}-"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp2.status(), StatusCode::PARTIAL_CONTENT);
        let body2 = resp2.bytes().await.unwrap();
        assert_eq!(body2.len(), 2 * 1024 * 1024);
        assert_eq!(&body2[..], &payload[c7_start..c7_start + 2 * 1024 * 1024]);

        let resp1 = req1.await.unwrap();
        assert_eq!(resp1.status(), StatusCode::SERVICE_UNAVAILABLE);

        // [R15] Partial canceled bytes of chunk 5 must NOT be written into shared cache
        assert!(manager.cache.get(sid, 5).is_none());

        // [R04][R13] Health endpoint reflects cancellation and fetches
        let health_bytes = client
            .get(format!("http://127.0.0.1:{proxy_port}/api/health"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let health: serde_json::Value = serde_json::from_slice(&health_bytes).unwrap();
        assert!(
            health["thumb_on_demand_canceled"].as_u64().unwrap() >= 1,
            "expected thumb_on_demand_canceled >= 1, got {}",
            health["thumb_on_demand_canceled"]
        );
        assert!(health["thumb_on_demand_fetches"].as_u64().unwrap() >= 2);
    }

    /// Contract test for R14 & R15:
    /// 1. Open Range `bytes=5MiB-` in `OnDemand` mode requests strictly `<= 2 MiB` from upstream
    ///    and returns exact `Content-Range` & `Content-Length`.
    /// 2. Even when upstream ignores `Range` and replies `200 OK` with a 6 MiB body, proxy caps
    ///    read/cache/response strictly at `<= 2 MiB` and drops the upstream stream immediately.
    /// 3. Switching back to `CacheOnly` guarantees 0 upstream requests on uncached non-edge chunks.
    #[tokio::test]
    async fn test_r14_r15_on_demand_strict_2mib_cap_and_200_ok_truncation() {
        let total_len: usize = 12 * 1024 * 1024;
        let payload: Arc<Vec<u8>> = Arc::new(
            (0..total_len)
                .map(|i| ((i.wrapping_mul(29) ^ (i >> 6)) & 0xFF) as u8)
                .collect(),
        );
        let recorded_ranges: Arc<std::sync::Mutex<Vec<(u64, u64)>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let ok200_bytes_sent = Arc::new(AtomicUsize::new(0));

        let data_range = Arc::clone(&payload);
        let ranges_ref = Arc::clone(&recorded_ranges);
        let data_200 = Arc::clone(&payload);
        let sent_200 = Arc::clone(&ok200_bytes_sent);

        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_port = upstream_listener.local_addr().unwrap().port();

        let upstream_app = Router::new()
            .route(
                "/range.mp4",
                get(move |headers: HeaderMap| {
                    let data = Arc::clone(&data_range);
                    let ranges = Arc::clone(&ranges_ref);
                    async move {
                        let total = data.len() as u64;
                        let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
                        let (s, e) = parse_range_header(range, total).unwrap();
                        ranges.lock().unwrap().push((s, e));
                        let slice = Bytes::copy_from_slice(&data[s as usize..=e as usize]);
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(header::CONTENT_TYPE, "video/mp4")
                            .header(header::ACCEPT_RANGES, "bytes")
                            .header(header::CONTENT_RANGE, format!("bytes {s}-{e}/{total}"))
                            .header(header::CONTENT_LENGTH, slice.len().to_string())
                            .body(Body::from(slice))
                            .unwrap()
                    }
                }),
            )
            .route(
                "/ignore_range_200.mp4",
                get(move || {
                    let data = Arc::clone(&data_200);
                    let sent = Arc::clone(&sent_200);
                    async move {
                        // Ignore Range and stream 6 MiB with 200 OK
                        let full_len = 6 * 1024 * 1024usize;
                        let buf = Bytes::copy_from_slice(&data[..full_len]);
                        let stream = futures_util::stream::unfold(
                            (buf, 0usize, sent),
                            |(buf, pos, sent)| async move {
                                if pos >= buf.len() {
                                    return None;
                                }
                                if pos > 0 {
                                    tokio::time::sleep(Duration::from_millis(5)).await;
                                }
                                let next_end = (pos + 256 * 1024).min(buf.len());
                                sent.fetch_add(next_end - pos, Ordering::Relaxed);
                                let out = buf.slice(pos..next_end);
                                Some((Ok::<Bytes, std::io::Error>(out), (buf, next_end, sent)))
                            },
                        );
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "video/mp4")
                            .header(header::CONTENT_LENGTH, full_len.to_string())
                            .body(Body::from_stream(stream))
                            .unwrap()
                    }
                }),
            );
        tokio::spawn(async move {
            axum::serve(upstream_listener, upstream_app).await.unwrap();
        });

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let manager = Arc::new(SessionManager::new(64 * 1024 * 1024));
        let proxy_app = build_router(AppState {
            manager: Arc::clone(&manager),
            port: proxy_port,
        });
        tokio::spawn(async move {
            axum::serve(proxy_listener, proxy_app).await.unwrap();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();

        // --- Part 1: Open Range bytes=5MiB- strictly capped at 2 MiB ---
        let reg1: serde_json::Value = serde_json::from_slice(
            &client
                .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(
                    serde_json::json!({
                        "url": format!("http://127.0.0.1:{upstream_port}/range.mp4"),
                        "upstream_proxy": "none",
                        "thumb_policy": "on_demand"
                    })
                    .to_string(),
                )
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
        )
        .unwrap();
        let sid1 = reg1["sid"].as_u64().unwrap();
        let thumb_url1 = reg1["thumb_url"].as_str().unwrap();

        let start_5m = 5 * 1024 * 1024u64;
        let expected_end = 7 * 1024 * 1024u64 - 1;
        let resp = client
            .get(thumb_url1)
            .header(header::RANGE, format!("bytes={start_5m}-"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok()),
            Some(format!("bytes {start_5m}-{expected_end}/{total_len}").as_str())
        );
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok()),
            Some((2 * 1024 * 1024).to_string().as_str())
        );
        let body = resp.bytes().await.unwrap();
        assert_eq!(body.len(), 2 * 1024 * 1024);
        assert_eq!(&body[..], &payload[start_5m as usize..(expected_end as usize + 1)]);

        // [R14][R15] Upstream request for chunk 5..6 must be strictly <= 2 MiB
        {
            let ranges = recorded_ranges.lock().unwrap();
            let on_demand_req = ranges
                .iter()
                .find(|(s, _)| *s == start_5m)
                .expect("expected upstream range starting at 5 MiB");
            assert_eq!(*on_demand_req, (start_5m, expected_end));
            assert!(on_demand_req.1 - on_demand_req.0 + 1 <= 2 * 1024 * 1024);
        }
        assert!(manager.cache.get(sid1, 5).is_some());
        assert!(manager.cache.get(sid1, 6).is_some());
        assert!(manager.cache.get(sid1, 7).is_none());

        // [R03][R15] Hot-switch back to cache_only -> uncached non-edge chunk 7 returns 503 with 0 upstream requests
        let switch_resp = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid1}/policy"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(r#"{"thumb_policy":"cache_only"}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(switch_resp.status(), StatusCode::OK);
        let ranges_before = recorded_ranges.lock().unwrap().len();
        let resp_c7 = client
            .get(thumb_url1)
            .header(header::RANGE, format!("bytes={}-", 7 * 1024 * 1024))
            .send()
            .await
            .unwrap();
        assert_eq!(resp_c7.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(recorded_ranges.lock().unwrap().len(), ranges_before);

        // --- Part 2: Upstream ignores Range and returns 200 OK (6 MiB) -> truncated strictly <= 2 MiB ---
        let reg2: serde_json::Value = serde_json::from_slice(
            &client
                .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(
                    serde_json::json!({
                        "url": format!("http://127.0.0.1:{upstream_port}/ignore_range_200.mp4"),
                        "upstream_proxy": "none",
                        "thumb_policy": "on_demand"
                    })
                    .to_string(),
                )
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
        )
        .unwrap();
        let sid2 = reg2["sid"].as_u64().unwrap();
        let thumb_url2 = reg2["thumb_url"].as_str().unwrap();

        let resp_200 = client
            .get(thumb_url2)
            .header(header::RANGE, "bytes=0-")
            .send()
            .await
            .unwrap();
        assert_eq!(resp_200.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            resp_200
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok()),
            Some("bytes 0-2097151/6291456")
        );
        let body_200 = resp_200.bytes().await.unwrap();
        assert_eq!(body_200.len(), 2 * 1024 * 1024);
        assert_eq!(&body_200[..], &payload[0..2 * 1024 * 1024]);
        // Only chunks 0 & 1 cached, chunk 2 was NOT cached
        assert!(manager.cache.get(sid2, 0).is_some());
        assert!(manager.cache.get(sid2, 1).is_some());
        assert!(manager.cache.get(sid2, 2).is_none());

        // [R14][R15] On-demand request at non-zero offset against 200 OK upstream is rejected without polluting cache
        let resp_200_mid = client
            .get(thumb_url2)
            .header(header::RANGE, format!("bytes={}-", 4 * 1024 * 1024))
            .send()
            .await
            .unwrap();
        assert_eq!(resp_200_mid.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(manager.cache.get(sid2, 4).is_none());

        // [R14][R15] Verify 200 OK upstream stream was dropped early rather than streaming the full 6 MiB
        assert!(
            ok200_bytes_sent.load(Ordering::Relaxed) < 4 * 1024 * 1024,
            "200 OK upstream was not truncated early: sent {} bytes",
            ok200_bytes_sent.load(Ordering::Relaxed)
        );

        // [R13] Serial non-concurrent on_demand completion must NOT falsely increment thumb_on_demand_canceled
        let _ = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid1}/policy"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(r#"{"thumb_policy":"on_demand"}"#)
            .send()
            .await
            .unwrap();
        let canceled_before_serial = manager.aggregate_stats().4;
        let serial_resp = client
            .get(thumb_url1)
            .header(header::RANGE, format!("bytes={}-", 7 * 1024 * 1024))
            .send()
            .await
            .unwrap();
        assert_eq!(serial_resp.status(), StatusCode::PARTIAL_CONTENT);
        let _ = serial_resp.bytes().await.unwrap();
        assert_eq!(
            manager.aggregate_stats().4,
            canceled_before_serial,
            "serial completed on_demand request must not increment thumb_on_demand_canceled"
        );
    }

    #[tokio::test]
    async fn test_r07_r08_r09_r23_disk_failure_passthrough_and_defaults() {
        // R09: CLI defaults and explicit flag overrides + 1s sweep interval
        let def = parse_args_from(Vec::<String>::new());
        assert_eq!(def.port, 17832);
        assert_eq!(def.max_cache_mb, 512);
        assert_eq!(def.idle_timeout_secs, 5);
        let custom = parse_args_from(vec![
            "--port".into(),
            "19000".into(),
            "--max-cache-mb".into(),
            "256".into(),
            "--idle-timeout-secs".into(),
            "12".into(),
        ]);
        assert_eq!(custom.port, 19000);
        assert_eq!(custom.max_cache_mb, 256);
        assert_eq!(custom.idle_timeout_secs, 12);
        let main_prod = include_str!("main.rs")
            .split("#[cfg(test)]")
            .next()
            .unwrap();
        assert!(main_prod.contains("tokio::time::interval(Duration::from_secs(1))"));

        // R10: Exact allowlist check on Cargo.toml dependencies (zero new third-party crates)
        let cargo_toml = include_str!("../Cargo.toml");
        let mut deps: Vec<&str> = Vec::new();
        let mut in_deps = false;
        for line in cargo_toml.lines() {
            let t = line.trim();
            if t.starts_with('[') {
                in_deps = t == "[dependencies]" || t.ends_with(".dependencies]");
            } else if in_deps && !t.is_empty() && !t.starts_with('#') {
                if let Some((k, _)) = t.split_once('=') {
                    deps.push(k.trim());
                }
            }
        }
        deps.sort_unstable();
        assert_eq!(
            deps,
            vec![
                "axum",
                "bytes",
                "futures-util",
                "libc",
                "reqwest",
                "serde",
                "serde_json",
                "tokio",
                "winreg"
            ],
            "R10 violation: Cargo.toml dependencies must match exact baseline allowlist"
        );

        // R08: Static check that non-test cache.rs and session.rs have zero .lock().unwrap() / .read().unwrap() / .write().unwrap()
        for (name, src) in [
            ("cache.rs", include_str!("cache.rs")),
            ("session.rs", include_str!("session.rs")),
        ] {
            let prod_part = src.split("#[cfg(test)]").next().unwrap_or(src);
            for pat in [".lock().unwrap()", ".read().unwrap()", ".write().unwrap()"] {
                assert!(
                    !prod_part.contains(pat),
                    "R08 violation: found {pat} in production section of {name}"
                );
            }
        }

        // Prepare a 10 MiB upstream file
        let total_size: usize = 10 * 1024 * 1024;
        let payload = Arc::new(
            (0..total_size)
                .map(|i| ((i / (1024 * 1024)) as u8).wrapping_mul(17).wrapping_add((i % 251) as u8))
                .collect::<Vec<u8>>(),
        );
        let upstream_hits = Arc::new(AtomicUsize::new(0));
        let up_payload = Arc::clone(&payload);
        let up_hits = Arc::clone(&upstream_hits);

        let upstream_app = Router::new().route(
            "/video.mp4",
            get(move |headers: HeaderMap| {
                let data = Arc::clone(&up_payload);
                let hits = Arc::clone(&up_hits);
                async move {
                    hits.fetch_add(1, Ordering::Relaxed);
                    let range_hdr = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
                    let (start, end) = parse_range_header(range_hdr, data.len() as u64).unwrap();
                    let slice = data[start as usize..=end as usize].to_vec();
                    Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_TYPE, "video/mp4")
                        .header(header::ACCEPT_RANGES, "bytes")
                        .header(header::CONTENT_LENGTH, slice.len().to_string())
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{}", data.len()),
                        )
                        .body(Body::from(slice))
                        .unwrap()
                }
            }),
        );

        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_port = up_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(up_listener, upstream_app).await.unwrap();
        });

        let manager = Arc::new(SessionManager::new(4 * 1024 * 1024));
        // Inject write error (simulating ENOSPC / disk failure)
        manager.cache.set_inject_write_error(true);

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let state = AppState {
            manager: Arc::clone(&manager),
            port: proxy_port,
        };
        tokio::spawn(async move {
            axum::serve(proxy_listener, build_router(state)).await.unwrap();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let reg_body = serde_json::json!({
            "url": format!("http://127.0.0.1:{up_port}/video.mp4"),
            "upstream_proxy": "none",
            "thumb_policy": "cache_only"
        });
        let reg_text = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(reg_body.to_string())
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let reg_resp: serde_json::Value = serde_json::from_str(&reg_text).unwrap();
        let main_url = reg_resp["main_url"].as_str().unwrap();
        let thumb_url = reg_resp["thumb_url"].as_str().unwrap();

        // R07 + R23: main stream must succeed with exact bytes even when disk write fails
        let main_resp = client
            .get(main_url)
            .header(header::RANGE, format!("bytes={}-{}", 5 * 1024 * 1024, 6 * 1024 * 1024 - 1))
            .send()
            .await
            .unwrap();
        assert_eq!(main_resp.status(), StatusCode::PARTIAL_CONTENT);
        let got = main_resp.bytes().await.unwrap();
        assert_eq!(got.as_ref(), &payload[5 * 1024 * 1024..6 * 1024 * 1024]);
        assert!(manager.cache.is_degraded());

        // R23: in cache_only mode, non-edge thumb request must return 503 with ZERO upstream calls
        let hits_before_thumb = upstream_hits.load(Ordering::Relaxed);
        let thumb_resp = client
            .get(thumb_url)
            .header(header::RANGE, format!("bytes={}-{}", 5 * 1024 * 1024, 5 * 1024 * 1024 + 4095))
            .send()
            .await
            .unwrap();
        assert_eq!(thumb_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            upstream_hits.load(Ordering::Relaxed),
            hits_before_thumb,
            "cache_only thumb miss must never hit upstream"
        );

        // R08: verify unregister and SessionManager poison recovery
        let sid = reg_resp["sid"].as_u64().unwrap();
        let del = client
            .delete(format!("http://127.0.0.1:{proxy_port}/api/unregister/{sid}"))
            .send()
            .await
            .unwrap();
        assert_eq!(del.status(), StatusCode::NO_CONTENT);
        assert_eq!(manager.session_count(), 0);

        let mgr_poison = Arc::clone(&manager);
        let _ = std::thread::spawn(move || {
            let _g = mgr_poison.last_activity.lock().unwrap();
            panic!("poison last_activity");
        })
        .join();
        assert!(manager.last_activity.is_poisoned());
        let _ = manager.idle_duration();
        manager.touch();
    }

    #[tokio::test]
    async fn test_r25_stream_main_excess_upstream_bytes_breaks_without_loop() {
        // Upstream reports total_size = 1 MiB on probe, but returns 2 MiB body on 200 OK
        let probe_size = 1024 * 1024usize;
        let excess_body = Arc::new(vec![0xABu8; 2 * 1024 * 1024]);
        let req_count = Arc::new(AtomicUsize::new(0));
        let body_clone = Arc::clone(&excess_body);
        let cnt_clone = Arc::clone(&req_count);

        let upstream_app = Router::new().route(
            "/excess.mp4",
            get(move || {
                let data = Arc::clone(&body_clone);
                let cnt = Arc::clone(&cnt_clone);
                async move {
                    let n = cnt.fetch_add(1, Ordering::Relaxed);
                    if n == 0 {
                        // Probe: report Content-Range total_size = 1 MiB
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(header::CONTENT_TYPE, "video/mp4")
                            .header(header::CONTENT_LENGTH, "1")
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes 0-0/{probe_size}"),
                            )
                            .body(Body::from(vec![0xABu8]))
                            .unwrap()
                    } else {
                        // Misbehaving upstream returns 200 OK with 2 MiB (> total_size)
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "video/mp4")
                            .body(Body::from(data.as_ref().clone()))
                            .unwrap()
                    }
                }
            }),
        );

        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_port = up_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(up_listener, upstream_app).await.unwrap();
        });

        let manager = Arc::new(SessionManager::new(4 * 1024 * 1024));
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let state = AppState {
            manager: Arc::clone(&manager),
            port: proxy_port,
        };
        tokio::spawn(async move {
            axum::serve(proxy_listener, build_router(state)).await.unwrap();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let reg_body = serde_json::json!({
            "url": format!("http://127.0.0.1:{up_port}/excess.mp4"),
            "upstream_proxy": "none"
        });
        let reg_text = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(reg_body.to_string())
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let reg_resp: serde_json::Value = serde_json::from_str(&reg_text).unwrap();
        let main_url = reg_resp["main_url"].as_str().unwrap();

        // Must complete cleanly within 3s without infinite loop on expected_chunk_len == 0
        let res = tokio::time::timeout(Duration::from_secs(3), async {
            let resp = client.get(main_url).send().await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            resp.bytes().await.unwrap()
        })
        .await
        .expect("R25: stream_main hung on excess upstream bytes");
        assert_eq!(res.len(), probe_size);
    }

    #[tokio::test]
    async fn test_heartbeat_keeps_session_alive_and_returns_404_when_missing() {
        let manager = Arc::new(SessionManager::new(4 * 1024 * 1024));
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let state = AppState {
            manager: Arc::clone(&manager),
            port: proxy_port,
        };
        tokio::spawn(async move {
            axum::serve(proxy_listener, build_router(state)).await.unwrap();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();

        // Non-existent session heartbeat must return 404
        let missing = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/99999/heartbeat"))
            .send()
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);

        // Register two sessions: s1 receives heartbeat, s2 does not
        let register = |url: &str| {
            let client = client.clone();
            let url = url.to_string();
            async move {
                let body = serde_json::json!({
                    "url": url,
                    "upstream_proxy": "none"
                });
                let text = client
                    .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(body.to_string())
                    .send()
                    .await
                    .unwrap()
                    .text()
                    .await
                    .unwrap();
                let v: serde_json::Value = serde_json::from_str(&text).unwrap();
                v["sid"].as_u64().unwrap()
            }
        };

        let sid1 = register("http://127.0.0.1:9/video1.mp4").await;
        let sid2 = register("http://127.0.0.1:9/video2.mp4").await;

        tokio::time::sleep(Duration::from_millis(80)).await;

        // Heartbeat sid1 refreshes its last_activity
        let hb = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid1}/heartbeat"))
            .send()
            .await
            .unwrap();
        assert_eq!(hb.status(), StatusCode::NO_CONTENT);

        // Reap with TTL = 60ms: sid2 (>=80ms idle) must be reaped, sid1 (just heartbeated) must survive
        let reaped = manager.reap_stale_sessions(Duration::from_millis(60));
        assert_eq!(reaped, 1);
        assert_eq!(manager.session_count(), 1);

        // sid1 still returns 204, sid2 now returns 404
        let hb1 = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid1}/heartbeat"))
            .send()
            .await
            .unwrap();
        assert_eq!(hb1.status(), StatusCode::NO_CONTENT);

        let hb2 = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid2}/heartbeat"))
            .send()
            .await
            .unwrap();
        assert_eq!(hb2.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_cache_only_thumb_survives_upstream_outage() {
        use std::sync::atomic::AtomicBool;

        let total_size = 1024 * 1024usize;
        let payload = Arc::new((0..total_size).map(|i| (i % 251) as u8).collect::<Vec<u8>>());
        let outage = Arc::new(AtomicBool::new(false));
        let payload_clone = Arc::clone(&payload);
        let outage_clone = Arc::clone(&outage);

        let upstream_app = Router::new().route(
            "/movie.mp4",
            get(move |headers: HeaderMap| {
                let data = Arc::clone(&payload_clone);
                let down = Arc::clone(&outage_clone);
                async move {
                    if down.load(Ordering::Relaxed) {
                        return StatusCode::BAD_GATEWAY.into_response();
                    }
                    let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
                    let (start, end) = cache::parse_range_header(range, data.len() as u64).unwrap();
                    let slice = data[start as usize..=end as usize].to_vec();
                    Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_TYPE, "video/mp4")
                        .header(header::CONTENT_LENGTH, slice.len().to_string())
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{}", data.len()),
                        )
                        .body(Body::from(slice))
                        .unwrap()
                }
            }),
        );

        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_port = up_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(up_listener, upstream_app).await.unwrap();
        });

        let manager = Arc::new(SessionManager::new(4 * 1024 * 1024));
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let state = AppState {
            manager: Arc::clone(&manager),
            port: proxy_port,
        };
        tokio::spawn(async move {
            axum::serve(proxy_listener, build_router(state)).await.unwrap();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let reg_body = serde_json::json!({
            "url": format!("http://127.0.0.1:{up_port}/movie.mp4"),
            "upstream_proxy": "none",
            "thumb_policy": "cache_only"
        });
        let reg_text = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(reg_body.to_string())
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let reg_resp: serde_json::Value = serde_json::from_str(&reg_text).unwrap();
        let main_url = reg_resp["main_url"].as_str().unwrap();
        let thumb_url = reg_resp["thumb_url"].as_str().unwrap();

        // Main stream downloads and caches the entire 1 MiB chunk
        let main_resp = client
            .get(main_url)
            .header(header::RANGE, format!("bytes=0-{}", total_size - 1))
            .send()
            .await
            .unwrap();
        assert_eq!(main_resp.status(), StatusCode::PARTIAL_CONTENT);
        let main_bytes = main_resp.bytes().await.unwrap();
        assert_eq!(main_bytes.len(), total_size);

        // Simulate upstream network outage
        outage.store(true, Ordering::Relaxed);

        // Cached chunk must still be served to thumbfast with 206 even during upstream outage
        let thumb_resp = client
            .get(thumb_url)
            .header(header::RANGE, "bytes=1024-8191")
            .send()
            .await
            .unwrap();
        assert_eq!(thumb_resp.status(), StatusCode::PARTIAL_CONTENT);
        let thumb_bytes = thumb_resp.bytes().await.unwrap();
        assert_eq!(thumb_bytes.as_ref(), &payload[1024..=8191]);
    }

    #[tokio::test]
    async fn test_prefetch_caches_head_and_tail_and_cancels_on_unregister() {
        use std::sync::atomic::AtomicUsize;

        let total_size = 6 * 1024 * 1024usize; // 6 MiB = 6 chunks (0..=5)
        let payload = Arc::new((0..total_size).map(|i| ((i * 31) % 251) as u8).collect::<Vec<u8>>());
        let upstream_hits = Arc::new(AtomicUsize::new(0));
        let slow_hits = Arc::new(AtomicUsize::new(0));

        let payload_fast = Arc::clone(&payload);
        let hits_fast = Arc::clone(&upstream_hits);
        let payload_slow = Arc::clone(&payload);
        let hits_slow = Arc::clone(&slow_hits);

        let upstream_app = Router::new()
            .route(
                "/emby/ep2",
                get(|| async {
                    Response::builder()
                        .status(StatusCode::FOUND)
                        .header(header::LOCATION, "/cdn/ep2.mkv")
                        .body(Body::empty())
                        .unwrap()
                }),
            )
            .route(
                "/cdn/ep2.mkv",
                get(move |headers: HeaderMap| {
                    let data = Arc::clone(&payload_fast);
                    let hits = Arc::clone(&hits_fast);
                    async move {
                        hits.fetch_add(1, Ordering::Relaxed);
                        let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
                        let (start, end) =
                            cache::parse_range_header(range, data.len() as u64).unwrap();
                        let slice = data[start as usize..=end as usize].to_vec();
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(header::CONTENT_TYPE, "video/x-matroska")
                            .header(header::CONTENT_LENGTH, slice.len().to_string())
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes {start}-{end}/{}", data.len()),
                            )
                            .body(Body::from(slice))
                            .unwrap()
                    }
                }),
            )
            .route(
                "/slow/ep3.mkv",
                get(move |headers: HeaderMap| {
                    let data = Arc::clone(&payload_slow);
                    let hits = Arc::clone(&hits_slow);
                    async move {
                        let n = hits.fetch_add(1, Ordering::Relaxed);
                        if n >= 1 {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                        let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
                        let (start, end) =
                            cache::parse_range_header(range, data.len() as u64).unwrap();
                        let slice = data[start as usize..=end as usize].to_vec();
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(header::CONTENT_TYPE, "video/x-matroska")
                            .header(header::CONTENT_LENGTH, slice.len().to_string())
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes {start}-{end}/{}", data.len()),
                            )
                            .body(Body::from(slice))
                            .unwrap()
                    }
                }),
            );

        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_port = up_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(up_listener, upstream_app).await.unwrap();
        });

        let manager = Arc::new(SessionManager::new(16 * 1024 * 1024));
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let state = AppState {
            manager: Arc::clone(&manager),
            port: proxy_port,
        };
        tokio::spawn(async move {
            axum::serve(proxy_listener, build_router(state)).await.unwrap();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();

        // Missing session returns 404
        let missing_resp = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/99999/prefetch"))
            .send()
            .await
            .unwrap();
        assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);

        // Register episode 2 behind 302 redirect
        let reg_body = serde_json::json!({
            "url": format!("http://127.0.0.1:{up_port}/emby/ep2"),
            "upstream_proxy": "none",
            "thumb_policy": "cache_only"
        });
        let reg_resp: serde_json::Value = serde_json::from_str(
            &client
                .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(reg_body.to_string())
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap(),
        )
        .unwrap();
        let sid = reg_resp["sid"].as_u64().unwrap();
        let main_url = reg_resp["main_url"].as_str().unwrap().to_string();

        // Trigger prefetch for 2 MiB head + 2 MiB tail
        let pf_resp = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid}/prefetch"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(serde_json::json!({ "head_mb": 2, "tail_mb": 2 }).to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(pf_resp.status(), StatusCode::ACCEPTED);

        // Second call with empty body must be idempotent 202 Accepted
        let pf_dup = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid}/prefetch"))
            .send()
            .await
            .unwrap();
        assert_eq!(pf_dup.status(), StatusCode::ACCEPTED);

        // Wait until chunks 0, 1 (head) and 4, 5 (tail) are cached
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let ready = [0u64, 1, 4, 5]
                .iter()
                .all(|&idx| manager.cache.get(sid, idx).is_some());
            if ready {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "prefetch did not populate head & tail chunks in time"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Middle chunks (2, 3) should NOT have been fetched
        assert!(manager.cache.get(sid, 2).is_none());
        assert!(manager.cache.get(sid, 3).is_none());

        let hits_after_prefetch = upstream_hits.load(Ordering::Relaxed);

        // Head GET /stream/{sid} must hit cache with 0 upstream requests
        let head_resp = client
            .get(&main_url)
            .header(header::RANGE, "bytes=0-1500000")
            .send()
            .await
            .unwrap();
        assert_eq!(head_resp.status(), StatusCode::PARTIAL_CONTENT);
        let head_bytes = head_resp.bytes().await.unwrap();
        assert_eq!(head_bytes.as_ref(), &payload[0..=1500000]);

        // Tail GET /stream/{sid} must hit cache with 0 upstream requests
        let tail_start = 4 * 1024 * 1024usize;
        let tail_end = total_size - 1;
        let tail_resp = client
            .get(&main_url)
            .header(header::RANGE, format!("bytes={tail_start}-{tail_end}"))
            .send()
            .await
            .unwrap();
        assert_eq!(tail_resp.status(), StatusCode::PARTIAL_CONTENT);
        let tail_bytes = tail_resp.bytes().await.unwrap();
        assert_eq!(tail_bytes.as_ref(), &payload[tail_start..=tail_end]);

        assert_eq!(
            upstream_hits.load(Ordering::Relaxed),
            hits_after_prefetch,
            "head and tail reads must be served purely from prefetch cache"
        );

        // Verify unregister sets cancel flag and aborts in-flight prefetch
        let reg_slow: serde_json::Value = serde_json::from_str(
            &client
                .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(
                    serde_json::json!({
                        "url": format!("http://127.0.0.1:{up_port}/slow/ep3.mkv"),
                        "upstream_proxy": "none",
                        "thumb_policy": "cache_only"
                    })
                    .to_string(),
                )
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap(),
        )
        .unwrap();
        let sid2 = reg_slow["sid"].as_u64().unwrap();
        let sess2 = manager.get(sid2).unwrap();

        let pf2 = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid2}/prefetch"))
            .send()
            .await
            .unwrap();
        assert_eq!(pf2.status(), StatusCode::ACCEPTED);

        tokio::time::sleep(Duration::from_millis(50)).await;
        let unreg = client
            .delete(format!("http://127.0.0.1:{proxy_port}/api/unregister/{sid2}"))
            .send()
            .await
            .unwrap();
        assert_eq!(unreg.status(), StatusCode::NO_CONTENT);
        assert!(sess2.is_prefetch_canceled());

        let hits_at_cancel = slow_hits.load(Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert_eq!(
            slow_hits.load(Ordering::Relaxed),
            hits_at_cancel,
            "canceled prefetch must not issue further upstream requests"
        );
    }

    #[tokio::test]
    async fn test_prefetch_incremental_stage2_and_heartbeat_resolved_url() {
        use std::sync::atomic::AtomicUsize;

        let total_size = 6 * 1024 * 1024usize; // 6 MiB = 6 chunks (0..=5)
        let payload = Arc::new((0..total_size).map(|i| ((i * 17) % 251) as u8).collect::<Vec<u8>>());
        let upstream_hits = Arc::new(AtomicUsize::new(0));

        let payload_up = Arc::clone(&payload);
        let hits_up = Arc::clone(&upstream_hits);

        let upstream_app = Router::new()
            .route(
                "/emby/ep2",
                get(|| async {
                    Response::builder()
                        .status(StatusCode::FOUND)
                        .header(header::LOCATION, "/cdn/ep2_signed.mkv?sig=xyz")
                        .body(Body::empty())
                        .unwrap()
                }),
            )
            .route(
                "/cdn/ep2_signed.mkv",
                get(move |headers: HeaderMap| {
                    let data = Arc::clone(&payload_up);
                    let hits = Arc::clone(&hits_up);
                    async move {
                        hits.fetch_add(1, Ordering::Relaxed);
                        let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
                        let (start, end) =
                            cache::parse_range_header(range, data.len() as u64).unwrap();
                        let slice = data[start as usize..=end as usize].to_vec();
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(header::CONTENT_TYPE, "video/x-matroska")
                            .header(header::CONTENT_LENGTH, slice.len().to_string())
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes {start}-{end}/{}", data.len()),
                            )
                            .body(Body::from(slice))
                            .unwrap()
                    }
                }),
            );

        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_port = up_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(up_listener, upstream_app).await.unwrap();
        });

        let manager = Arc::new(SessionManager::new(16 * 1024 * 1024));
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let state = AppState {
            manager: Arc::clone(&manager),
            port: proxy_port,
        };
        tokio::spawn(async move {
            axum::serve(proxy_listener, build_router(state)).await.unwrap();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();

        let reg_resp: serde_json::Value = serde_json::from_str(
            &client
                .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(
                    serde_json::json!({
                        "url": format!("http://127.0.0.1:{up_port}/emby/ep2"),
                        "upstream_proxy": "none",
                        "thumb_policy": "cache_only"
                    })
                    .to_string(),
                )
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap(),
        )
        .unwrap();
        let sid = reg_resp["sid"].as_u64().unwrap();
        let sess = manager.get(sid).unwrap();

        // Before 302 resolution, heartbeat returns 204 without X-Resolved-Url
        let hb_before = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid}/heartbeat"))
            .send()
            .await
            .unwrap();
        assert_eq!(hb_before.status(), StatusCode::NO_CONTENT);
        assert!(hb_before.headers().get("x-resolved-url").is_none());

        // Stage 1: head_mb=2, tail_mb=2 (chunks 0, 1, 4, 5)
        let pf1 = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid}/prefetch"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(serde_json::json!({ "head_mb": 2, "tail_mb": 2 }).to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(pf1.status(), StatusCode::ACCEPTED);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let ready = [0u64, 1, 4, 5]
                .iter()
                .all(|&idx| manager.cache.get(sid, idx).is_some())
                && !sess.prefetch_running.load(Ordering::SeqCst);
            if ready {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "stage 1 prefetch did not finish in time"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(manager.cache.get(sid, 2).is_none());
        assert!(manager.cache.get(sid, 3).is_none());

        // After 302 resolution, heartbeat returns 204 with X-Resolved-Url header
        let hb_after = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid}/heartbeat"))
            .send()
            .await
            .unwrap();
        assert_eq!(hb_after.status(), StatusCode::NO_CONTENT);
        let expected_resolved = format!("http://127.0.0.1:{up_port}/cdn/ep2_signed.mkv?sig=xyz");
        assert_eq!(
            hb_after
                .headers()
                .get("x-resolved-url")
                .and_then(|v| v.to_str().ok()),
            Some(expected_resolved.as_str())
        );

        let hits_after_stage1 = upstream_hits.load(Ordering::Relaxed);

        // Stage 2: expand head_mb=4, tail_mb=2 -> must fetch ONLY chunks 2 and 3 (zero duplicates)
        let pf2 = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid}/prefetch"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(serde_json::json!({ "head_mb": 4, "tail_mb": 2 }).to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(pf2.status(), StatusCode::ACCEPTED);

        let deadline2 = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let ready = [2u64, 3]
                .iter()
                .all(|&idx| manager.cache.get(sid, idx).is_some())
                && !sess.prefetch_running.load(Ordering::SeqCst);
            if ready {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline2,
                "stage 2 prefetch did not finish in time"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            upstream_hits.load(Ordering::Relaxed),
            hits_after_stage1 + 2,
            "stage 2 must only fetch newly added chunks (2, 3) with zero duplicate upstream requests"
        );

        // Idempotent lower target must return 202 and issue 0 upstream requests
        let pf_noop = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid}/prefetch"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(serde_json::json!({ "head_mb": 3, "tail_mb": 2 }).to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(pf_noop.status(), StatusCode::ACCEPTED);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(upstream_hits.load(Ordering::Relaxed), hits_after_stage1 + 2);
    }

    #[tokio::test]
    async fn test_harden_preferred_sid_cache_isolation_and_truncation_safety() {
        // 1. preferred_sid reuse + conflict fallback + cache_sid isolation on unregister
        let mgr = Arc::new(SessionManager::new(16 * 1024 * 1024));
        let req1 = RegisterRequest {
            url: "http://127.0.0.1:9/a.mp4".to_string(),
            upstream_proxy: None,
            headers: std::collections::HashMap::new(),
            thumb_policy: ThumbPolicy::CacheOnly,
            preferred_sid: Some(42),
        };
        let s1 = mgr.register(req1).unwrap();
        assert_eq!(s1.id, 42);
        let csid1 = s1.cache_sid;
        mgr.cache.put(csid1, 0, Bytes::from(vec![7u8; 1024]), true);

        // Registering with an occupied preferred_sid must allocate a new sid
        let req_conflict = RegisterRequest {
            url: "http://127.0.0.1:9/b.mp4".to_string(),
            upstream_proxy: None,
            headers: std::collections::HashMap::new(),
            thumb_policy: ThumbPolicy::CacheOnly,
            preferred_sid: Some(42),
        };
        let s_conflict = mgr.register(req_conflict).unwrap();
        assert_ne!(s_conflict.id, 42);
        assert!(s_conflict.id > 42);

        // Unregister sid=42 and immediately re-register preferred_sid=42
        assert!(mgr.unregister(42));
        assert!(s1.is_unregistered());
        assert!(mgr.cache.get(csid1, 0).is_none());

        let req2 = RegisterRequest {
            url: "http://127.0.0.1:9/a2.mp4".to_string(),
            upstream_proxy: None,
            headers: std::collections::HashMap::new(),
            thumb_policy: ThumbPolicy::CacheOnly,
            preferred_sid: Some(42),
        };
        let s2 = mgr.register(req2).unwrap();
        assert_eq!(s2.id, 42);
        assert_ne!(s2.cache_sid, csid1);
        mgr.cache.put(s2.cache_sid, 0, Bytes::from(vec![9u8; 1024]), true);

        // Removing old cache_sid must not affect new session sharing sid=42
        mgr.cache.remove_session(csid1);
        assert!(mgr.cache.get(s2.cache_sid, 0).is_some());

        // 2. Upstream returning short body on edge chunk must NOT be cached and must NOT underflow
        let up_app = Router::new().route(
            "/short.mp4",
            get(|headers: HeaderMap| async move {
                let range = headers
                    .get(header::RANGE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                if range == "bytes=0-0" {
                    Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 0-0/2097152")
                        .header(header::CONTENT_LENGTH, "1")
                        .body(Body::from(vec![0u8; 1]))
                        .unwrap()
                } else {
                    // Truncated 512 KiB instead of full 1 MiB chunk
                    Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 0-524287/2097152")
                        .header(header::CONTENT_LENGTH, "524288")
                        .body(Body::from(vec![1u8; 524288]))
                        .unwrap()
                }
            }),
        );
        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_port = up_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(up_listener, up_app).await.ok();
        });

        let proxy_mgr = Arc::new(SessionManager::new(16 * 1024 * 1024));
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let proxy_app = build_router(AppState {
            manager: Arc::clone(&proxy_mgr),
            port: proxy_port,
        });
        tokio::spawn(async move {
            axum::serve(proxy_listener, proxy_app).await.ok();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let reg_bytes = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(
                serde_json::json!({
                    "url": format!("http://127.0.0.1:{up_port}/short.mp4"),
                    "thumb_policy": "cache_only",
                    "preferred_sid": 7
                })
                .to_string(),
            )
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let reg: serde_json::Value = serde_json::from_slice(&reg_bytes).unwrap();
        assert_eq!(reg["sid"].as_u64(), Some(7));

        // Probe metadata via HEAD (role=main)
        let head = client
            .head(reg["main_url"].as_str().unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(head.status(), StatusCode::OK);

        // Request second half of chunk 0 via thumb: short upstream chunk must return 503 (no panic/underflow)
        let thumb_resp = client
            .get(reg["thumb_url"].as_str().unwrap())
            .header(header::RANGE, "bytes=600000-700000")
            .send()
            .await
            .unwrap();
        assert_eq!(thumb_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn test_heartbeat_reports_and_clears_upstream_expired_header() {
        use std::sync::atomic::AtomicBool;

        let expired_flag = Arc::new(AtomicBool::new(true));
        let flag_for_up = Arc::clone(&expired_flag);
        let up_app = Router::new().route(
            "/signed.mp4",
            get(move || {
                let flag = Arc::clone(&flag_for_up);
                async move {
                    if flag.load(Ordering::Acquire) {
                        return StatusCode::FORBIDDEN.into_response();
                    }
                    Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, "bytes 0-0/1024")
                        .header(header::CONTENT_LENGTH, "1")
                        .body(Body::from(vec![0x5Au8]))
                        .unwrap()
                }
            }),
        );
        let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_port = up_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(up_listener, up_app).await.ok();
        });

        let proxy_mgr = Arc::new(SessionManager::new(16 * 1024 * 1024));
        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let proxy_app = build_router(AppState {
            manager: Arc::clone(&proxy_mgr),
            port: proxy_port,
        });
        tokio::spawn(async move {
            axum::serve(proxy_listener, proxy_app).await.ok();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let reg: serde_json::Value = serde_json::from_slice(
            &client
                .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(
                    serde_json::json!({
                        "url": format!("http://127.0.0.1:{up_port}/signed.mp4"),
                        "thumb_policy": "cache_only"
                    })
                    .to_string(),
                )
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
        )
        .unwrap();
        let sid = reg["sid"].as_u64().unwrap();

        // First HEAD hits upstream 403 -> marks session expired
        let head1 = client
            .head(reg["main_url"].as_str().unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(head1.status(), StatusCode::FORBIDDEN);

        let hb1 = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid}/heartbeat"))
            .send()
            .await
            .unwrap();
        assert_eq!(hb1.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            hb1.headers()
                .get("X-Upstream-Expired")
                .and_then(|v| v.to_str().ok()),
            Some("403")
        );

        // Once upstream recovers (206), expiry flag must clear on subsequent heartbeat
        expired_flag.store(false, Ordering::Release);
        let head2 = client
            .head(reg["main_url"].as_str().unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(head2.status(), StatusCode::OK);

        let hb2 = client
            .post(format!("http://127.0.0.1:{proxy_port}/api/session/{sid}/heartbeat"))
            .send()
            .await
            .unwrap();
        assert_eq!(hb2.status(), StatusCode::NO_CONTENT);
        assert!(hb2.headers().get("X-Upstream-Expired").is_none());
    }

    #[tokio::test]
    async fn test_multi_instance_isolation_and_pinned_eviction() {
        // 3 MiB test payload per instance; shared cache cap = 4 MiB so both instances contend for LRU eviction
        let file_a = Arc::new(vec![0xA1u8; 3 * 1024 * 1024]);
        let file_b = Arc::new(vec![0xB2u8; 3 * 1024 * 1024]);
        let fa = Arc::clone(&file_a);
        let fb = Arc::clone(&file_b);

        let up_app = Router::new()
            .route(
                "/a.mp4",
                get(move |headers: axum::http::HeaderMap| {
                    let data = Arc::clone(&fa);
                    async move { serve_range_bytes(&data, &headers) }
                }),
            )
            .route(
                "/b.mp4",
                get(move |headers: axum::http::HeaderMap| {
                    let data = Arc::clone(&fb);
                    async move { serve_range_bytes(&data, &headers) }
                }),
            );
        let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_port = up_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(up_listener, up_app).await.ok();
        });

        let proxy_mgr = Arc::new(SessionManager::new(4 * 1024 * 1024));
        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let proxy_app = build_router(AppState {
            manager: Arc::clone(&proxy_mgr),
            port: proxy_port,
        });
        tokio::spawn(async move {
            axum::serve(proxy_listener, proxy_app).await.ok();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let reg_a: serde_json::Value = serde_json::from_slice(
            &client
                .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(serde_json::json!({ "url": format!("http://127.0.0.1:{up_port}/a.mp4") }).to_string())
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
        )
        .unwrap();
        let reg_b: serde_json::Value = serde_json::from_slice(
            &client
                .post(format!("http://127.0.0.1:{proxy_port}/api/register"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(serde_json::json!({ "url": format!("http://127.0.0.1:{up_port}/b.mp4") }).to_string())
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
        )
        .unwrap();
        let sid_a = reg_a["sid"].as_u64().unwrap();
        let sid_b = reg_b["sid"].as_u64().unwrap();

        // Both instances stream all 3 chunks concurrently, exceeding the 4 MiB cap
        let (resp_a, resp_b) = tokio::join!(
            client.get(reg_a["main_url"].as_str().unwrap()).send(),
            client.get(reg_b["main_url"].as_str().unwrap()).send()
        );
        let bytes_a = resp_a.unwrap().bytes().await.unwrap();
        let bytes_b = resp_b.unwrap().bytes().await.unwrap();
        assert_eq!(bytes_a.len(), 3 * 1024 * 1024);
        assert_eq!(bytes_b.len(), 3 * 1024 * 1024);
        assert!(bytes_a.iter().all(|&b| b == 0xA1));
        assert!(bytes_b.iter().all(|&b| b == 0xB2));

        // Instance A exits and unregisters; instance B must remain active and readable from cache
        let del_a = client
            .delete(format!("http://127.0.0.1:{proxy_port}/api/unregister/{sid_a}"))
            .send()
            .await
            .unwrap();
        assert_eq!(del_a.status(), StatusCode::NO_CONTENT);
        assert_eq!(proxy_mgr.session_count(), 1);

        let thumb_b = client
            .get(reg_b["thumb_url"].as_str().unwrap())
            .header(header::RANGE, "bytes=0-1023")
            .send()
            .await
            .unwrap();
        assert_eq!(thumb_b.status(), StatusCode::PARTIAL_CONTENT);
        let tb_bytes = thumb_b.bytes().await.unwrap();
        assert_eq!(tb_bytes.len(), 1024);
        assert!(tb_bytes.iter().all(|&b| b == 0xB2));

        // Clean up instance B
        let del_b = client
            .delete(format!("http://127.0.0.1:{proxy_port}/api/unregister/{sid_b}"))
            .send()
            .await
            .unwrap();
        assert_eq!(del_b.status(), StatusCode::NO_CONTENT);
        assert_eq!(proxy_mgr.session_count(), 0);
    }

    fn serve_range_bytes(data: &[u8], headers: &axum::http::HeaderMap) -> Response {
        let total = data.len();
        if let Some(range_str) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
            if let Some(spec) = range_str.strip_prefix("bytes=") {
                let mut parts = spec.splitn(2, '-');
                let start: usize = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
                let end: usize = parts
                    .next()
                    .and_then(|s| if s.is_empty() { None } else { s.parse().ok() })
                    .unwrap_or(total - 1)
                    .min(total - 1);
                if start <= end && start < total {
                    let slice = data[start..=end].to_vec();
                    return Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_RANGE, format!("bytes {start}-{end}/{total}"))
                        .header(header::CONTENT_LENGTH, slice.len().to_string())
                        .body(Body::from(slice))
                        .unwrap();
                }
            }
        }
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_LENGTH, total.to_string())
            .body(Body::from(data.to_vec()))
            .unwrap()
    }
}
