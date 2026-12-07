use crate::cache::{ChunkCache, CHUNK_SIZE};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_RANGE, CONTENT_TYPE, RANGE, USER_AGENT};
use reqwest::{Client, Proxy, StatusCode};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Notify};

pub const ON_DEMAND_MAX_CHUNKS: u64 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThumbPolicy {
    #[default]
    CacheOnly,
    OnDemand,
}

#[derive(Debug, Deserialize)]
pub struct RegisterRequest {
    pub url: String,
    #[serde(default)]
    pub upstream_proxy: Option<String>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub thumb_policy: ThumbPolicy,
    #[serde(default)]
    pub preferred_sid: Option<u64>,
}

pub struct Session {
    pub id: u64,
    pub cache_sid: u64,
    unregistered: AtomicBool,
    pub original_url: String,
    pub resolved_url: RwLock<Option<String>>,
    pub content_length: AtomicU64,
    pub content_type: RwLock<String>,
    pub accept_ranges: AtomicBool,
    pub metadata_ready: AtomicBool,
    probe_lock: tokio::sync::Mutex<()>,
    headers: HeaderMap,
    client: Client,
    pub thumb_policy: RwLock<ThumbPolicy>,
    cache: Arc<ChunkCache>,
    pub thumb_hits: AtomicU64,
    pub thumb_misses: AtomicU64,
    pub thumb_on_demand_fetches: AtomicU64,
    pub thumb_on_demand_canceled: AtomicU64,
    pub upstream_requests: AtomicU64,
    thumb_demand_gen: AtomicU64,
    thumb_demand_lock: tokio::sync::Mutex<()>,
    thumb_demand_cancel: Mutex<Option<(u64, watch::Sender<bool>)>>,
    pub prefetch_cancel: Arc<AtomicBool>,
    prefetch_cancel_notify: Arc<Notify>,
    pub prefetch_target_head_mb: AtomicU64,
    pub prefetch_target_tail_mb: AtomicU64,
    pub prefetch_running: AtomicBool,
    pub last_activity: Mutex<Instant>,
    upstream_expired_status: AtomicU16,
}

impl Session {
    pub fn new(
        id: u64,
        cache_sid: u64,
        req: RegisterRequest,
        cache: Arc<ChunkCache>,
    ) -> Result<Self, String> {
        let mut header_map = HeaderMap::new();
        let mut has_ua = false;
        for (k, v) in req.headers {
            if k.eq_ignore_ascii_case("user-agent") {
                has_ua = true;
            }
            if let (Ok(name), Ok(val)) = (
                HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(&v),
            ) {
                header_map.insert(name, val);
            }
        }
        if !has_ua {
            header_map.insert(USER_AGENT, HeaderValue::from_static("mpv/0.42"));
        }

        let proxy_url = resolve_proxy(req.upstream_proxy.as_deref());
        let mut builder = Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(30))
            .pool_idle_timeout(Duration::from_secs(60))
            .redirect(reqwest::redirect::Policy::limited(10));

        if let Some(p) = proxy_url {
            if let Ok(proxy) = Proxy::all(&p) {
                builder = builder.proxy(proxy);
            }
        } else {
            builder = builder.no_proxy();
        }

        let client = builder
            .build()
            .map_err(|e| format!("failed to build http client: {e}"))?;

        Ok(Self {
            id,
            cache_sid,
            unregistered: AtomicBool::new(false),
            original_url: req.url,
            resolved_url: RwLock::new(None),
            content_length: AtomicU64::new(0),
            content_type: RwLock::new("application/octet-stream".to_string()),
            accept_ranges: AtomicBool::new(true),
            metadata_ready: AtomicBool::new(false),
            probe_lock: tokio::sync::Mutex::new(()),
            headers: header_map,
            client,
            thumb_policy: RwLock::new(req.thumb_policy),
            cache,
            thumb_hits: AtomicU64::new(0),
            thumb_misses: AtomicU64::new(0),
            thumb_on_demand_fetches: AtomicU64::new(0),
            thumb_on_demand_canceled: AtomicU64::new(0),
            upstream_requests: AtomicU64::new(0),
            thumb_demand_gen: AtomicU64::new(0),
            thumb_demand_lock: tokio::sync::Mutex::new(()),
            thumb_demand_cancel: Mutex::new(None),
            prefetch_cancel: Arc::new(AtomicBool::new(false)),
            prefetch_cancel_notify: Arc::new(Notify::new()),
            prefetch_target_head_mb: AtomicU64::new(0),
            prefetch_target_tail_mb: AtomicU64::new(0),
            prefetch_running: AtomicBool::new(false),
            last_activity: Mutex::new(Instant::now()),
            upstream_expired_status: AtomicU16::new(0),
        })
    }

    pub fn thumb_policy(&self) -> ThumbPolicy {
        *self
            .thumb_policy
            .read()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub fn set_thumb_policy(&self, policy: ThumbPolicy) {
        let mut guard = self
            .thumb_policy
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard = policy;
    }

    pub fn touch(&self) {
        let mut t = self
            .last_activity
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *t = Instant::now();
    }

    pub fn mark_unregistered(&self) {
        self.unregistered.store(true, Ordering::Release);
    }

    pub fn is_unregistered(&self) -> bool {
        self.unregistered.load(Ordering::Acquire)
    }

    pub fn upstream_expired_status(&self) -> Option<u16> {
        let code = self.upstream_expired_status.load(Ordering::Acquire);
        if code > 0 { Some(code) } else { None }
    }

    fn record_upstream_status(&self, status: StatusCode) {
        if status.is_success() || status == StatusCode::PARTIAL_CONTENT {
            self.upstream_expired_status.store(0, Ordering::Release);
        } else if matches!(
            status,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::GONE
        ) {
            self.upstream_expired_status
                .store(status.as_u16(), Ordering::Release);
        }
    }

    async fn put_chunk_async(&self, chunk_idx: u64, data: Bytes, pinned: bool) {
        if self.is_unregistered() {
            return;
        }
        self.cache
            .put_async(self.cache_sid, chunk_idx, data, pinned)
            .await;
        if self.is_unregistered() {
            self.cache.remove_session(self.cache_sid);
        }
    }

    pub fn cancel_prefetch(&self) {
        self.prefetch_cancel.store(true, Ordering::Release);
        self.prefetch_cancel_notify.notify_waiters();
    }

    pub fn is_prefetch_canceled(&self) -> bool {
        self.prefetch_cancel.load(Ordering::Acquire)
    }

    /// Starts or incrementally expands a single-stream sequential background prefetch task.
    /// Idempotent when requested head/tail targets do not exceed current targets.
    pub fn start_prefetch(
        self: &Arc<Self>,
        manager: Arc<SessionManager>,
        head_mb: u64,
        tail_mb: u64,
    ) -> bool {
        if self.is_prefetch_canceled() {
            return false;
        }
        let prev_head = self
            .prefetch_target_head_mb
            .fetch_max(head_mb, Ordering::SeqCst);
        let prev_tail = self
            .prefetch_target_tail_mb
            .fetch_max(tail_mb, Ordering::SeqCst);
        if head_mb <= prev_head && tail_mb <= prev_tail {
            return false;
        }
        if self
            .prefetch_running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            // Active prefetch loop will observe the raised target and continue sequentially.
            return true;
        }
        let session = Arc::clone(self);
        tokio::spawn(async move {
            session.run_prefetch(manager).await;
        });
        true
    }

    async fn run_prefetch(self: Arc<Self>, manager: Arc<SessionManager>) {
        struct RunningGuard<'a> {
            flag: &'a AtomicBool,
            active: bool,
        }
        impl Drop for RunningGuard<'_> {
            fn drop(&mut self) {
                if self.active {
                    self.flag.store(false, Ordering::SeqCst);
                }
            }
        }
        let mut guard = RunningGuard {
            flag: &self.prefetch_running,
            active: true,
        };

        let should_stop = || self.is_prefetch_canceled() || !manager.contains(self.id);
        if should_stop() {
            return;
        }

        // Step 1: Resolve 302 redirect & probe total_size.
        let total_size = {
            let notified = self.prefetch_cancel_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if should_stop() {
                return;
            }
            tokio::select! {
                biased;
                _ = notified => return,
                res = self.ensure_metadata() => match res {
                    Ok(sz) if sz > 0 => sz,
                    Ok(_) => return,
                    Err(code) => {
                        eprintln!("[mpv-stream-cache] prefetch sid={} metadata failed: {code}", self.id);
                        return;
                    }
                }
            }
        };

        if !self.accept_ranges.load(Ordering::Relaxed) {
            eprintln!(
                "[mpv-stream-cache] prefetch sid={} skipped: upstream does not support Range",
                self.id
            );
            return;
        }

        let total_chunks = total_size.div_ceil(CHUNK_SIZE);
        if total_chunks == 0 {
            return;
        }

        loop {
            let target_head = self.prefetch_target_head_mb.load(Ordering::SeqCst);
            let target_tail = self.prefetch_target_tail_mb.load(Ordering::SeqCst);

            // Build ordered, deduplicated chunk plan for current targets:
            // 1) chunk 0 (header / 302 warmup)
            // 2) tail chunks covering `target_tail` (MKV Cues / MP4 moov index)
            // 3) remaining head chunks covering `target_head`
            let mut plan: Vec<u64> = Vec::new();
            if target_head > 0 || target_tail > 0 {
                plan.push(0);
            }

            if target_tail > 0 && total_chunks > 1 {
                let tail_chunks = target_tail.min(total_chunks);
                let tail_start = total_chunks.saturating_sub(tail_chunks).max(1);
                for idx in tail_start..total_chunks {
                    plan.push(idx);
                }
            }

            let head_chunks = target_head.min(total_chunks);
            for idx in 1..head_chunks {
                if !plan.contains(&idx) {
                    plan.push(idx);
                }
            }

            for chunk_idx in plan {
                if should_stop() {
                    return;
                }
                if self.cache.get_async(self.cache_sid, chunk_idx).await.is_some() {
                    continue;
                }
                let notified = self.prefetch_cancel_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if should_stop() {
                    return;
                }
                let fetch_res = tokio::select! {
                    biased;
                    _ = notified => return,
                    res = self.fetch_single_chunk(chunk_idx, total_size) => res,
                };
                if let Err(code) = fetch_res {
                    eprintln!(
                        "[mpv-stream-cache] prefetch sid={} chunk={} aborted: {code}",
                        self.id, chunk_idx
                    );
                    return;
                }
                if should_stop() {
                    if !manager.contains(self.id) || self.is_unregistered() {
                        self.cache.remove_session(self.cache_sid);
                    }
                    return;
                }
            }

            if should_stop() {
                return;
            }
            // Check if target expanded while we were fetching.
            if self.prefetch_target_head_mb.load(Ordering::SeqCst) > target_head
                || self.prefetch_target_tail_mb.load(Ordering::SeqCst) > target_tail
            {
                continue;
            }

            // Release running flag and double-check to close the lost-wakeup race window.
            self.prefetch_running.store(false, Ordering::SeqCst);
            if !should_stop()
                && (self.prefetch_target_head_mb.load(Ordering::SeqCst) > target_head
                    || self.prefetch_target_tail_mb.load(Ordering::SeqCst) > target_tail)
                && self
                    .prefetch_running
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                continue;
            }
            guard.active = false;
            return;
        }
    }

    pub fn resolved_url(&self) -> Option<String> {
        self.resolved_url
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn target_url(&self) -> String {
        let guard = self
            .resolved_url
            .read()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(u) = guard.as_ref() {
            return u.clone();
        }
        self.original_url.clone()
    }

    fn clear_resolved_url(&self) {
        let mut guard = self
            .resolved_url
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard = None;
    }

    fn set_resolved_url(&self, url: String) {
        if url != self.original_url {
            let mut guard = self
                .resolved_url
                .write()
                .unwrap_or_else(|e| e.into_inner());
            *guard = Some(url);
        }
    }

    /// Returns full headers for same-origin requests, or a safe subset (stripping
    /// Authorization / Cookie / Host / Referer / X-Emby-*) when redirected cross-origin.
    fn headers_for_url(&self, target: &str) -> HeaderMap {
        if same_origin(&self.original_url, target) {
            return self.headers.clone();
        }
        let mut safe = HeaderMap::new();
        for (k, v) in &self.headers {
            let name = k.as_str();
            if name.eq_ignore_ascii_case("user-agent")
                || name.eq_ignore_ascii_case("accept")
                || name.eq_ignore_ascii_case("accept-language")
            {
                safe.insert(k.clone(), v.clone());
            }
        }
        safe
    }

    /// Probes upstream with `Range: bytes=0-0` to discover total size, content-type,
    /// and cache the 302-resolved final URL without downloading the file.
    pub async fn ensure_metadata(&self) -> Result<u64, StatusCode> {
        if self.metadata_ready.load(Ordering::Acquire) {
            return Ok(self.content_length.load(Ordering::Relaxed));
        }
        let _guard = self.probe_lock.lock().await;
        if self.metadata_ready.load(Ordering::Acquire) {
            return Ok(self.content_length.load(Ordering::Relaxed));
        }

        let resp = self
            .send_upstream_range(0, Some(0))
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?;

        let status = resp.status();
        if !status.is_success() && status != StatusCode::PARTIAL_CONTENT {
            return Err(StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY));
        }

        self.set_resolved_url(resp.url().to_string());

        if let Some(ct) = resp.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()) {
            let mut w = self
                .content_type
                .write()
                .unwrap_or_else(|e| e.into_inner());
            *w = ct.to_string();
        }

        let mut total = 0u64;
        if status == StatusCode::PARTIAL_CONTENT {
            self.accept_ranges.store(true, Ordering::Relaxed);
            if let Some(cr) = resp.headers().get(CONTENT_RANGE).and_then(|v| v.to_str().ok()) {
                if let Some(size_str) = cr.rsplit('/').next() {
                    if let Ok(parsed) = size_str.trim().parse::<u64>() {
                        total = parsed;
                    }
                }
            }
        } else {
            self.accept_ranges.store(false, Ordering::Relaxed);
            if let Some(cl) = resp.content_length() {
                total = cl;
            }
        }

        if total == 0 {
            return Err(StatusCode::BAD_GATEWAY);
        }

        self.content_length.store(total, Ordering::Relaxed);
        self.metadata_ready.store(true, Ordering::Release);
        Ok(total)
    }

    async fn send_upstream_range(
        &self,
        start: u64,
        end: Option<u64>,
    ) -> Result<reqwest::Response, reqwest::Error> {
        let range_val = match end {
            Some(e) => format!("bytes={start}-{e}"),
            None => format!("bytes={start}-"),
        };

        let url = self.target_url();
        let is_cached_redirect = url != self.original_url;
        let req_headers = self.headers_for_url(&url);

        self.upstream_requests.fetch_add(1, Ordering::Relaxed);
        let resp = match self
            .client
            .get(&url)
            .headers(req_headers)
            .header(RANGE, &range_val)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                if is_cached_redirect {
                    self.clear_resolved_url();
                }
                return Err(e);
            }
        };

        // If a cached 302 signed URL expired, retry once against the original Emby URL
        if is_cached_redirect
            && matches!(
                resp.status(),
                StatusCode::BAD_REQUEST
                    | StatusCode::UNAUTHORIZED
                    | StatusCode::FORBIDDEN
                    | StatusCode::NOT_FOUND
                    | StatusCode::GONE
            )
        {
            self.clear_resolved_url();
            self.upstream_requests.fetch_add(1, Ordering::Relaxed);
            let retry_resp = self
                .client
                .get(&self.original_url)
                .headers(self.headers_for_url(&self.original_url))
                .header(RANGE, &range_val)
                .send()
                .await?;
            if retry_resp.status().is_success() || retry_resp.status() == StatusCode::PARTIAL_CONTENT
            {
                self.set_resolved_url(retry_resp.url().to_string());
            }
            self.record_upstream_status(retry_resp.status());
            return Ok(retry_resp);
        }

        if resp.status().is_success() || resp.status() == StatusCode::PARTIAL_CONTENT {
            self.set_resolved_url(resp.url().to_string());
        }
        self.record_upstream_status(resp.status());
        Ok(resp)
    }

    /// Streams `[start, end]` for the main mpv player:
    /// - Serves cached chunks directly from memory with zero upstream traffic.
    /// - For uncached regions, opens a single continuous upstream Range stream,
    ///   forwards bytes immediately to mpv, and saves aligned 1MiB chunks to the shared cache.
    pub fn stream_main(
        self: &Arc<Self>,
        start: u64,
        end: u64,
        total_size: u64,
    ) -> mpsc::Receiver<Result<Bytes, std::io::Error>> {
        let (tx, rx) = mpsc::channel(16);
        let session = Arc::clone(self);

        tokio::spawn(async move {
            let mut pos = start;
            while pos <= end {
                let chunk_idx = pos / CHUNK_SIZE;
                if let Some(chunk) = session.cache.get_async(session.cache_sid, chunk_idx).await {
                    let offset_in_chunk = (pos % CHUNK_SIZE) as usize;
                    if offset_in_chunk < chunk.len() {
                        let remain_in_req = (end - pos + 1) as usize;
                        let avail = chunk.len() - offset_in_chunk;
                        let take = remain_in_req.min(avail);
                        let slice = chunk.slice(offset_in_chunk..offset_in_chunk + take);
                        if tx.send(Ok(slice)).await.is_err() {
                            return;
                        }
                        pos += take as u64;
                        continue;
                    }
                }

                // Cache miss: fetch from aligned chunk boundary in a single streaming request
                let fetch_start = chunk_idx * CHUNK_SIZE;
                let resp = match session.send_upstream_range(fetch_start, Some(end)).await {
                    Ok(r) if r.status() == StatusCode::PARTIAL_CONTENT
                        || (fetch_start == 0 && r.status() == StatusCode::OK) =>
                    {
                        r
                    }
                    Ok(r) => {
                        let _ = tx
                            .send(Err(std::io::Error::other(format!(
                                "upstream returned status {}",
                                r.status()
                            ))))
                            .await;
                        return;
                    }
                    Err(e) => {
                        let _ = tx
                            .send(Err(std::io::Error::other(format!("upstream error: {e}"))))
                            .await;
                        return;
                    }
                };

                let mut stream = resp.bytes_stream();
                let mut stream_offset = fetch_start;
                let mut cur_chunk_idx = chunk_idx;
                let mut cur_chunk_buf = BytesMut::with_capacity(CHUNK_SIZE as usize);
                let mut downstream_closed = false;

                while let Some(item) = stream.next().await {
                    let net_bytes = match item {
                        Ok(b) if !b.is_empty() => b,
                        Ok(_) => continue,
                        Err(e) => {
                            if !downstream_closed {
                                let _ = tx
                                    .send(Err(std::io::Error::other(format!(
                                        "upstream stream error: {e}"
                                    ))))
                                    .await;
                            }
                            return;
                        }
                    };

                    // 1. Immediately forward the portion relevant to [pos, end] while downstream is alive
                    let net_start = stream_offset;
                    let net_end = stream_offset + net_bytes.len() as u64;
                    if !downstream_closed && net_end > pos && pos <= end {
                        let slice_start = (pos.saturating_sub(net_start)) as usize;
                        let wanted_end = (end + 1).min(net_end);
                        let slice_end = (wanted_end - net_start) as usize;
                        if slice_end > slice_start {
                            let out = net_bytes.slice(slice_start..slice_end);
                            let out_len = out.len() as u64;
                            if tx.send(Ok(out)).await.is_err() {
                                downstream_closed = true;
                            } else {
                                pos += out_len;
                            }
                        }
                    }
                    stream_offset = net_end;

                    // 2. Accumulate aligned 1MiB chunks into the shared cache
                    let mut rem = net_bytes.as_ref();
                    while !rem.is_empty() {
                        let expected_chunk_len =
                            expected_len_for_chunk(cur_chunk_idx, total_size) as usize;
                        if expected_chunk_len == 0 {
                            break;
                        }
                        let need = expected_chunk_len.saturating_sub(cur_chunk_buf.len());
                        let take = rem.len().min(need);
                        cur_chunk_buf.extend_from_slice(&rem[..take]);
                        rem = &rem[take..];

                        if cur_chunk_buf.len() == expected_chunk_len && expected_chunk_len > 0 {
                            let frozen = cur_chunk_buf.split().freeze();
                            let pinned = ChunkCache::is_edge_chunk(cur_chunk_idx, total_size);
                            session.put_chunk_async(cur_chunk_idx, frozen, pinned).await;
                            cur_chunk_idx += 1;
                            // If downstream already disconnected, stop immediately once we finish
                            // completing the in-progress edge/near-complete chunk.
                            if downstream_closed {
                                return;
                            }
                        }
                    }

                    if downstream_closed {
                        if session.is_unregistered() {
                            return;
                        }
                        // Only finish the current in-progress chunk if it is an edge chunk
                        // (container header/moov/Cues) or nearly complete (<= 256 KiB left).
                        let expected = expected_len_for_chunk(cur_chunk_idx, total_size) as usize;
                        let remain_bytes = expected.saturating_sub(cur_chunk_buf.len());
                        let should_finish_chunk = !cur_chunk_buf.is_empty()
                            && (ChunkCache::is_edge_chunk(cur_chunk_idx, total_size)
                                || remain_bytes <= 256 * 1024);
                        if !should_finish_chunk {
                            return;
                        }
                    } else if pos > end {
                        break;
                    }
                }

                // Break if upstream finished early to avoid spinning
                if pos <= end {
                    break;
                }
            }
        });

        rx
    }

    /// Fetches a single aligned 1MiB chunk from upstream and stores it in the shared cache.
    async fn fetch_single_chunk(&self, chunk_idx: u64, total_size: u64) -> Result<Bytes, StatusCode> {
        if let Some(hit) = self.cache.get_async(self.cache_sid, chunk_idx).await {
            return Ok(hit);
        }
        let chunk_start = chunk_idx * CHUNK_SIZE;
        let expected_len = expected_len_for_chunk(chunk_idx, total_size);
        if expected_len == 0 {
            return Err(StatusCode::RANGE_NOT_SATISFIABLE);
        }
        let chunk_end = chunk_start + expected_len - 1;
        let resp = self
            .send_upstream_range(chunk_start, Some(chunk_end))
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?;

        if resp.status() != StatusCode::PARTIAL_CONTENT
            && !(chunk_start == 0 && resp.status() == StatusCode::OK)
        {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }

        let expected_usize = expected_len as usize;
        let mut buf = BytesMut::with_capacity(expected_usize);
        let mut stream = resp.bytes_stream();
        while let Some(item) = stream.next().await {
            let bytes = item.map_err(|_| StatusCode::BAD_GATEWAY)?;
            if bytes.is_empty() {
                continue;
            }
            let remain = expected_usize.saturating_sub(buf.len());
            if remain == 0 {
                break;
            }
            let take = bytes.len().min(remain);
            buf.extend_from_slice(&bytes[..take]);
            if buf.len() >= expected_usize {
                break;
            }
        }
        drop(stream);

        if buf.len() != expected_usize {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }

        let body = buf.freeze();
        let pinned = ChunkCache::is_edge_chunk(chunk_idx, total_size);
        self.put_chunk_async(chunk_idx, body.clone(), pinned).await;
        Ok(body)
    }

    async fn collect_cached_chunks(&self, start_chunk: u64, end: u64) -> (Vec<(u64, Bytes)>, u64) {
        let mut cached_chunks: Vec<(u64, Bytes)> = Vec::new();
        let mut cidx = start_chunk;
        let mut actual_end = 0;
        loop {
            let Some(chunk) = self.cache.get_async(self.cache_sid, cidx).await else {
                break;
            };
            let chunk_base = cidx * CHUNK_SIZE;
            let chunk_last = chunk_base + chunk.len() as u64 - 1;
            cached_chunks.push((cidx, chunk));
            actual_end = chunk_last.min(end);
            if chunk_last >= end {
                break;
            }
            cidx += 1;
            // Cap per-response contiguous scan to 16 MiB so thumb responses stay snappy
            if cached_chunks.len() >= 16 {
                break;
            }
        }
        (cached_chunks, actual_end)
    }

    fn spawn_chunks_stream(
        start: u64,
        actual_end: u64,
        chunks: Vec<(u64, Bytes)>,
    ) -> mpsc::Receiver<Result<Bytes, std::io::Error>> {
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            let mut pos = start;
            for (idx, chunk) in chunks {
                if pos > actual_end {
                    break;
                }
                let off = (pos - idx * CHUNK_SIZE) as usize;
                if off >= chunk.len() {
                    break;
                }
                let take = ((actual_end - pos + 1) as usize).min(chunk.len() - off);
                if tx.send(Ok(chunk.slice(off..off + take))).await.is_err() {
                    break;
                }
                pos += take as u64;
            }
        });
        rx
    }

    /// Streams cached chunks for `thumbfast` (`role=thumb`).
    /// - Fast path (both modes): if `start_chunk` is already cached, serves contiguous cached
    ///   chunks with zero upstream requests and exact `(actual_end, rx)`.
    /// - `CacheOnly` mode: fetches single edge chunk if `is_edge_chunk`, otherwise returns `503`
    ///   with zero upstream requests.
    /// - `OnDemand` mode: single-concurrency preemptable cancel + strict `ON_DEMAND_MAX_CHUNKS`
    ///   (2 MiB) cap; writes only complete aligned chunks to shared `ChunkCache` and drops
    ///   partial bytes immediately on preemption/cancel.
    pub async fn stream_thumb(
        self: &Arc<Self>,
        start: u64,
        end: u64,
        total_size: u64,
    ) -> Result<(u64, mpsc::Receiver<Result<Bytes, std::io::Error>>), StatusCode> {
        let start_chunk = start / CHUNK_SIZE;

        let (mut cached_chunks, mut actual_end) = self.collect_cached_chunks(start_chunk, end).await;
        if !cached_chunks.is_empty() {
            if actual_end < start {
                return Err(StatusCode::SERVICE_UNAVAILABLE);
            }
            self.thumb_hits.fetch_add(1, Ordering::Relaxed);
            return Ok((
                actual_end,
                Self::spawn_chunks_stream(start, actual_end, cached_chunks),
            ));
        }

        if self.thumb_policy() == ThumbPolicy::CacheOnly {
            // Edge chunks (first/last 4 MiB holding MP4 ftyp/moov or MKV EBML/Cues) are
            // essential for thumbfast to open the container. If the main player skipped past
            // an edge chunk before it completed, fetch just this single 1 MiB edge chunk once
            // and pin it so container opening never stalls with 503.
            if ChunkCache::is_edge_chunk(start_chunk, total_size) {
                if let Ok(chunk) = self.fetch_single_chunk(start_chunk, total_size).await {
                    let chunk_base = start_chunk * CHUNK_SIZE;
                    let chunk_last = chunk_base + chunk.len() as u64 - 1;
                    actual_end = chunk_last.min(end);
                    cached_chunks.push((start_chunk, chunk));
                }
            }

            if cached_chunks.is_empty() || actual_end < start {
                self.thumb_misses.fetch_add(1, Ordering::Relaxed);
                return Err(StatusCode::SERVICE_UNAVAILABLE);
            }
            self.thumb_hits.fetch_add(1, Ordering::Relaxed);
            return Ok((
                actual_end,
                Self::spawn_chunks_stream(start, actual_end, cached_chunks),
            ));
        }

        // OnDemand mode: single-concurrency preemptable cancel + strict 2 MiB cap (R13/R14/R15)
        let my_gen = self.thumb_demand_gen.fetch_add(1, Ordering::SeqCst) + 1;
        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        {
            let mut slot = self
                .thumb_demand_cancel
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some((_, prev_tx)) = slot.take() {
                let _ = prev_tx.send(true);
            }
            *slot = Some((my_gen, cancel_tx));
        }

        struct CancelSlotGuard<'a> {
            session: &'a Session,
            my_gen: u64,
        }
        impl Drop for CancelSlotGuard<'_> {
            fn drop(&mut self) {
                let mut slot = self
                    .session
                    .thumb_demand_cancel
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if slot.as_ref().is_some_and(|(g, _)| *g == self.my_gen) {
                    *slot = None;
                }
            }
        }
        let _cancel_guard = CancelSlotGuard {
            session: self,
            my_gen,
        };

        let _demand_guard = self.thumb_demand_lock.lock().await;
        if self.thumb_demand_gen.load(Ordering::SeqCst) != my_gen {
            self.thumb_on_demand_canceled
                .fetch_add(1, Ordering::Relaxed);
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }

        // Secondary cache check after acquiring lock
        let (rechecked_chunks, rechecked_end) = self.collect_cached_chunks(start_chunk, end).await;
        if !rechecked_chunks.is_empty() {
            if rechecked_end < start {
                return Err(StatusCode::SERVICE_UNAVAILABLE);
            }
            self.thumb_hits.fetch_add(1, Ordering::Relaxed);
            return Ok((
                rechecked_end,
                Self::spawn_chunks_stream(start, rechecked_end, rechecked_chunks),
            ));
        }

        // Policy may have been switched back to CacheOnly while waiting for lock
        if self.thumb_policy() == ThumbPolicy::CacheOnly
            && !ChunkCache::is_edge_chunk(start_chunk, total_size)
        {
            self.thumb_misses.fetch_add(1, Ordering::Relaxed);
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }

        let max_chunk_idx = total_size.saturating_sub(1) / CHUNK_SIZE;
        let end_chunk_req = end / CHUNK_SIZE;
        let target_end_chunk = end_chunk_req
            .min(start_chunk.saturating_add(ON_DEMAND_MAX_CHUNKS - 1))
            .min(max_chunk_idx);
        let aligned_start = start_chunk * CHUNK_SIZE;
        let aligned_end = ((target_end_chunk + 1) * CHUNK_SIZE - 1).min(total_size - 1);
        let cap_len = (aligned_end - aligned_start + 1) as usize;

        self.thumb_misses.fetch_add(1, Ordering::Relaxed);
        self.thumb_on_demand_fetches
            .fetch_add(1, Ordering::Relaxed);

        let resp = tokio::select! {
            biased;
            _ = wait_canceled(&mut cancel_rx) => {
                self.thumb_on_demand_canceled.fetch_add(1, Ordering::Relaxed);
                return Err(StatusCode::SERVICE_UNAVAILABLE);
            }
            res = self.send_upstream_range(aligned_start, Some(aligned_end)) => {
                match res {
                    Ok(r) => r,
                    Err(_) => return Err(StatusCode::BAD_GATEWAY),
                }
            }
        };

        if resp.status() != StatusCode::PARTIAL_CONTENT
            && !(aligned_start == 0 && resp.status() == StatusCode::OK)
        {
            drop(resp);
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }

        let mut stream = resp.bytes_stream();
        let mut buf = BytesMut::with_capacity(cap_len);

        loop {
            let next_item = tokio::select! {
                biased;
                _ = wait_canceled(&mut cancel_rx) => {
                    drop(stream);
                    self.thumb_on_demand_canceled.fetch_add(1, Ordering::Relaxed);
                    return Err(StatusCode::SERVICE_UNAVAILABLE);
                }
                item = stream.next() => item,
            };

            match next_item {
                Some(Ok(chunk)) => {
                    if chunk.is_empty() {
                        continue;
                    }
                    let remain = cap_len.saturating_sub(buf.len());
                    if remain == 0 {
                        break;
                    }
                    let take = chunk.len().min(remain);
                    buf.extend_from_slice(&chunk[..take]);
                    if buf.len() >= cap_len {
                        break;
                    }
                }
                Some(Err(_)) => {
                    drop(stream);
                    return Err(StatusCode::BAD_GATEWAY);
                }
                None => break,
            }
        }
        drop(stream);

        let mut fetched_chunks: Vec<(u64, Bytes)> = Vec::new();
        let mut cidx = start_chunk;
        while cidx <= target_end_chunk {
            let expected = expected_len_for_chunk(cidx, total_size) as usize;
            if expected == 0 || buf.len() < expected {
                break;
            }
            let chunk_bytes = buf.split_to(expected).freeze();
            let pinned = ChunkCache::is_edge_chunk(cidx, total_size);
            self.put_chunk_async(cidx, chunk_bytes.clone(), pinned).await;
            fetched_chunks.push((cidx, chunk_bytes));
            cidx += 1;
        }

        if fetched_chunks.is_empty() {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }

        let (last_idx, last_chunk) = fetched_chunks.last().unwrap();
        let last_byte = last_idx * CHUNK_SIZE + last_chunk.len() as u64 - 1;
        let out_end = last_byte.min(end);
        if out_end < start {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }

        Ok((
            out_end,
            Self::spawn_chunks_stream(start, out_end, fetched_chunks),
        ))
    }
}

async fn wait_canceled(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
    std::future::pending::<()>().await;
}

fn same_origin(a: &str, b: &str) -> bool {
    let (Ok(ua), Ok(ub)) = (reqwest::Url::parse(a), reqwest::Url::parse(b)) else {
        return false;
    };
    ua.scheme() == ub.scheme()
        && ua.host_str() == ub.host_str()
        && ua.port_or_known_default() == ub.port_or_known_default()
}

fn expected_len_for_chunk(chunk_idx: u64, total_size: u64) -> u64 {
    if total_size == 0 {
        return CHUNK_SIZE;
    }
    let start = chunk_idx.saturating_mul(CHUNK_SIZE);
    if start >= total_size {
        return 0;
    }
    (total_size - start).min(CHUNK_SIZE)
}

fn resolve_proxy(explicit: Option<&str>) -> Option<String> {
    if let Some(p) = explicit {
        let trimmed = p.trim();
        if trimmed.eq_ignore_ascii_case("none") {
            return None;
        }
        if !trimmed.is_empty() {
            return Some(normalize_proxy_url(trimmed));
        }
    }
    read_system_proxy()
}

fn normalize_proxy_url(raw: &str) -> String {
    if raw.contains("://") {
        raw.to_string()
    } else {
        format!("http://{raw}")
    }
}

#[cfg(windows)]
fn read_system_proxy() -> Option<String> {
    use winreg::enums::HKEY_CURRENT_USER;
    use winreg::RegKey;

    let hkcu = RegKey::predef(HKEY_CURRENT_USER);
    let key = hkcu
        .open_subkey("Software\\Microsoft\\Windows\\CurrentVersion\\Internet Settings")
        .ok()?;
    let enabled: u32 = key.get_value("ProxyEnable").unwrap_or(0);
    if enabled != 1 {
        return None;
    }
    let server: String = key.get_value("ProxyServer").ok()?;
    let server = server.trim();
    if server.is_empty() {
        return None;
    }
    // Handle format like "http=127.0.0.1:7890;https=127.0.0.1:7890" or "127.0.0.1:7890"
    if server.contains('=') {
        for part in server.split(';') {
            if let Some(v) = part.trim().strip_prefix("http=") {
                return Some(normalize_proxy_url(v.trim()));
            }
        }
        for part in server.split(';') {
            if let Some(v) = part.trim().strip_prefix("https=") {
                return Some(normalize_proxy_url(v.trim()));
            }
        }
        return None;
    }
    Some(normalize_proxy_url(server))
}

#[cfg(not(windows))]
fn read_system_proxy() -> Option<String> {
    for key in [
        "HTTPS_PROXY",
        "https_proxy",
        "HTTP_PROXY",
        "http_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(normalize_proxy_url(trimmed));
            }
        }
    }
    None
}

pub struct SessionManager {
    sessions: RwLock<HashMap<u64, Arc<Session>>>,
    next_id: AtomicU64,
    next_cache_sid: AtomicU64,
    pub cache: Arc<ChunkCache>,
    pub last_activity: Mutex<Instant>,
}

impl SessionManager {
    pub fn new(max_cache_bytes: usize) -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            next_cache_sid: AtomicU64::new(1),
            cache: Arc::new(ChunkCache::new(max_cache_bytes)),
            last_activity: Mutex::new(Instant::now()),
        }
    }

    pub fn touch(&self) {
        let mut t = self
            .last_activity
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *t = Instant::now();
    }

    pub fn register(&self, req: RegisterRequest) -> Result<Arc<Session>, String> {
        self.touch();
        let preferred_sid = req.preferred_sid;
        let cache_sid = self.next_cache_sid.fetch_add(1, Ordering::Relaxed);
        let mut session = Session::new(0, cache_sid, req, Arc::clone(&self.cache))?;
        let mut map = self.sessions.write().unwrap_or_else(|e| e.into_inner());
        let id = match preferred_sid {
            Some(pref) if pref > 0 && !map.contains_key(&pref) => {
                self.next_id
                    .fetch_max(pref.saturating_add(1), Ordering::SeqCst);
                pref
            }
            _ => {
                let mut cand = self.next_id.fetch_add(1, Ordering::SeqCst);
                while map.contains_key(&cand) || cand == 0 {
                    cand = self.next_id.fetch_add(1, Ordering::SeqCst);
                }
                cand
            }
        };
        session.id = id;
        let session = Arc::new(session);
        map.insert(id, Arc::clone(&session));
        Ok(session)
    }

    pub fn get(&self, id: u64) -> Option<Arc<Session>> {
        self.touch();
        let sess = self
            .sessions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .cloned();
        if let Some(s) = &sess {
            s.touch();
        }
        sess
    }

    pub fn heartbeat(&self, id: u64) -> Option<Arc<Session>> {
        let sess = self
            .sessions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .cloned();
        if let Some(s) = &sess {
            self.touch();
            s.touch();
        }
        sess
    }

    pub fn contains(&self, id: u64) -> bool {
        self.sessions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&id)
    }

    pub fn unregister(&self, id: u64) -> bool {
        self.touch();
        let removed_sess = self
            .sessions
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
        if let Some(sess) = removed_sess {
            sess.mark_unregistered();
            sess.cancel_prefetch();
            self.cache.remove_session(sess.cache_sid);
            true
        } else {
            false
        }
    }

    pub fn session_count(&self) -> usize {
        self.sessions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn aggregate_stats(&self) -> (u64, u64, u64, u64, u64) {
        let map = self.sessions.read().unwrap_or_else(|e| e.into_inner());
        let mut hits = 0;
        let mut misses = 0;
        let mut upstream = 0;
        let mut on_demand_fetches = 0;
        let mut on_demand_canceled = 0;
        for s in map.values() {
            hits += s.thumb_hits.load(Ordering::Relaxed);
            misses += s.thumb_misses.load(Ordering::Relaxed);
            upstream += s.upstream_requests.load(Ordering::Relaxed);
            on_demand_fetches += s.thumb_on_demand_fetches.load(Ordering::Relaxed);
            on_demand_canceled += s.thumb_on_demand_canceled.load(Ordering::Relaxed);
        }
        (hits, misses, upstream, on_demand_fetches, on_demand_canceled)
    }

    pub fn idle_duration(&self) -> Duration {
        self.last_activity
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .elapsed()
    }

    /// Reaps zombie sessions (e.g. from crashed/killed mpv instances) that have had no
    /// activity for `max_idle`, freeing their cached chunks including pinned edge chunks.
    pub fn reap_stale_sessions(&self, max_idle: Duration) -> usize {
        let stale_ids: Vec<u64> = {
            let map = self.sessions.read().unwrap_or_else(|e| e.into_inner());
            map.iter()
                .filter_map(|(&id, sess)| {
                    let idle = sess
                        .last_activity
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .elapsed();
                    if idle >= max_idle {
                        Some(id)
                    } else {
                        None
                    }
                })
                .collect()
        };
        if stale_ids.is_empty() {
            return 0;
        }
        let mut map = self.sessions.write().unwrap_or_else(|e| e.into_inner());
        let mut reaped = 0;
        for id in stale_ids {
            let still_stale = map.get(&id).is_some_and(|sess| {
                sess.last_activity
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .elapsed()
                    >= max_idle
            });
            if still_stale {
                if let Some(sess) = map.remove(&id) {
                    sess.mark_unregistered();
                    sess.cancel_prefetch();
                    self.cache.remove_session(sess.cache_sid);
                    reaped += 1;
                }
            }
        }
        reaped
    }
}
