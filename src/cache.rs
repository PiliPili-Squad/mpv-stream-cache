use bytes::Bytes;
use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

pub const CHUNK_SIZE: u64 = 1024 * 1024; // 1 MiB
pub const PIN_EDGE_CHUNKS: u64 = 4; // Pin first 4 MiB and last 4 MiB for instant container header/index reads
pub const MIN_FREE_DISK_BYTES: u64 = 2 * 1024 * 1024 * 1024; // 2 GiB safety floor

static INSTANCE_SEQ: AtomicU64 = AtomicU64::new(1);

fn lock_unpoisoned<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

pub trait DiskSpaceChecker: Send + Sync {
    fn available_bytes(&self, dir: &Path) -> Option<u64>;
}

pub struct OsDiskSpaceChecker;

#[cfg(windows)]
impl DiskSpaceChecker for OsDiskSpaceChecker {
    fn available_bytes(&self, dir: &Path) -> Option<u64> {
        use std::os::windows::ffi::OsStrExt;

        #[link(name = "kernel32")]
        extern "system" {
            fn GetDiskFreeSpaceExW(
                lp_directory_name: *const u16,
                lp_free_bytes_available_to_caller: *mut u64,
                lp_total_number_of_bytes: *mut u64,
                lp_total_number_of_free_bytes: *mut u64,
            ) -> i32;
        }

        let wide: Vec<u16> = dir
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let mut free_avail: u64 = 0;
        let mut total: u64 = 0;
        let mut total_free: u64 = 0;
        let ok = unsafe {
            GetDiskFreeSpaceExW(
                wide.as_ptr(),
                &mut free_avail,
                &mut total,
                &mut total_free,
            )
        };
        if ok != 0 {
            Some(free_avail)
        } else {
            None
        }
    }
}

#[cfg(unix)]
impl DiskSpaceChecker for OsDiskSpaceChecker {
    fn available_bytes(&self, dir: &Path) -> Option<u64> {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let c_path = CString::new(dir.as_os_str().as_bytes()).ok()?;
        let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
        if rc == 0 {
            let block_size = if stat.f_frsize > 0 {
                stat.f_frsize as u64
            } else {
                stat.f_bsize as u64
            };
            Some((stat.f_bavail as u64).saturating_mul(block_size))
        } else {
            None
        }
    }
}

#[cfg(all(not(windows), not(unix)))]
impl DiskSpaceChecker for OsDiskSpaceChecker {
    fn available_bytes(&self, _dir: &Path) -> Option<u64> {
        None
    }
}

#[cfg(windows)]
fn open_temp_cache_file(path: &Path) -> std::io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_FLAG_DELETE_ON_CLOSE: u32 = 0x0400_0000;
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(FILE_FLAG_DELETE_ON_CLOSE)
        .open(path)
}

#[cfg(not(windows))]
fn open_temp_cache_file(path: &Path) -> std::io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)?;
    let _ = std::fs::remove_file(path);
    Ok(file)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChunkKey {
    pub sid: u64,
    pub idx: u64,
}

struct SlotMeta {
    slot_idx: usize,
    len: usize,
    pinned: bool,
    gen: u64,
}

struct SlotBacking {
    file: Option<File>,
    #[cfg(test)]
    path: PathBuf,
    cache_dir: PathBuf,
    allocated_slots: usize,
    free_slots: Vec<usize>,
    degraded: bool,
    low_space_tripped: bool,
    min_free_bytes: u64,
    space_checker: Arc<dyn DiskSpaceChecker>,
    #[cfg(test)]
    inject_write_error: bool,
    #[cfg(test)]
    inject_read_error: bool,
}

impl SlotBacking {
    fn new(
        cache_dir: PathBuf,
        min_free_bytes: u64,
        space_checker: Arc<dyn DiskSpaceChecker>,
    ) -> Self {
        let pid = std::process::id();
        let seq = INSTANCE_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = cache_dir.join(format!("mpv-stream-cache-{pid}-{seq}.bin"));
        let (file, degraded) = match open_temp_cache_file(&path) {
            Ok(f) => (Some(f), false),
            Err(_) => (None, true),
        };
        Self {
            file,
            #[cfg(test)]
            path,
            cache_dir,
            allocated_slots: 0,
            free_slots: Vec::new(),
            degraded,
            low_space_tripped: false,
            min_free_bytes,
            space_checker,
            #[cfg(test)]
            inject_write_error: false,
            #[cfg(test)]
            inject_read_error: false,
        }
    }

    fn can_expand_slot(&mut self) -> bool {
        if self.degraded || self.file.is_none() {
            return false;
        }
        if self.min_free_bytes == 0 {
            self.low_space_tripped = false;
            return true;
        }
        match self.space_checker.available_bytes(&self.cache_dir) {
            Some(avail) if avail < self.min_free_bytes => {
                if !self.low_space_tripped {
                    eprintln!(
                        "mpv-stream-cache: low free disk space ({} MiB < {} MiB), pausing cache expansion",
                        avail / (1024 * 1024),
                        self.min_free_bytes / (1024 * 1024)
                    );
                    self.low_space_tripped = true;
                }
                false
            }
            _ => {
                self.low_space_tripped = false;
                true
            }
        }
    }

    fn write_slot(&mut self, slot_idx: usize, data: &[u8]) -> std::io::Result<()> {
        #[cfg(test)]
        if self.inject_write_error {
            return Err(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "injected disk write failure",
            ));
        }
        let file = self.file.as_mut().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::BrokenPipe, "cache file unavailable")
        })?;
        let offset = (slot_idx as u64).saturating_mul(CHUNK_SIZE);
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(data)?;
        Ok(())
    }

    fn read_slot(&mut self, slot_idx: usize, len: usize) -> std::io::Result<Bytes> {
        #[cfg(test)]
        if self.inject_read_error {
            return Err(std::io::Error::other("injected disk read failure"));
        }
        let file = self.file.as_mut().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::BrokenPipe, "cache file unavailable")
        })?;
        let offset = (slot_idx as u64).saturating_mul(CHUNK_SIZE);
        file.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; len];
        file.read_exact(&mut buf)?;
        Ok(Bytes::from(buf))
    }

    fn truncate_zero(&mut self) {
        self.allocated_slots = 0;
        self.free_slots.clear();
        if let Some(f) = self.file.as_mut() {
            let _ = f.set_len(0);
        }
    }

    fn mark_degraded(&mut self) {
        self.degraded = true;
        self.truncate_zero();
    }
}

struct CacheInner {
    entries: HashMap<ChunkKey, SlotMeta>,
    lru: VecDeque<(ChunkKey, u64)>,
    total_bytes: usize,
    max_bytes: usize,
    max_slots: usize,
    gen_counter: u64,
    backing: SlotBacking,
}

impl CacheInner {
    fn clear_all_entries(&mut self) {
        self.entries.clear();
        self.lru.clear();
        self.total_bytes = 0;
    }

    fn evict_one_lru(&mut self) -> Option<usize> {
        while let Some((cand_key, cand_gen)) = self.lru.pop_front() {
            let should_evict = match self.entries.get(&cand_key) {
                Some(e) => !e.pinned && e.gen == cand_gen,
                None => false,
            };
            if should_evict {
                if let Some(removed) = self.entries.remove(&cand_key) {
                    self.total_bytes = self.total_bytes.saturating_sub(removed.len);
                    return Some(removed.slot_idx);
                }
            }
        }
        None
    }
}

pub struct ChunkCache {
    inner: Mutex<CacheInner>,
}

impl ChunkCache {
    pub fn new(max_bytes: usize) -> Self {
        Self::new_with_config(
            max_bytes,
            std::env::temp_dir(),
            MIN_FREE_DISK_BYTES,
            Arc::new(OsDiskSpaceChecker),
        )
    }

    pub fn new_with_config(
        max_bytes: usize,
        cache_dir: PathBuf,
        min_free_bytes: u64,
        space_checker: Arc<dyn DiskSpaceChecker>,
    ) -> Self {
        let max_slots = if max_bytes == 0 {
            0
        } else {
            ((max_bytes as u64) / CHUNK_SIZE).max(1) as usize
        };
        let backing = SlotBacking::new(cache_dir, min_free_bytes, space_checker);
        Self {
            inner: Mutex::new(CacheInner {
                entries: HashMap::new(),
                lru: VecDeque::new(),
                total_bytes: 0,
                max_bytes,
                max_slots,
                gen_counter: 0,
                backing,
            }),
        }
    }

    pub fn is_edge_chunk(chunk_idx: u64, total_size: u64) -> bool {
        if chunk_idx < PIN_EDGE_CHUNKS {
            return true;
        }
        if total_size > 0 {
            let total_chunks = total_size.div_ceil(CHUNK_SIZE);
            if total_chunks <= PIN_EDGE_CHUNKS || chunk_idx >= total_chunks - PIN_EDGE_CHUNKS {
                return true;
            }
        }
        false
    }

    pub fn get(&self, sid: u64, idx: u64) -> Option<Bytes> {
        let mut inner = lock_unpoisoned(&self.inner);
        if inner.backing.degraded {
            return None;
        }
        let key = ChunkKey { sid, idx };
        let (slot_idx, len, pinned) = {
            let entry = inner.entries.get(&key)?;
            (entry.slot_idx, entry.len, entry.pinned)
        };

        let data = match inner.backing.read_slot(slot_idx, len) {
            Ok(b) => b,
            Err(_) => {
                if let Some(removed) = inner.entries.remove(&key) {
                    inner.total_bytes = inner.total_bytes.saturating_sub(removed.len);
                    inner.backing.free_slots.push(removed.slot_idx);
                    if inner.entries.is_empty() {
                        inner.backing.truncate_zero();
                    }
                }
                return None;
            }
        };

        if !pinned {
            inner.gen_counter += 1;
            let gen = inner.gen_counter;
            if let Some(entry) = inner.entries.get_mut(&key) {
                entry.gen = gen;
            }
            inner.lru.push_back((key, gen));
            compact_lru_if_needed(&mut inner);
        }

        Some(data)
    }

    pub fn put(&self, sid: u64, idx: u64, data: Bytes, pinned: bool) {
        let mut inner = lock_unpoisoned(&self.inner);
        if inner.backing.degraded || inner.max_slots == 0 || inner.max_bytes == 0 {
            return;
        }
        let new_len = data.len();
        if new_len == 0 || (new_len as u64) > CHUNK_SIZE || new_len > inner.max_bytes {
            return;
        }

        let key = ChunkKey { sid, idx };
        let mut reuse_slot = None;
        if let Some(old) = inner.entries.remove(&key) {
            inner.total_bytes = inner.total_bytes.saturating_sub(old.len);
            reuse_slot = Some(old.slot_idx);
        }

        // Enforce byte budget first, freeing slots from evicted non-pinned chunks
        while inner.total_bytes + new_len > inner.max_bytes {
            match inner.evict_one_lru() {
                Some(freed) => inner.backing.free_slots.push(freed),
                None => {
                    if let Some(slot) = reuse_slot {
                        inner.backing.free_slots.push(slot);
                    }
                    return;
                }
            }
        }

        // Acquire a physical slot without ever exceeding max_slots or expanding into low disk
        let (slot_idx, is_new_tail_slot) = if let Some(slot) = reuse_slot {
            (slot, false)
        } else if let Some(slot) = inner.backing.free_slots.pop() {
            (slot, false)
        } else if inner.backing.allocated_slots < inner.max_slots
            && inner.backing.can_expand_slot()
        {
            (inner.backing.allocated_slots, true)
        } else if let Some(evicted_slot) = inner.evict_one_lru() {
            (evicted_slot, false)
        } else {
            // Either all slots are pinned (R04) or disk free space is below threshold (R06)
            return;
        };

        if inner.backing.write_slot(slot_idx, &data).is_err() {
            inner.clear_all_entries();
            inner.backing.mark_degraded();
            return;
        }

        if is_new_tail_slot {
            inner.backing.allocated_slots += 1;
        }

        inner.gen_counter += 1;
        let gen = inner.gen_counter;
        inner.total_bytes += new_len;
        if !pinned {
            inner.lru.push_back((key, gen));
        }
        inner.entries.insert(
            key,
            SlotMeta {
                slot_idx,
                len: new_len,
                pinned,
                gen,
            },
        );
    }

    /// Offloads blocking disk read from Tokio async worker threads.
    pub async fn get_async(self: &Arc<Self>, sid: u64, idx: u64) -> Option<Bytes> {
        let cache = Arc::clone(self);
        tokio::task::spawn_blocking(move || cache.get(sid, idx))
            .await
            .ok()
            .flatten()
    }

    /// Offloads blocking disk write from Tokio async worker threads.
    pub async fn put_async(self: &Arc<Self>, sid: u64, idx: u64, data: Bytes, pinned: bool) {
        let cache = Arc::clone(self);
        let _ = tokio::task::spawn_blocking(move || cache.put(sid, idx, data, pinned)).await;
    }

    pub fn remove_session(&self, sid: u64) {
        let mut inner = lock_unpoisoned(&self.inner);
        let keys: Vec<ChunkKey> = inner
            .entries
            .keys()
            .copied()
            .filter(|k| k.sid == sid)
            .collect();
        for key in keys {
            if let Some(removed) = inner.entries.remove(&key) {
                inner.total_bytes = inner.total_bytes.saturating_sub(removed.len);
                inner.backing.free_slots.push(removed.slot_idx);
            }
        }
        if inner.entries.is_empty() {
            inner.lru.clear();
            inner.total_bytes = 0;
            inner.backing.truncate_zero();
        } else {
            compact_lru_if_needed(&mut inner);
        }
    }

    pub fn stats(&self) -> (usize, usize, usize) {
        let inner = lock_unpoisoned(&self.inner);
        (inner.total_bytes, inner.max_bytes, inner.entries.len())
    }

    #[cfg(test)]
    pub fn is_degraded(&self) -> bool {
        let inner = lock_unpoisoned(&self.inner);
        inner.backing.degraded
    }

    #[cfg(test)]
    pub fn is_low_space_tripped(&self) -> bool {
        let inner = lock_unpoisoned(&self.inner);
        inner.backing.low_space_tripped
    }

    #[cfg(test)]
    pub fn backing_file_path(&self) -> PathBuf {
        let inner = lock_unpoisoned(&self.inner);
        inner.backing.path.clone()
    }

    #[cfg(test)]
    pub fn backing_file_len(&self) -> u64 {
        let inner = lock_unpoisoned(&self.inner);
        inner
            .backing
            .file
            .as_ref()
            .and_then(|f| f.metadata().ok())
            .map(|m| m.len())
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub fn set_inject_write_error(&self, fail: bool) {
        let mut inner = lock_unpoisoned(&self.inner);
        inner.backing.inject_write_error = fail;
    }

    #[cfg(test)]
    pub fn set_inject_read_error(&self, fail: bool) {
        let mut inner = lock_unpoisoned(&self.inner);
        inner.backing.inject_read_error = fail;
    }
}

fn compact_lru_if_needed(inner: &mut CacheInner) {
    if inner.lru.len() > inner.entries.len() * 4 + 256 {
        let entries_ref = &inner.entries;
        let mut new_lru = VecDeque::with_capacity(inner.entries.len());
        for (k, g) in inner.lru.iter() {
            if let Some(e) = entries_ref.get(k) {
                if !e.pinned && e.gen == *g {
                    new_lru.push_back((*k, *g));
                }
            }
        }
        inner.lru = new_lru;
    }
}

/// Parses an HTTP `Range` header into inclusive `(start, end)` byte offsets.
/// Supports `bytes=start-`, `bytes=start-end`, and `bytes=-suffix`.
pub fn parse_range_header(header: Option<&str>, total_size: u64) -> Result<(u64, u64), ()> {
    if total_size == 0 {
        return Err(());
    }
    let Some(raw) = header else {
        return Ok((0, total_size - 1));
    };
    let raw = raw.trim();
    let spec = raw.strip_prefix("bytes=").ok_or(())?;
    // Only single range supported; take first if comma-separated
    let first = spec.split(',').next().ok_or(())?.trim();
    let (start_str, end_str) = first.split_once('-').ok_or(())?;

    if start_str.is_empty() {
        // Suffix range: bytes=-N
        let suffix: u64 = end_str.parse().map_err(|_| ())?;
        if suffix == 0 {
            return Err(());
        }
        let start = total_size.saturating_sub(suffix);
        Ok((start, total_size - 1))
    } else {
        let start: u64 = start_str.parse().map_err(|_| ())?;
        if start >= total_size {
            return Err(());
        }
        let end = if end_str.is_empty() {
            total_size - 1
        } else {
            let parsed_end: u64 = end_str.parse().map_err(|_| ())?;
            parsed_end.min(total_size - 1)
        };
        if end < start {
            return Err(());
        }
        Ok((start, end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;

    struct MockSpaceChecker {
        avail: AtomicU64,
    }

    impl MockSpaceChecker {
        fn new(avail: u64) -> Arc<Self> {
            Arc::new(Self {
                avail: AtomicU64::new(avail),
            })
        }
        fn set(&self, avail: u64) {
            self.avail.store(avail, Ordering::SeqCst);
        }
    }

    impl DiskSpaceChecker for MockSpaceChecker {
        fn available_bytes(&self, _dir: &Path) -> Option<u64> {
            Some(self.avail.load(Ordering::SeqCst))
        }
    }

    #[test]
    fn test_range_parsing() {
        assert_eq!(parse_range_header(None, 1000), Ok((0, 999)));
        assert_eq!(parse_range_header(Some("bytes=0-"), 1000), Ok((0, 999)));
        assert_eq!(parse_range_header(Some("bytes=100-199"), 1000), Ok((100, 199)));
        assert_eq!(parse_range_header(Some("bytes=900-5000"), 1000), Ok((900, 999)));
        assert_eq!(parse_range_header(Some("bytes=-200"), 1000), Ok((800, 999)));
        assert_eq!(parse_range_header(Some("bytes=-2000"), 1000), Ok((0, 999)));
        assert!(parse_range_header(Some("bytes=1000-"), 1000).is_err());
        assert!(parse_range_header(Some("bytes=500-400"), 1000).is_err());
    }

    #[test]
    fn test_r01_r02_r03_disk_slot_lru_pinning_and_truncate() {
        let checker = MockSpaceChecker::new(10 * 1024 * 1024 * 1024);
        let max_bytes = (3 * CHUNK_SIZE) as usize;
        let cache = ChunkCache::new_with_config(
            max_bytes,
            std::env::temp_dir(),
            MIN_FREE_DISK_BYTES,
            checker,
        );

        let full_chunk = |v: u8| Bytes::from(vec![v; CHUNK_SIZE as usize]);
        // R01: backing filename includes process PID
        let fname = cache
            .backing_file_path()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .to_string();
        assert!(
            fname.starts_with(&format!("mpv-stream-cache-{}-", std::process::id()))
                && fname.ends_with(".bin"),
            "unexpected cache filename: {fname}"
        );
        cache.put(1, 0, full_chunk(1), true); // pinned
        cache.put(1, 5, full_chunk(2), false);
        cache.put(1, 6, full_chunk(3), false);

        // R02: physical file strictly <= 3 * CHUNK_SIZE
        assert_eq!(cache.backing_file_len(), 3 * CHUNK_SIZE);

        // Touch chunk 5 so chunk 6 becomes oldest non-pinned
        assert_eq!(cache.get(1, 5).unwrap()[0], 2);

        // R03: adding chunk 7 evicts chunk 6 and overwrites its slot in-place without growing file
        cache.put(1, 7, full_chunk(4), false);
        assert_eq!(cache.backing_file_len(), 3 * CHUNK_SIZE);
        assert_eq!(cache.get(1, 0).unwrap()[0], 1);
        assert_eq!(cache.get(1, 5).unwrap()[0], 2);
        assert!(cache.get(1, 6).is_none());
        assert_eq!(cache.get(1, 7).unwrap()[0], 4);

        // R03: remove_session releases all slots and truncates file back to 0
        cache.remove_session(1);
        assert_eq!(cache.stats().0, 0);
        assert_eq!(cache.stats().2, 0);
        assert_eq!(cache.backing_file_len(), 0);
    }

    #[test]
    fn test_r02_r03_small_budget_zero_budget_and_partial_session_slot_reuse() {
        let checker = MockSpaceChecker::new(10 * 1024 * 1024 * 1024);

        // R02: max_bytes == 0 disables caching and keeps file length 0
        let zero_cache = ChunkCache::new_with_config(
            0,
            std::env::temp_dir(),
            MIN_FREE_DISK_BYTES,
            Arc::clone(&checker) as Arc<dyn DiskSpaceChecker>,
        );
        zero_cache.put(1, 0, Bytes::from(vec![1u8; 16]), false);
        assert_eq!(zero_cache.stats().2, 0);
        assert_eq!(zero_cache.backing_file_len(), 0);

        // R02: 0 < max_bytes < CHUNK_SIZE clamps max_slots >= 1 and enforces byte budget
        let small_cache = ChunkCache::new_with_config(
            64,
            std::env::temp_dir(),
            MIN_FREE_DISK_BYTES,
            Arc::clone(&checker) as Arc<dyn DiskSpaceChecker>,
        );
        small_cache.put(1, 0, Bytes::from(vec![7u8; 32]), false);
        assert_eq!(small_cache.get(1, 0).unwrap().len(), 32);
        assert!(small_cache.backing_file_len() <= CHUNK_SIZE);

        // R03: partial remove_session returns slots to free_slots without truncating and reuses them
        let multi = ChunkCache::new_with_config(
            (4 * CHUNK_SIZE) as usize,
            std::env::temp_dir(),
            MIN_FREE_DISK_BYTES,
            checker,
        );
        let full = |v: u8| Bytes::from(vec![v; CHUNK_SIZE as usize]);
        multi.put(1, 0, full(1), true);
        multi.put(2, 0, full(2), true);
        assert_eq!(multi.backing_file_len(), 2 * CHUNK_SIZE);

        // Remove only session 1: session 2 stays, file is NOT truncated, slot 0 is recycled
        multi.remove_session(1);
        assert_eq!(multi.stats().2, 1);
        assert_eq!(multi.backing_file_len(), 2 * CHUNK_SIZE);
        assert!(multi.get(1, 0).is_none());
        assert_eq!(multi.get(2, 0).unwrap()[0], 2);

        // Writing a new chunk for session 3 must reuse freed slot 0 without expanding file beyond 2 MiB
        multi.put(3, 0, full(3), true);
        assert_eq!(multi.backing_file_len(), 2 * CHUNK_SIZE);
        assert_eq!(multi.get(3, 0).unwrap()[0], 3);
    }

    #[test]
    fn test_r04_all_pinned_never_exceeds_max_slots() {
        let checker = MockSpaceChecker::new(10 * 1024 * 1024 * 1024);
        let cache = ChunkCache::new_with_config(
            (2 * CHUNK_SIZE) as usize,
            std::env::temp_dir(),
            MIN_FREE_DISK_BYTES,
            checker,
        );
        let full = |v: u8| Bytes::from(vec![v; CHUNK_SIZE as usize]);
        cache.put(1, 0, full(1), true);
        cache.put(1, 1, full(2), true);
        // All 2 slots are pinned; writing a 3rd chunk (pinned or unpinned) must be skipped
        cache.put(2, 0, full(3), true);
        cache.put(2, 5, full(4), false);

        assert_eq!(cache.stats().2, 2);
        assert_eq!(cache.backing_file_len(), 2 * CHUNK_SIZE);
        assert!(cache.get(2, 0).is_none());
        assert!(cache.get(2, 5).is_none());
        assert_eq!(cache.get(1, 0).unwrap()[0], 1);
        assert_eq!(cache.get(1, 1).unwrap()[0], 2);
    }

    #[test]
    fn test_r05_delete_on_close_leaves_zero_residue() {
        let checker = MockSpaceChecker::new(10 * 1024 * 1024 * 1024);
        let path = {
            let cache = ChunkCache::new_with_config(
                (2 * CHUNK_SIZE) as usize,
                std::env::temp_dir(),
                MIN_FREE_DISK_BYTES,
                checker,
            );
            cache.put(1, 0, Bytes::from(vec![9u8; 4096]), false);
            assert!(cache.get(1, 0).is_some());
            cache.backing_file_path()
        };
        assert!(!path.exists(), "temp cache file must be auto-deleted on drop/close");
    }

    #[test]
    fn test_r06_low_disk_space_blocks_expansion_but_allows_slot_reuse() {
        let checker = MockSpaceChecker::new(5 * 1024 * 1024 * 1024);
        let cache = ChunkCache::new_with_config(
            (4 * CHUNK_SIZE) as usize,
            std::env::temp_dir(),
            MIN_FREE_DISK_BYTES,
            Arc::clone(&checker) as Arc<dyn DiskSpaceChecker>,
        );
        let full = |v: u8| Bytes::from(vec![v; CHUNK_SIZE as usize]);
        cache.put(1, 5, full(1), false);
        assert_eq!(cache.backing_file_len(), CHUNK_SIZE);

        // Drop free disk space below 2 GiB safety threshold
        checker.set(MIN_FREE_DISK_BYTES - 1);
        // Writing a new chunk should reuse the existing non-pinned slot rather than expanding file
        cache.put(1, 6, full(2), false);
        assert_eq!(cache.backing_file_len(), CHUNK_SIZE);
        assert!(cache.get(1, 5).is_none());
        assert_eq!(cache.get(1, 6).unwrap()[0], 2);

        // R06: real OS disk space checker must return Some(> 0) on Windows temp dir
        #[cfg(windows)]
        {
            let avail = OsDiskSpaceChecker.available_bytes(&std::env::temp_dir());
            assert!(avail.is_some_and(|b| b > 0), "OsDiskSpaceChecker should report free bytes");
        }

        // If the only existing slot is pinned and disk is low, expansion is blocked completely
        cache.remove_session(1);
        checker.set(5 * 1024 * 1024 * 1024);
        cache.put(1, 0, full(7), true);
        cache.put(2, 0, full(9), true);
        assert_eq!(cache.backing_file_len(), 2 * CHUNK_SIZE);
        // Free session 2 slot, then drop disk space below threshold: free_slots reuse still succeeds
        cache.remove_session(2);
        checker.set(100);
        cache.put(3, 0, full(11), true);
        assert_eq!(cache.backing_file_len(), 2 * CHUNK_SIZE);
        assert_eq!(cache.get(3, 0).unwrap()[0], 11);
        // Now all 2 slots are pinned & free_slots empty; next expansion must be blocked & trip fuse
        cache.put(1, 1, full(8), true);
        assert_eq!(cache.backing_file_len(), 2 * CHUNK_SIZE);
        assert!(cache.get(1, 1).is_none());
        assert!(cache.is_low_space_tripped());
    }

    #[test]
    fn test_r07_write_and_read_io_errors_degrade_safely() {
        let checker = MockSpaceChecker::new(10 * 1024 * 1024 * 1024);
        let cache = ChunkCache::new_with_config(
            (2 * CHUNK_SIZE) as usize,
            std::env::temp_dir(),
            MIN_FREE_DISK_BYTES,
            checker,
        );
        cache.put(1, 5, Bytes::from(vec![5u8; 1024]), false);
        assert_eq!(cache.get(1, 5).unwrap().len(), 1024);

        // Read error: treated as cache miss and evicts corrupted entry without degrading whole cache
        cache.set_inject_read_error(true);
        assert!(cache.get(1, 5).is_none());
        assert_eq!(cache.stats().2, 0);
        assert!(!cache.is_degraded());
        cache.set_inject_read_error(false);

        // Write error (e.g. ENOSPC): degrades cache, truncates backing file, never panics
        cache.put(1, 6, Bytes::from(vec![6u8; 1024]), false);
        assert_eq!(cache.stats().2, 1);
        cache.set_inject_write_error(true);
        cache.put(1, 7, Bytes::from(vec![7u8; 1024]), false);
        assert!(cache.is_degraded());
        assert_eq!(cache.stats().2, 0);
        assert_eq!(cache.backing_file_len(), 0);
        assert!(cache.get(1, 6).is_none());

        // R07: once degraded, subsequent puts stay disabled even if write error clears
        cache.set_inject_write_error(false);
        cache.put(1, 8, Bytes::from(vec![8u8; 1024]), false);
        assert_eq!(cache.stats().2, 0);
        assert!(cache.get(1, 8).is_none());
    }

    #[test]
    fn test_r08_mutex_poison_recovery() {
        let cache = Arc::new(ChunkCache::new((2 * CHUNK_SIZE) as usize));
        let poisoned = Arc::clone(&cache);
        let _ = std::thread::spawn(move || {
            let _guard = poisoned.inner.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        assert!(cache.inner.is_poisoned());
        // Operations must recover cleanly from poisoned mutex without panicking
        cache.put(1, 0, Bytes::from(vec![42u8; 256]), false);
        assert_eq!(cache.get(1, 0).unwrap()[0], 42);
        assert_eq!(cache.stats().2, 1);
    }

    #[test]
    fn test_edge_chunk_detection() {
        let total = 20 * CHUNK_SIZE;
        assert!(ChunkCache::is_edge_chunk(0, total));
        assert!(ChunkCache::is_edge_chunk(3, total));
        assert!(!ChunkCache::is_edge_chunk(4, total));
        assert!(!ChunkCache::is_edge_chunk(15, total));
        assert!(ChunkCache::is_edge_chunk(16, total));
        assert!(ChunkCache::is_edge_chunk(19, total));
    }
}
