# mpv-stream-cache

[简体中文](./README.md) | **English**

Bring smooth, zero-extra-traffic `thumbfast` timeline thumbnails to mpv network streams such as Emby and 302 cloud storage (enhanced `thumbfast.lua` + Rust local HTTP Range cache daemon + Lua proxy script, supporting **Windows / macOS / Linux**), preventing 429 rate limits while enabling instant next-episode switching.

| Cached Network Thumbnail Preview | Shared Cache Stats OSD (`show-stats`) |
| :---: | :---: |
| ![Thumbnail Preview](./assets/thumb-preview.jpg) | ![Cache Stats OSD](./assets/stats-osd.jpg) |

## Features
- **Enhanced `thumbfast` for Network Streams (Drop-In Replacement)**:
  - **Zero-Traffic Shared-Cache Thumbnails**: Main playback and `thumbfast` share a local `127.0.0.1` disk-slot cache (`delete-on-close`, zero leftover files on exit). Default `cache_only` mode serves thumbnails exclusively from cached ranges with zero extra upstream requests; hot-switch to `on_demand` anytime for dwell-triggered keyframe fetching on uncached ranges.
  - **Silent Prewarm + Sub-5ms BGRA Frame Cache**: Silently prewarms the thumbnail worker once 1.5s is buffered to eliminate cold-start delay, and caches decoded BGRA frames per timestamp slot for `<5ms` zero-decode scrubbing on revisit.
  - **Fast Keyframe Seek, Adaptive Weak-Network Fallback & Anti-Black-Box Recovery**: Supports `network_fast_seek_only` to skip secondary exact seeks, automatic per-session keyframe fast-seek fallback on slow network responses, mouse-hover debouncing, and automatic stall recovery.
- **Two-Stage Next-Episode Prefetching (with Per-Domain Allow/Deny Lists)**: Read-only next-playlist detection (never mutates mpv's playlist, keeping `embyToLocalPlayer` / `etlp` progress sync and 50% 302 redirect replacement intact). Prefetches head + tail index after 8s, then expands up to `max_cache_mb / 2` once the current episode's demuxer cache becomes idle; uses a priority-5 `on_load` fast path before `ytdl_hook` for millisecond episode switches.
- **Self-Healing, Expired-Link OSD Alerts & Zero-Subprocess Control Path**: Periodic heartbeats + premature-EOF fast probing restart the daemon and reload in-place cleanly; detects expired upstream links (`401`/`403`/`410`) with throttled OSD alerts; uses native LuaJIT loopback TCP sockets on `127.0.0.1` (transparently falling back to `curl` on non-LuaJIT builds).

## Requirements
- **mpv**: LuaJIT-enabled build is recommended for `stream-cache-proxy`'s zero-subprocess loopback socket fast path and Windows `thumbfast` `direct_io=yes`.
- **`curl` (Fallback for non-LuaJIT builds)**: Pre-installed on Windows 10/11 and macOS; LuaJIT builds talk to `127.0.0.1` directly via native sockets.
- **`thumbfast`-compatible OSC (Recommended)**: e.g., `uosc` or `modernz` (without one, next-episode prefetching still works, but no timeline thumbnail UI is displayed).

## Installation (Windows / macOS / Linux)
1. Download the archive for your platform from [GitHub Releases](https://github.com/PiliPili-Squad/mpv-stream-cache/releases) (or build locally with `cargo build --release`):
   - Windows: `mpv-stream-cache-windows-x86_64.zip`
   - macOS (Apple Silicon): `mpv-stream-cache-macos-arm64.tar.gz`
   - macOS (Intel): `mpv-stream-cache-macos-x86_64.tar.gz`
   - Linux: `mpv-stream-cache-linux-x86_64.tar.gz`
2. Extract `bin/`, `scripts/` (**replacing stock `thumbfast.lua`** and removing any legacy `scripts/thumbfast/` folder), and `script-opts/` directly into your mpv config directory (**do not nest an extra archive root folder**):
   - Windows: use `portable_config/` next to `mpv.exe` if present, otherwise `%APPDATA%\mpv\` (verify `<config_dir>\bin\mpv-stream-cache.exe` exists).
   - macOS / Linux: `~/.config/mpv/`.
3. On macOS/Linux, ensure `curl` is installed and mark the binary executable; on macOS, also clear the Gatekeeper quarantine attribute for unsigned binaries:
   ```bash
   chmod +x ~/.config/mpv/bin/mpv-stream-cache
   # macOS only (clears "unverified developer" Gatekeeper block):
   xattr -d com.apple.quarantine ~/.config/mpv/bin/mpv-stream-cache
   ```
4. Works out of the box with `uosc` / `modernz` — no OSC changes required.

## Optional Keybindings (`input.conf`)
```conf
# Show live cache stats OSD (cached size, thumbnail hits/misses, upstream requests)
CTRL+SHIFT+s  script-message-to stream_cache_proxy show-stats

# Hot-switch thumbnail policy (cache_only / on_demand)
CTRL+SHIFT+t  script-message-to stream_cache_proxy toggle-thumb-policy
```

## Tuning & Troubleshooting Tips
- **Snappiest Scrubbing**: Set `network_fast_seek_only=yes` in `script-opts/thumbfast.conf` to skip secondary exact seeks and decode keyframes only.
- **Strict Emby Servers**: Set `prefetch_deny_hosts=strict.example.com` (or use `prefetch_allow_hosts`) in `script-opts/stream_cache_proxy.conf` to disable next-episode prefetching while keeping current-episode thumbnails working.
- **Disk & RAM**: Keep `cache-on-disk = no` in `mpv.conf` to avoid writing streams twice to SSD; on 8GB RAM machines, set `main_demuxer_max_bytes=128MiB` and `main_demuxer_max_back_bytes=64MiB`.
- **Troubleshooting**: Press `` ` `` during HTTP/HTTPS playback to inspect `[stream_cache_proxy]` console logs. `stream-cache binary not found` indicates a misplaced `bin/mpv-stream-cache(.exe)` path or antivirus quarantine; local files and `.m3u8`/`.mpd` streams are intentionally bypassed.

<details>
<summary><b>Expand <code>script-opts/thumbfast.conf</code> Network Enhancement Options</b></summary>

| Option | Default | Description |
| :--- | :--- | :--- |
| `network` | `yes` | Enable thumbnails on network streams (zero-traffic via `stream-cache-proxy`) |
| `network_cached_only` | `yes` | Restrict thumbnails to cached ranges in `cache_only` mode |
| `network_fast_seek_only` | `no` | Set `yes` to skip secondary `exact` seeks and decode keyframes only (faster scrubbing) |
| `network_adaptive_fast_seek` | `no` | When `network_fast_seek_only=no`, auto-fallback to keyframe fast seek for the current session after slow seeks or stalls (resets on next file) |
| `network_seek_debounce_ms` | `120` | Hover debounce interval on network streams (ms) |
| `network_prewarm` / `network_prewarm_min_cache_secs` | `yes` / `1.5` | Silently prewarm worker once buffered duration reaches threshold |
| `network_uncached_dwell_ms` | `600` | Dwell duration (ms) on uncached ranges before triggering `on_demand` fetch |
| `frame_cache_enabled` / `frame_cache_step` / `frame_cache_max` | `yes` / `2` / `64` | Per-video BGRA frame LRU cache toggle, step (sec), and max frames (`<5ms` revisit) |
| `hwdec` | `yes` | Enable hardware decoding for thumbnails (set `no` if low-end GPU issues occur) |
| `direct_io` | `yes` | Windows only: write IPC pipe via LuaJIT WinAPI (auto-falls back on non-LuaJIT) |

</details>

<details>
<summary><b>Expand <code>script-opts/stream_cache_proxy.conf</code> Common Options</b></summary>

| Option | Default | Description |
| :--- | :--- | :--- |
| `enabled` | `yes` | Enable/disable the local shared cache proxy |
| `port` | `17832` | Local bind port (`127.0.0.1` only) |
| `max_cache_mb` | `1536` | Disk-slot shared cache budget in MiB (`delete-on-close`) |
| `idle_timeout_secs` | `5` | Daemon auto-exit idle timeout when no sessions remain (seconds) |
| `thumb_policy` | `cache_only` | `cache_only` (zero extra upstream traffic) or `on_demand` (fetch uncached ranges on dwell) |
| `prefetch_next` | `yes` | Enable two-stage background prefetching for the next playlist item |
| `prefetch_next_mb` / `prefetch_next_idle_mb` | `16` / `768` | Stage-1 head prefetch / Stage-2 idle expansion target in MiB (`0` disables Stage 2) |
| `prefetch_delay_secs` | `8` | Delay after playback start before prefetching the next episode |
| `prefetch_deny_hosts` / `prefetch_allow_hosts` | empty | Per-domain next-episode prefetch filter (comma-separated, matches subdomains, deny wins) |
| `main_demuxer_max_bytes` / `main_demuxer_max_back_bytes` | empty | Leave empty to inherit `mpv.conf`; low-RAM machines can set `128MiB` / `64MiB` |

</details>

## Credits & License
- The original Rust daemon and `scripts/stream-cache-proxy.lua` are licensed under the [MIT License](./LICENSE).
- `scripts/thumbfast.lua` is a modified derivative of [po5/thumbfast](https://github.com/po5/thumbfast) and remains under the **Mozilla Public License 2.0 (MPL-2.0)**.
