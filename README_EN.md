# mpv-stream-cache

[简体中文](./README.md) | **English**

A local HTTP Range shared-cache proxy for mpv network streams such as Emby / 302 cloud storage (Rust daemon + Lua proxy script + enhanced `thumbfast`, supporting **Windows / macOS / Linux**). Eliminates 429 rate-limit issues when hovering thumbnails and enables instant next-episode switching.

| Cached Network Thumbnail Preview | Shared Cache Stats OSD (`show-stats`) |
| :---: | :---: |
| ![Thumbnail Preview](./assets/thumb-preview.jpg) | ![Cache Stats OSD](./assets/stats-osd.jpg) |

## Features
- **Zero-Traffic Cached Thumbnails**: Shares a local `127.0.0.1` disk-slot cache (`delete-on-close`, zero leftover files on exit) between main playback and `thumbfast`. In `cache_only` mode, thumbnails never issue extra upstream requests.
- **Two-Stage Next-Episode Prefetching (with Per-Domain Allow/Deny Lists)**: Read-only next-playlist detection (never mutates mpv's playlist, keeping `embyToLocalPlayer` / `etlp` progress sync and 50% 302 redirect replacement intact). Prefetches head + tail index after 8s, then expands up to `max_cache_mb / 2` once the current episode's demuxer cache becomes idle. Uses a priority-5 `on_load` fast path before `ytdl_hook` for millisecond episode switches, and supports `prefetch_deny_hosts` / `prefetch_allow_hosts` to disable prefetching on strict Emby servers.
- **Long-Pause & Disconnect Self-Healing**: Periodic async heartbeats prevent active sessions from expiring while paused/minimized, with automatic daemon/session recovery and `thumbfast` worker refresh.

## Requirements
- **mpv**: LuaJIT-enabled build is recommended on Windows for `thumbfast`'s `direct_io=yes`.
- **`curl` (Required)**: Pre-installed on Windows 10/11 and macOS; install `curl` manually on minimal Linux distros.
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

## Common Configuration (`script-opts/stream_cache_proxy.conf`)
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

## Recommended Config Tips
- If certain Emby servers forbid next-episode preloading, configure per-domain rules in `script-opts/stream_cache_proxy.conf` (comma-separated, automatically matches subdomains, deny list takes precedence):
  ```ini
  # Disable next-episode prefetching on specific domains (current episode thumbnails still work)
  prefetch_deny_hosts=strict.example.com,ban.example.org
  # Or restrict prefetching strictly to allowlisted domains (empty = allow all except deny list)
  prefetch_allow_hosts=
  ```
- Because `mpv-stream-cache` already uses an on-demand disk-slot cache, keeping `cache-on-disk = no` in `mpv.conf` is recommended to avoid writing the same stream to your SSD twice.
- On low-RAM machines (e.g. 8GB), set `main_demuxer_max_bytes=128MiB` and `main_demuxer_max_back_bytes=64MiB` in `script-opts/stream_cache_proxy.conf` to cap mpv memory while still seeking back instantly via the local proxy cache.
- **Troubleshooting**: Press `` ` `` during HTTP/HTTPS playback to inspect `[stream_cache_proxy]` console logs. `stream-cache binary not found` indicates a misplaced `bin/mpv-stream-cache(.exe)` path or antivirus quarantine; local files and `.m3u8`/`.mpd` streams are intentionally bypassed.

## Credits & License
- The original Rust daemon and `scripts/stream-cache-proxy.lua` are licensed under the [MIT License](./LICENSE).
- `scripts/thumbfast.lua` is a modified derivative of [po5/thumbfast](https://github.com/po5/thumbfast) and remains under the **Mozilla Public License 2.0 (MPL-2.0)**.
