# mpv-stream-cache

**简体中文** | [English](./README_EN.md)

让 Emby / 302 网盘等网络视频流也能丝滑使用 `thumbfast` 进度条缩略图的本地共享缓存方案（增强版 `thumbfast.lua` + Rust 本地 Range 代理 + Lua 协作脚本，支持 **Windows / macOS / Linux**），兼顾**零额外流量防 429 限速**与**下一集秒切预缓存**。

| 网络流悬停秒出缩略图 | 共享缓存统计 OSD（`show-stats`） |
| :---: | :---: |
| ![网络流缩略图预览](./assets/thumb-preview.jpg) | ![共享缓存统计 OSD](./assets/stats-osd.jpg) |

## 主要特性
- **增强版 `thumbfast` 网络流缩略图（覆盖原版即生效）**：
  - **零额外流量共享缓存出图**：主播放器与 `thumbfast` 共享本地 `127.0.0.1` 磁盘槽位缓存（`delete-on-close`，退出自动清理），默认 `cache_only` 模式仅从已缓存分块出图，绝不向 302 网盘发额外请求触发 429；也支持快捷键热切换为 `on_demand`（悬停未缓存区驻留后按需拉取关键帧）。
  - **静默预热 + 秒级 BGRA 帧缓存**：起播缓冲满 1.5s 后后台静默预热缩略图子进程，消除首次悬停冷启动延迟；已预览进度写入临时 BGRA 帧缓存，回扫 `<5ms` 零解码秒出。
  - **网络流快 seek、防抖、弱网自适应降级与防黑框自愈**：支持 `network_fast_seek_only` 跳过二次精确 seek、弱网慢响应时当前会话自动降级关键帧快 seek、鼠标悬停防抖与超时自动重启兜底，避免网络流缩略图卡死在黑框。
- **两阶段下一集后台预缓存（按域名黑白名单可控）**：只读探测播放列表下一集（绝不改写 mpv `playlist`，完整兼容 `embyToLocalPlayer` / `etlp` 进度回传与 50% 302 替换），起播 8 秒先预取片头与片尾索引，缓冲空闲后自动按 `max_cache_mb / 2` 扩展预取；切集走优先级 5 快路径跳过 `ytdl_hook` 毫秒级秒切。
- **断流自愈、直链过期提示与零子进程控制面**：周期心跳 + 提前 EOF 秒级探活，守护进程异常退出自动重启并原位无损重连；支持识别上游 `401`/`403`/`410` 直链过期并弹出节流 OSD 提示；LuaJIT 环境下优先直连本机 `127.0.0.1` Socket（零 `curl` 子进程开销），非 LuaJIT 自动回退 `curl`。

## 运行环境要求
- **mpv**：推荐使用 LuaJIT 构建以启用 `stream-cache-proxy` 本地 Socket 零子进程快路径及 Windows `thumbfast` 的 `direct_io=yes`。
- **`curl`（非 LuaJIT 回退需要）**：Windows 10/11 与 macOS 默认自带；LuaJIT 环境优先直连本机 Socket，无需频繁拉起 `curl`。
- **支持 `thumbfast` 协议的 OSC 皮肤（推荐）**：如 `uosc`、`modernz` 等（未装此类 OSC 时仍可享受切集预缓存，但无进度条缩略图 UI）。

## 安装方法（Windows / macOS / Linux）
1. 从 [GitHub Releases](https://github.com/PiliPili-Squad/mpv-stream-cache/releases) 下载对应平台的压缩包（或在源码目录执行 `cargo build --release`）：
   - Windows：`mpv-stream-cache-windows-x86_64.zip`
   - macOS（Apple Silicon）：`mpv-stream-cache-macos-arm64.tar.gz`
   - macOS（Intel）：`mpv-stream-cache-macos-x86_64.tar.gz`
   - Linux：`mpv-stream-cache-linux-x86_64.tar.gz`
2. 将压缩包内的 `bin/`、`scripts/`（**覆盖替换原版 `thumbfast.lua`**，若存在旧的 `scripts/thumbfast/` 子目录请先移除）与 `script-opts/` 直接平铺解压到 mpv 配置目录（**切勿多套一层压缩包文件夹**）：
   - Windows：若 `mpv.exe` 同级存在 `portable_config/` 目录，解压到 `portable_config/`；否则解压到 `%APPDATA%\mpv\`（确认最终路径为 `<配置目录>\bin\mpv-stream-cache.exe`）。
   - macOS / Linux：解压到 `~/.config/mpv/`。
3. macOS / Linux 请确认系统已安装 `curl` 并赋予可执行权限；macOS 首次运行未签名二进制还需解除 Gatekeeper 隔离：
   ```bash
   chmod +x ~/.config/mpv/bin/mpv-stream-cache
   # 仅 macOS 需要（解除系统“无法验证开发者”拦截）：
   xattr -d com.apple.quarantine ~/.config/mpv/bin/mpv-stream-cache
   ```
4. 无需修改 `uosc` / `modernz` 配置，直接播放网络视频即可生效。

## 可选快捷键（`input.conf`）
```conf
# 查看共享缓存代理实时统计（已缓存大小、缩略图命中率、上游请求数）
CTRL+SHIFT+s  script-message-to stream_cache_proxy show-stats

# 热切换缩略图策略（cache_only 仅已缓存 / on_demand 智能按需）
CTRL+SHIFT+t  script-message-to stream_cache_proxy toggle-thumb-policy
```

## 常用调优与排障提示
- **追求极致跟手速度**：在 `script-opts/thumbfast.conf` 中将 `network_fast_seek_only=yes`，跳过二次精确 seek，仅解码关键帧，进度条拖动跟手度显著提升。
- **严禁预加载下一集的 Emby 服**：在 `script-opts/stream_cache_proxy.conf` 中配置 `prefetch_deny_hosts=strict.example.com`（或用 `prefetch_allow_hosts` 仅对白名单域名开启），当前集缩略图不受影响。
- **磁盘与内存**：推荐在 `mpv.conf` 保持 `cache-on-disk = no` 避免双重写入 SSD；8GB 小内存机器可在 `stream_cache_proxy.conf` 中设 `main_demuxer_max_bytes=128MiB` 与 `main_demuxer_max_back_bytes=64MiB`。
- **排障方法**：播放 HTTP/HTTPS 视频时按 `` ` `` 打开控制台查看 `[stream_cache_proxy]` 日志；若出现 `stream-cache binary not found`，请检查 `bin/mpv-stream-cache.exe` 目录层级是否正确或是否被杀软拦截；本地文件与 `.m3u8`/`.mpd` 切片流默认不走代理。

<details>
<summary><b>展开查看 <code>script-opts/thumbfast.conf</code> 网络流增强配置项</b></summary>

| 配置项 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `network` | `yes` | 启用网络流缩略图（配合 `stream-cache-proxy` 实现零流量秒出） |
| `network_cached_only` | `yes` | `cache_only` 策略下仅在主进程已缓存进度区间内出图 |
| `network_fast_seek_only` | `no` | 设为 `yes` 跳过二次 `exact` 精确 seek，仅解码关键帧（显著提速） |
| `network_adaptive_fast_seek` | `no` | `network_fast_seek_only=no` 时，遇连续慢 seek 或卡死重启是否为当前会话自动降级关键帧快 seek（切集复位） |
| `network_seek_debounce_ms` | `120` | 网络流鼠标悬停防抖间隔（毫秒） |
| `network_prewarm` / `network_prewarm_min_cache_secs` | `yes` / `1.5` | 起播缓冲满指定秒数后静默预热缩略图子进程，消除冷启动延迟 |
| `network_uncached_dwell_ms` | `600` | `on_demand` 模式下鼠标在未缓存区驻留超过该时长（毫秒）才发起按需拉取 |
| `frame_cache_enabled` / `frame_cache_step` / `frame_cache_max` | `yes` / `2` / `64` | 当前视频秒级 BGRA 帧缓存开关、量化步长（秒）与最大缓存帧数（回扫 `<5ms`） |
| `hwdec` | `yes` | 启用硬解加速缩略图生成（低端显卡异常时可改为 `no`） |
| `direct_io` | `yes` | Windows 专用：通过 LuaJIT WinAPI 直写管道提速（非 LuaJIT 自动回退） |

</details>

<details>
<summary><b>展开查看 <code>script-opts/stream_cache_proxy.conf</code> 常用配置项</b></summary>

| 配置项 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `enabled` | `yes` | 是否启用本地共享缓存代理 |
| `port` | `17832` | 本地代理监听端口（仅绑定 `127.0.0.1`） |
| `max_cache_mb` | `1536` | 共享磁盘槽位缓存上限（MiB，按需占用、退出自动删除） |
| `idle_timeout_secs` | `5` | 无活跃会话后守护进程自动退出时间（秒） |
| `thumb_policy` | `cache_only` | `cache_only`（0 额外上游请求，防 429）或 `on_demand`（悬停未缓存区按需拉取） |
| `prefetch_next` | `yes` | 是否开启下一集后台两阶段预缓存 |
| `prefetch_next_mb` / `prefetch_next_idle_mb` | `16` / `768` | 首阶段预取片头 / 缓冲空闲后二阶段扩展上限（MiB，`0` 关闭二阶段） |
| `prefetch_delay_secs` | `8` | 起播后延迟多少秒再启动下一集预缓存 |
| `prefetch_deny_hosts` / `prefetch_allow_hosts` | 留空 | 按域名控制下一集预缓存（逗号分隔，自动匹配子域名，黑名单优先） |
| `main_demuxer_max_bytes` / `main_demuxer_max_back_bytes` | 留空 | 留空继承 `mpv.conf`；小内存机器可设为 `128MiB` / `64MiB` |

</details>

## 致谢与协议
- 本仓库原创 Rust 守护进程与 `scripts/stream-cache-proxy.lua` 采用 [MIT License](./LICENSE)。
- `scripts/thumbfast.lua` 基于 [po5/thumbfast](https://github.com/po5/thumbfast) 修改，继续遵循其原协议 **Mozilla Public License 2.0 (MPL-2.0)**（见文件头声明）。
