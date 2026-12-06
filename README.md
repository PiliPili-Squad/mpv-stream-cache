# mpv-stream-cache

**简体中文** | [English](./README_EN.md)

面向 Emby / 302 网盘等网络视频流的本地 HTTP Range 共享缓存代理（Rust 守护进程 + Lua 代理脚本 + 增强版 `thumbfast`，支持 **Windows / macOS / Linux**），解决网络播放悬停缩略图触发 429 限速与切集等待问题。

| 网络流悬停秒出缩略图 | 共享缓存统计 OSD（`show-stats`） |
| :---: | :---: |
| ![网络流缩略图预览](./assets/thumb-preview.jpg) | ![共享缓存统计 OSD](./assets/stats-osd.jpg) |

## 主要特性
- **零额外上游流量的已缓存缩略图**：主播放器与 `thumbfast` 共享本地 `127.0.0.1` 磁盘槽位缓存（`delete-on-close`，退出自动清理），`cache_only` 模式下绝不向 302 网盘发起额外请求。
- **两阶段下一集后台预缓存（支持按域名黑白名单开关）**：只读探测播放列表下一集（绝不改写 mpv `playlist`，完整兼容 `embyToLocalPlayer` / `etlp` 进度回传与 50% 302 直链替换），起播 8 秒先预取片头与片尾索引，当前集缓冲空闲后自动按 `max_cache_mb / 2` 预算扩展预取；切集通过优先级 5 快路径跳过 `ytdl_hook` 实现毫秒级秒切；可通过 `prefetch_deny_hosts` / `prefetch_allow_hosts` 对严禁预加载的 Emby 服务器精准关闭预缓存。
- **长时间暂停 / 断网自愈**：周期异步心跳防止活跃会话被误回收，守护进程意外退出或断网恢复时自动无感重建会话并同步刷新 `thumbfast`。

## 运行环境要求
- **mpv**：Windows 推荐使用 LuaJIT 构建以启用 `thumbfast.lua` 的 `direct_io=yes`。
- **`curl`（必需）**：Windows 10/11 与 macOS 系统默认自带；部分精简 Linux 发行版需自行安装 `curl`。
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

## 常用配置项（`script-opts/stream_cache_proxy.conf`）
| 配置项 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `enabled` | `yes` | 是否启用本地共享缓存代理 |
| `port` | `17832` | 本地代理监听端口（仅绑定 `127.0.0.1`） |
| `max_cache_mb` | `1536` | 共享磁盘槽位缓存上限（MiB，按需占用、退出自动删除） |
| `idle_timeout_secs` | `5` | 无活跃会话后守护进程自动退出时间（秒） |
| `thumb_policy` | `cache_only` | `cache_only`（0 额外上游请求，防 429）或 `on_demand`（悬停未缓存区按需拉取） |
| `prefetch_next` | `yes` | 是否开启下一集后台两阶段预缓存 |
| `prefetch_next_mb` / `prefetch_next_idle_mb` | `16` / `768` | 起播后首阶段预取片头大小 / 当前集缓冲空闲后二阶段扩展上限（MiB，`0` 关闭二阶段） |
| `prefetch_delay_secs` | `8` | 起播后延迟多少秒再启动下一集预缓存 |
| `prefetch_deny_hosts` / `prefetch_allow_hosts` | 留空 | 按域名控制下一集预缓存（逗号分隔，自动匹配子域名，黑名单优先） |
| `main_demuxer_max_bytes` / `main_demuxer_max_back_bytes` | 留空 | 留空继承 `mpv.conf`；小内存机器可设为 `128MiB` / `64MiB` |

## 推荐配置提示
- 若部分 Emby 服务器禁止预加载下一集，可在 `script-opts/stream_cache_proxy.conf` 中配置按域名黑白名单（逗号分隔，自动匹配子域名，黑名单优先）：
  ```ini
  # 对指定域名禁用下一集预缓存（当前集仍正常共享缓存出缩略图）
  prefetch_deny_hosts=strict.example.com,ban.example.org
  # 或仅对指定白名单域名开启下一集预缓存（留空表示除黑名单外全部开启）
  prefetch_allow_hosts=
  ```
- `mpv-stream-cache` 底层本身已是按需占用的磁盘槽位缓存，推荐在 `mpv.conf` 中保持 `cache-on-disk = no`，避免同一视频被双重写入 SSD。
- 若本机内存较小（如 8GB），可在 `script-opts/stream_cache_proxy.conf` 中设置 `main_demuxer_max_bytes=128MiB` 与 `main_demuxer_max_back_bytes=64MiB`，在省内存的同时通过本地代理毫秒级回拖已缓存进度。
- **排障提示**：播放 HTTP/HTTPS 网络视频时按 `` ` `` 打开控制台查看 `[stream_cache_proxy]` 日志；若出现 `stream-cache binary not found`，请检查 `bin/mpv-stream-cache.exe` 目录层级是否正确或是否被杀毒软件拦截；本地文件与 `.m3u8`/`.mpd` 切片流默认不走代理。

## 致谢与协议
- 本仓库原创 Rust 守护进程与 `scripts/stream-cache-proxy.lua` 采用 [MIT License](./LICENSE)。
- `scripts/thumbfast.lua` 基于 [po5/thumbfast](https://github.com/po5/thumbfast) 修改，继续遵循其原协议 **Mozilla Public License 2.0 (MPL-2.0)**（见文件头声明）。
