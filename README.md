# m3u8dl

猫抓（cat-catch）“数据发送” → 服务器下载 m3u8 / 直链，合并成 mp4。

## 核心需求

- **一个推送接口**：`POST /push?token=<token>`，请求体用猫抓默认 JSON（`{"action":"${action}","data":${data},"tabId":"${tabId}"}`）。
- **只写一个目录**：容器只挂载下载目录 `/download`，最终产物直接平铺：`/download/<名字>.mp4`。
- **下载中**：ffmpeg 写单个 `<名字>.part.mp4`；yt-dlp 回退的临时分片在 `.m3u8dl-tmp/<任务id>/`，完成后只把 `<名字>.mp4` 移到根目录。旧版散落在根目录的临时文件启动时会收进这个文件夹。
- **失败不删东西**：失败保留半成品和 `logs/<id>.log`，可在前端删除任务时清理。
- **前端**：`http://<服务器IP>:19990/` 无需验证，查看状态进度、继续断点任务、清除记录、删除/取消任务。

## 配置

复制 `conf/config.example.json` 为 `conf/config.json` 后按需修改：

| 键 | 说明 |
| --- | --- |
| `port` | 监听端口，默认 19990 |
| `token` | 推送令牌，猫抓地址里的 `?token=` |
| `download_dir` | 容器内下载根目录，固定 `/download` |
| `default_dir` | 可选，默认落到 `/download/<default_dir>/` |
| `workers` | 同时下载任务数，当前配置为 5；超出进入排队，改大后需重启 |
| `owner` | 产物属主，如 `1000:1000`（留空则不修改） |
| `max_duration` | ffmpeg 单任务最长内容秒数，防直播流（yt-dlp 回退不受此限制） |
| `stall_timeout` | 无进度多久判卡死 |
| `ytdlp_fallback` | ffmpeg 遇到源站 403 时，改用 `bin/yt-dlp` 重试 |
| `ytdlp_impersonate` | yt-dlp 浏览器指纹，默认 `chrome` |
| `ytdlp_concurrent` | yt-dlp 并发分片数 |
| `referer_map` | 缺 Referer 时按域名自动补，例如 `example-cdn.com → https://example.com/` |

## 前端

直接打开 `http://<服务器IP>:19990/`，不需要 token。页面每秒刷新，显示任务状态、进度、分辨率、大小、引擎和错误信息，适配手机屏幕。

- 删除正在下载/排队中的任务会先停止进程。
- 未完成的临时文件和日志会被清理。
- 已完成的 mp4 默认保留；删除弹窗里勾选「同时删除已完成的视频文件」才会删文件。
- 已中断且保留断点的 **yt-dlp 回退任务**会显示「继续」，从 `.m3u8dl-tmp/<任务id>/` 断点续下（`yt-dlp --continue`，不会重新下载已完成分片）。ffmpeg 普通任务暂不支持断点续传。
- 排队中的任务，以及正在下载的 **yt-dlp 回退任务**，会显示「暂停」；暂停后释放并发槽位，可让后面的任务先下，之后再点「继续」。暂停后的任务也可继续。
- 「清除记录」只清已完成/失败/无法继续的历史记录；正在下载和可继续的任务保留，已完成的 mp4 不会删除。

## 猫抓填法

设置 → 发送数据 → 发送地址：

```
http://<服务器IP>:19990/push?token=<token>
```

请求体保持猫抓默认。猫抓发来的 `requestHeaders`（Referer、Origin、Cookie 等）会传给下载器；想放进子目录就在地址后加 `&dir=番剧`（只支持相对路径，绝对路径会被忽略）。

Cloudflare 等源站若要求浏览器 TLS 指纹和 Referer，ffmpeg 会返回 403；此时会自动改用 yt-dlp（带 `--impersonate chrome`）重试，并按 `referer_map` 补 Referer。`.jpeg` 这类伪装成图片的 HLS 分片也能处理。

## 运行

1. 将适用于 Linux 的 `ffmpeg`、`ffprobe` 和 `yt-dlp` 可执行文件放入 `bin/` 目录并赋予执行权限。
2. 复制 `conf/config.example.json` 为 `conf/config.json`，设置推送 `token` 等配置。
3. 复制 `docker-compose.example.yml` 为 `docker-compose.yml`，修改下载目录挂载后启动。

容器 `m3u8dl`（`python:3.12-slim`）主要挂载：

```
/path/to/m3u8dl        → /opt/app
/path/to/downloads     → /download
/etc/localtime         → /etc/localtime:ro
```

改完配置后重启容器生效。
