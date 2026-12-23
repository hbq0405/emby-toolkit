# 快速开始

先让第一部影片可以播放，再逐步开启订阅、Trakt、洗版和自动化。本页按 2026 年 12 月的统一入口说明，适用于 OneStop Media（OSM）。

::: tip 软件全功能永久免费
OneStop Media（OSM）软件一站式全功能永久免费使用，无 Plus/Pro 捐赠门槛、无授权卡密限制，部署完成即可开箱体验全部核心能力。
:::

## 1. 准备并启动（或从 ETKN 升级）

准备 Docker / Docker Compose、可持久化的配置与媒体目录。默认部署带 PostgreSQL，不需要另装 Emby。

- **全新部署**：复制 [Docker 部署与升级](/zh/guide/docker) 中的 Compose 示例，修改数据库密码后启动。
- **从 ETKN 原地升级**：先手动备份 PostgreSQL 和 `/config`，保持原数据库配置与数据卷不变，将镜像改为 `hbq0405/osm:latest` 后更新容器，OSM 会自动识别兼容账本并完成迁移。

```bash
docker compose up -d
docker compose ps
docker compose logs --tail=100 osm
```

## 2. 打开统一入口

```text
网页客户端：http://服务器IP:8097/web/
管理与个人中心：http://服务器IP:8097/profile
```

`8097` 是新部署默认媒体端口，管理页面、API 与媒体服务共用此入口。已有配置使用保存的端口，不要仅因示例写了 `8097` 就修改正在使用的端口。`5257` 是容器内 API 上游，不再要求对外发布。

使用 OSM 管理员账号登录（全新部署按 `OSM_ADMIN_USERNAME`（默认 `admin`）创建初始管理员，`OSM_ADMIN_PASSWORD` 留空时在首次启动的容器日志中查看随机初始密码，随后在个人中心修改；从 ETKN 升级的实例沿用原管理员及所有用户账号）。如忘记管理员密码，可在登录页生成一次性重置码并在容器日志中查看。

## 3. 选择你的起步路线

| 已有内容 | 先做什么 | 需要什么 |
| --- | --- | --- |
| 115 网盘影视 | 服务授权 → 115；配置待整理、目标目录和整理规则 | 115 授权、TMDb 数据源、本地 STRM 目录 |
| 已有本地影视 | 映射媒体目录；配置媒体来源并刷新入库 | 容器可读取的路径、影视元数据配置 |
| 家庭视频 | 创建视频型指定路径媒体库并刷新 | 可读取的目录，无需强行匹配 TMDb |
| 本地音乐与 MV | 创建音乐型指定路径媒体库并刷新（支持网易云刮削与 MV 原声同步） | 音频/MV 文件和尽量完整的标签 |
| 本地照片与相册 | 创建照片型指定路径媒体库并按需下载照片 AI 组件 | 容器可读取的照片目录，见 [照片库与 AI 整理](/zh/guide/photos) |

云盘和本地影视的目录含义不同。115 目录使用网盘目录选择器，本地目录填写容器路径，具体步骤见 [首次配置](/zh/guide/first-run)。

## 4. 验证第一部影片

1. 小范围提交一部电影或少量分集。
2. 在任务中心检查识别、整理、元数据、媒体信息与发布结果。
3. 到网页客户端搜索影片，打开详情并播放。
4. 检查画面、声音、字幕，以及退出后的续播进度。

生成 STRM 或“转存成功”只是一个阶段，最终入库与真实播放都需要分别确认。

## 5. 按需继续

- 无 IPv4 公网外网访问：[一键配置网络穿透与 Cloudflare 307 重定向](/zh/guide/network-traversal)。
- 手机与平板观看：[安装 iOS / iPadOS 客户端（当前需自签安装）](/zh/guide/ios-client)。
- 电视观看：[安装 Android TV 客户端](/zh/guide/tv-client)。
- 观看记录联通：[配置 Trakt 同步与推荐](/zh/guide/trakt)。
- 下载与追更：[共享资源中心](/zh/guide/shared-resource)、[订阅中心](/zh/guide/subscribe-assistant)。
- 兼容播放：[内网缓存与转码](/zh/guide/playback-cache)。
- 观看与听歌体验：[字幕翻译](/zh/guide/subtitles)、[弹幕](/zh/guide/danmaku)、[音乐与 MV](/zh/guide/music)。

请勿让旧版 ETK/ETKN 容器与 OSM 同时操作同一个数据库或同一个待整理目录。
