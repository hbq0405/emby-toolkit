# Docker 部署与升级

推荐 Docker Compose。下面的示例包含 OneStop Media（OSM）和 PostgreSQL，只对外发布默认媒体端口；所有示例密码均需自行替换。

::: tip 全功能永久免费 · 开箱即用
OSM 公开镜像直接提供全部软件功能，永久免费使用，无 Plus/Pro 捐赠门槛或授权卡密限制，拉取镜像启动即可开始使用。
:::

## Compose 示例

保存为 `compose.yml`：

```yaml
services:
  osm:
    image: hbq0405/osm:latest
    container_name: osm
    restart: unless-stopped
    init: true
    volumes:
      - ./local_data:/config
      - ./media:/strm
      # 使用容器自更新功能时再添加 Docker socket 映射
      # - /var/run/docker.sock:/var/run/docker.sock
      # 本地视频、音乐另加所需目录，例如：
      # - /你的媒体目录:/media
    environment:
      OSM_CONFIG_DIR: /config
      # 首次部署媒体端口；已有后台配置优先，host 模式无端口映射。
      OSM_MEDIA_PORT: "${OSM_MEDIA_PORT:-8097}"
      # 仅在首次部署且库内尚无管理员时生效；密码留空则自动生成随机初始密码并输出到容器日志。
      OSM_ADMIN_USERNAME: admin
      OSM_ADMIN_PASSWORD: ""
      PUID: 0
      PGID: 0
      UMASK: "022"
      DB_HOST: db
      DB_PORT: 5432
      DB_USER: osm
      DB_PASSWORD: change-this-database-password
      DB_NAME: osm
      OSM_CONTAINER_NAME: osm
      OSM_DOCKER_IMAGE: hbq0405/osm:latest
      TZ: Asia/Shanghai
    ports:
      - "${OSM_MEDIA_PORT:-8097}:${OSM_MEDIA_PORT:-8097}"
    depends_on:
      db:
        condition: service_healthy
    healthcheck:
      test: ["CMD", "curl", "-fsS", "--max-time", "3", "http://127.0.0.1:5257/api/health"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 10m

  db:
    image: postgres:16-alpine
    container_name: osm-db
    restart: unless-stopped
    environment:
      POSTGRES_USER: osm
      POSTGRES_PASSWORD: change-this-database-password
      POSTGRES_DB: osm
    volumes:
      - postgres_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U osm -d osm"]
      interval: 10s
      timeout: 5s
      retries: 5

volumes:
  postgres_data:
```

数据库密码在两个服务中必须一致。`PUID`/`PGID` 改为拥有配置和媒体目录读写权限的用户与用户组（镜像未指定时默认 `10001:10001`）。`OSM_ADMIN_USERNAME`（默认 `admin`）与 `OSM_ADMIN_PASSWORD` 仅在首次部署且库内尚无管理员账号时生效；`OSM_ADMIN_PASSWORD` 留空时首次启动会生成随机初始密码并写入容器日志，已有管理员账号不会被覆盖。也支持直接通过 `DATABASE_URL` 连接既有 PostgreSQL。

此示例可直接拉取公开镜像部署，不需要访问新版私有源码仓库。

## 从 ETKN 原地升级到 OSM

OSM 完全兼容 ETKN 的数据库结构、`/config` 配置卷和旧 Compose 环境变量：

1. **提前手动备份**：正常启动升级**不会自动备份**。切换前请先备份 PostgreSQL 数据库和 `/config` 目录，并保留旧版 ETKN 镜像标签作为回退材料。
2. **保留原有配置与数据卷**：继续使用原有的 `DB_HOST`、`DB_PORT`、`DB_USER`、`DB_PASSWORD`、`DB_NAME`（如原库名为 `etkn`，直接保留即可）、`ETKN_MEDIA_PORT`、`ETKN_CONFIG_DIR`、`PUID`/`PGID`/`UMASK`、`/config` 挂载及 PostgreSQL 数据卷。
3. **更换镜像并更新容器**：将服务镜像改为 `hbq0405/osm:latest`（如使用容器自更新，同步把 `DOCKER_IMAGE_NAME` 或 `OSM_DOCKER_IMAGE` 改为 `hbq0405/osm:latest`），然后拉取并重建容器。
4. **自动迁移上线**：OSM 启动时会自动识别兼容的 ETKN 迁移账本并执行待应用的结构变更，迁移成功后开放 HTTP 服务。

::: warning 兼容提示
- 升级后旧版 ETKN 容器应停止并移除，避免两个容器同时连接同一数据库或处理同一待整理目录。
- `OSM_*` 环境变量与旧版 `ETKN_*` / `CONTAINER_NAME` / `DOCKER_IMAGE_NAME` 同时存在时，以 `OSM_*` 优先。
:::

### 内置 PT 与新版镜像

当前镜像已移除 Python 运行环境，旧 Compose 中依赖 `python` 的健康检查需改为上方 `curl` 示例。外部 MP 集成也已移除，请按 [内置 PT 教程](/zh/guide/pt) 配置站点与下载器；使用本地下载文件时，另将下载目录挂载到 OSM。

集成凭据会加密保存。默认密钥在 `/config/.credential.key`，请把数据库与配置卷一起备份和恢复；若自定义 `OSM_CREDENTIAL_KEY`，也应妥善保留该密钥。

## 启动和登录

```bash
docker compose up -d
docker compose ps
docker compose logs --tail=100 osm
```

打开 `http://服务器IP:8097/web/`，登录后通过管理入口或 `/profile` 进入后台。全新部署如将 `OSM_ADMIN_PASSWORD` 留空，可在 `docker compose logs osm` 中查看首次启动输出的随机初始密码。公开健康检查为 `http://服务器IP:8097/api/health`。

容器内部健康检查访问 `127.0.0.1:5257`，这是内部兼容与自更新 API 上游，不代表还要对外映射 `5257` 端口。

## 持久化目录

| 容器位置 | 用途 |
| --- | --- |
| `/config` | 授权辅助文件、凭据加密密钥 `.credential.key`、用户头像、图片、Telegram 会话及运行数据；默认播放缓存在其子目录 |
| `/strm` | 示例媒体主目录，保存生成的 STRM、外挂字幕等内容 |
| PostgreSQL 数据卷 | 保存用户、配置、媒体、任务、订阅、Trakt 状态与整理记录 |
| 自选本地媒体挂载 | 已有视频、家庭视频、音乐与 MV；设置中使用容器内路径 |

媒体目录需要写外挂字幕或歌词时必须可写。播放缓存默认 `/config/playback-cache`，容量单独配置；可映射到其他磁盘，见 [内网缓存与转码](/zh/guide/playback-cache)。

## 修改端口

- **首次 bridge 部署**：例如改成 `18097`，同时把 `OSM_MEDIA_PORT` 和两端映射改成 `18097`。
- **已有配置**：后台保存的媒体端口优先于环境变量。先核对后台配置，再同步容器映射与客户端地址。
- **host 模式**：不写 `ports`，确保实际监听端口没有被占用；数据库地址按所选网络调整。

OSM 访问地址填客户端可达的服务器地址。STRM 使用该地址与媒体端口组合，不能填容器内环回地址。需要域名与 HTTPS 时见 [外部反向代理](/zh/guide/reverse-proxy)。

## 日常版本更新

先备份数据库、`/config` 和媒体目录，再执行：

```bash
docker compose pull
docker compose up -d
docker compose ps
```

不要通过删除数据库卷或 `/config` 来解决一般升级问题。出现错误时，保留日志并查看 [常见问题与故障排查](/zh/faq/troubleshooting)。

## 可选硬件转码

OSM 镜像内置 FFmpeg 9.1 与常用硬件驱动支持。宿主机具备可用的 GPU 与驱动时，再添加相应设备映射；Intel 常见为 `/dev/dri:/dev/dri`。设备映射与转码开关是两步，完成后还要验证真实编码路径和播放效果，见 [内网缓存与转码](/zh/guide/playback-cache)。
