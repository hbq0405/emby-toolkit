# 功能一览

按 2026 年 12 月 24 日的 OneStop Media（OSM）实现梳理。先按目标进入教程，再根据实际需求和用户权限模板启用所需功能。

::: tip 软件一站式全功能永久免费
OneStop Media（OSM）软件全部核心能力均**永久免费开放**，无 Plus/Pro 捐赠门槛、无授权卡密限制、无媒体库数量上限，开箱即用。
:::

## 观看与聆听

| 功能 | 能做什么 | 教程 |
| --- | --- | --- |
| 网页客户端 | 海报墙、续播、文件夹浏览与连播、画面旋转、人物/音乐搜索、版本/音轨/字幕与质量 | [网页客户端](/zh/guide/web-client) |
| iOS / iPadOS | 原生 SwiftUI 双端自适应，硬解 HDR/杜比视界、蓝光 ISO、ASS/PGS 字幕、AI 实时翻译、弹幕、画中画、音乐与多账号隔离（当前需自签安装） | [iOS / iPadOS 客户端](/zh/guide/ios-client) |
| Android TV | 遥控器浏览、多用户、分集、原盘相关播放、收藏、进度同步与更新 | [Android TV 客户端](/zh/guide/tv-client) |
| 音乐与 MV | 推荐、专辑、歌手、歌曲、MV 原声同步、实时频谱、网易云刮削、语种筛选与个人歌单 | [音乐库、歌单与 MV](/zh/guide/music) |
| 照片库与 AI | 人脸识别聚类、离线地理定位与位置补全、中文语义搜索、幻灯片实时美化（配乐）与 WebGPU AI 修复 | [照片库与 AI 整理](/zh/guide/photos) |
| Trakt 同步与推荐 | 免自建应用绑定、播放自动 Scrobble、手动双向全量历史、推荐导入待订阅 | [Trakt 同步与推荐](/zh/guide/trakt) |
| 内网缓存 | 边下载边播放、断点保留、容量回收与有条件的下一集预取 | [缓存与转码](/zh/guide/playback-cache) |
| 官方客户端转码 | 按格式与画质需要适配，设置默认质量、帧率和色调映射 | [缓存与转码](/zh/guide/playback-cache) |
| 字幕 | 默认优先级、文本 AI 翻译、简繁、双语、完整外挂与中心复用 | [字幕与翻译](/zh/guide/subtitles) |
| 弹幕 | 内置平台、自定义弹弹兼容 API、播放器显示调节 | [弹幕](/zh/guide/danmaku) |
| 播放观测 | 当前会话、来源、转码信息、历史与统计 | [播放中心](/zh/guide/playback) |

## 获取、整理与追更

| 功能 | 能做什么 | 教程 |
| --- | --- | --- |
| 115 网盘 | OpenAPI/Cookie 授权（含自动刷新）、目录、整理与 STRM | [115 网盘](/zh/guide/p115) |
| 共享资源 | 影视/音乐/MV 共享池、秒传、分享转存、完整一致季、求资源、定向推送与 O币互助 | [共享资源](/zh/guide/shared-resource) |
| 分享入库 | 用有效分享直接生成对应入库版本 | [增强功能](/zh/guide/enhancements#分享入库) |
| 内置 PT | 站点搜索、CookieCloud、RSS、流预检、四种入库方式、保种清理与自动辅种 | [内置 PT 资源](/zh/guide/pt) |
| 统一订阅 | 汇总追剧、演员、合集、探索与 Trakt 推荐需求，按来源尝试资源 | [订阅中心](/zh/guide/subscribe-assistant) |
| 持续追更 | 追剧、缺集和片头片尾维护 | [智能追剧](/zh/guide/watchlist) |
| 演员与合集 | 关注参演作品、补齐 TMDb 合集成员 | [演员订阅](/zh/guide/actor-subscriptions) |
| 洗版 | 按当前规则判断版本优先级与替换 | [洗版功能](/zh/guide/washing) |

## 媒体库与维护

- [网络穿透与 Cloudflare 令牌](/zh/guide/network-traversal)：**无 IPv4 公网刚需**，一键部署 Cloudflare 307 重定向与自动 HTTPS 证书续期，固定域名外网直连，同时支持企微固定回调与多下载器自动打洞。
- [媒体库管理](/zh/guide/media-management)：榜单、规则、个人推荐和指定路径；分组、封面、分面/文件夹浏览、缺图筛选、预览缩略图（BIF）、元数据与图片编辑。
- [增强功能](/zh/guide/enhancements)：封面、监控上传、自动打标、去重、弹幕和分享入库。
- [任务中心](/zh/guide/scheduler)：当前/历史任务、自动任务链、CRON、重试、Trakt 推荐任务与只读智能排查。
- [整理记录](/zh/guide/organize-records)：核对文件结果，纠错、重组与查看事件。
- [用户与权限](/zh/guide/user-management)：模板（支持管理员自身分配）、邀请、Trakt 订阅权限、媒体可见范围和个人偏好。
- [外部集成](/zh/guide/integrations)：TMDb、Fanart、Bangumi、AI、Trakt、Telegram；PT 站点与下载器由内置引擎管理。

## 使用前先确认

自动缓存、转码、AI 字幕、弹幕与 Trakt 同步分别配置；某个开关开启不代表其他功能也已开启。远程资源默认使用直链，内网缓存与官方转码按条件生效。

原盘、HDR、音频和字幕格式的兼容性取决于实际设备与片源。第三方 Emby/Jellyfin 兼容客户端可使用基础媒体能力，官方 Web / iOS / TV 的专属功能不能视为第三方必然支持。

OSM 软件全部功能（包括虚拟媒体库、个人推荐、影视探索、内置 PT、Trakt 同步、音乐与 MV 等）均永久免费开放，不设功能分级或卡密解锁；多用户账号的可见媒体库与操作入口仍按管理员分配的用户权限模板控制。外部资源与服务（如 115、PT 站点、re0、AI 模型及共享池互助机制）按各自规则接入。
