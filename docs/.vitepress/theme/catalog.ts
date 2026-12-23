export const categories = [
  { title: '开始使用', note: '从部署、升级到第一部影片', items: [
    ['快速开始', 'quick-start', '安装 新手 首次 本地 云盘 OSM'],
    ['Docker 部署与升级', 'docker', 'Compose NAS Unraid 升级 ETKN 迁移 端口 8097'],
    ['首次配置', 'first-run', '登录 管理员 115 TMDb 授权 恢复'],
    ['配置项总览', 'config', '基础设置 网络 AI 数据源 Trakt']
  ] },
  { title: '观看与聆听', note: '网页、苹果、电视、音乐、照片与同步', items: [
    ['网页客户端', 'web-client', 'Web 浏览器 海报墙 搜索 收藏 文件夹 连播 旋转 画质 音轨'],
    ['iOS / iPadOS 客户端（需自签）', 'ios-client', 'iOS iPadOS iPhone iPad 苹果 自签 IPA Sideloadly AltStore SideStore TrollStore 原生 硬解 蓝光 ISO ASS PGS 弹幕 画中画 AirPlay'],
    ['Android TV 客户端', 'tv-client', 'ETKN TV 安卓 电视 Android 遥控器 APK 原盘 ISO BDMV'],
    ['音乐库、歌单与 MV', 'music', '专辑 歌手 歌曲 MV 音乐原声 频谱 歌词 语种 网易云 文件夹 随机 循环'],
    ['照片库与 AI 整理', 'photos', '照片 相册 人脸识别 人物 地理定位 地点 语义搜索 CLIP 幻灯片 美化 调色 AI 修复 超分 老照片 去重 手机同步'],
    ['内网缓存与转码', 'playback-cache', '卡顿 QSV 硬件 HDR 缓冲 磁盘 FFmpeg'],
    ['字幕与 AI 翻译', 'subtitles', '中文 简体 繁体 双语 外挂 PGS ASS'],
    ['弹幕', 'danmaku', '御坂 自定义 API 弹弹 B站'],
    ['播放记录与统计', 'playback', '正在播放 历史 会话 302 来源'],
    ['Trakt 同步与推荐', 'trakt', 'Trakt 授权 OAuth Scrobble 播放同步 历史导入 双向全量 推荐 待订阅']
  ] },
  { title: '资源与订阅', note: '找到想看，持续追更', items: [
    ['共享资源中心', 'shared-resource', '秒传 转存 一致版 共享池 定向推送 求资源 O币 音乐 MV'],
    ['内置 PT 资源', 'pt', 'PT CookieCloud RSS qBittorrent Transmission 下载器 入库 辅种 IYUU 养站 路径映射 MoviePilot MP 迁移'],
    ['订阅中心', 'subscribe-assistant', '榜单 需求 来源 订阅助手 洗版 超时 Trakt 推荐'],
    ['智能追剧', 'watchlist', '缺集 完结 片头 片尾'],
    ['演员订阅', 'actor-subscriptions', '人物 参演 作品'],
    ['115 网盘与整理', 'p115', '授权 Cookie OpenAPI STRM 分享入库'],
    ['洗版功能', 'washing', '优先级 版本 替换 质量']
  ] },
  { title: '管理媒体库', note: '有序归档，轻松查找', items: [
    ['媒体库、分组与分面', 'media-management', '原生 分组 封面 题材 年份 演员 编辑 BIF 缩略图 缺图'],
    ['虚拟媒体库', 'custom-collections', '榜单 规则 推荐 指定路径 家庭视频'],
    ['封面与增强功能', 'enhancements', '生成 上传 自动打标 去重 分享入库'],
    ['整理记录', 'organize-records', '纠错 重组 识别 未识别']
  ] },
  { title: '自动化与维护', note: '让日常流程自己运转', items: [
    ['Web 控制台', 'web-ui', '后台 菜单 管理 个人中心'],
    ['任务与调度', 'scheduler', '日志 CRON 定时 重试 智能排查 Trakt'],
    ['实时监控', 'monitor', '目录 扫描 自动'],
    ['媒体事件与下载巡检', 'webhook', '媒体事件 Webhook 下载 巡检 MP 下线'],
    ['外部服务集成', 'integrations', 'Telegram TG Bot re0 TMDb AI Trakt'],
    ['用户与权限', 'user-management', '邀请 模板 账号 个人 偏好 管理员模板 Trakt'],
    ['网络穿透与 Cloudflare 令牌', 'network-traversal', 'CF API Token STUN 证书 HTTPS 域名 重定向 下载器 打洞'],
    ['外部反向代理', 'reverse-proxy', 'Nginx HTTPS 域名 公网']
  ] }
]

export const journeys = [
  { number: '01', title: '第一次使用 / 升级', text: '全新部署 OSM，或从 ETKN 平滑切换镜像并保留数据。', link: 'quick-start', label: '从这里开始' },
  { number: '02', title: '我想直接看片听歌', text: '在浏览器、iPhone / iPad 或电视打开片库、欣赏音乐与 MV，并同步 Trakt。', link: 'web-client', label: '选择播放方式' },
  { number: '03', title: '让片库自动更新', text: '接入内置 PT、共享池、订阅追更与 Trakt 推荐，再交给任务中心。', link: 'subscribe-assistant', label: '配置自动追更' },
  { number: '04', title: '我遇到了问题', text: '连接、升级、入库、播放或 Trakt 同步，按现象逐步排查。', link: '../faq/troubleshooting', label: '查看排查指南' }
]

export const guideLink = (slug: string) => (slug.startsWith('../') ? '/zh/' + slug.slice(3) : '/zh/guide/' + slug) + '.html'
