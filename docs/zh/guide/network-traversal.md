---
title: 网络穿透与 Cloudflare 令牌
description: 在 OSM 基础设置里开通 Web 远程访问，按中英文对照创建 Cloudflare API Token，自动续期 HTTPS 证书，也可以为多个下载器打洞。
---

# 网络穿透与 Cloudflare 令牌

想在外面用手机访问家里的 OSM？在 **基础设置 → 网络穿透** 开启 Web 服务即可。只用 115 的用户可以跳过下载器。仅需给下载器打洞的用户可以直接看[下载器设置](#downloaders)，无需 Cloudflare 账号。

本文用 `example.com` 代表你已交给 Cloudflare 托管且状态为「有效 / Active」的域名。请换成自己的域名。旧版只有 PT 下载器入口时，请先更新到含独立「网络穿透」页面的版本。

## 先确认家里能连通

1. 在 **基础设置 → 播放 → 客户端连接** 保存 OSM 内网 IP 和媒体服务器端口。用家中 Wi-Fi 打开该地址，确认能登录 OSM。
2. 在 **基础设置 → 网络穿透** 选择路由器连接方式，填写带协议的网关地址，例如 `https://192.168.1.1`。
   - **RouterOS 7** 开启 REST，使用受信任的 HTTPS 证书。专用账号需要读取活动路由、连接跟踪和管理 IPv4 NAT 规则的权限。多条宽带可在高级设置指定 WAN 接口。
   - **爱快 / 通用 UPnP** 在网关开启 UPnP IGD，确保 OSM 能发现网关，且允许映射目标设备。该模式无需路由器账号，具体支持取决于固件和局域网环境。
3. 开启 **Web 服务 · Cloudflare 307 重定向**。选择一个没被 Lucky 或其他服务占用的入口，如 `media.example.com`。入口只填域名，省略协议、端口和路径。OSM 会根据证书模式生成[直连和回调域名](#web-hosts)，请先确认这些名称也可用。

::: warning 开放前请检查
外网可访问目标端口上的整个服务，包括共用端口的管理页面。请先设置强密码并检查账号权限。307 会保留路径和查询参数，直连流量不经过 Cloudflare 代理保护。请勿将路由器或下载器管理页面设为目标。
:::

## 创建 Cloudflare API Token（中英文对照） {#cf-token}

**只开 Web 远程访问**需要下表中的前三项权限。**还要让企微回调地址长期固定**，请加上第四项「源站规则」。已有令牌可直接[补权限](#origin-rules)。

**第一步，选区域策略。** 打开 [Cloudflare API 令牌页面](https://dash.cloudflare.com/profile/api-tokens)，登录后按下表操作。OSM 的「创建令牌」也会打开此页。

| 中文界面 | English | 怎么选 |
| --- | --- | --- |
| 创建 API 令牌 | Create API Token | 名称可填 `OSM Web` |
| 从头开始 | Start from scratch / Custom | 点击右侧箭头展开 |
| 从 Zone 策略开始 | Start with a Zone policy | 选 Zone，跳过 Account 和 User |
| 包括 → 特定区域 | Include → Specific zone | 只选托管主域名 `example.com`，入口 `media.example.com` 留给 OSM 填写 |

**第二步，按用途勾选权限。** 在同一个区域策略里展开以下分组。可以分别搜索 `Zone`、`DNS`、`Redirect` 和 `Origin`。

| 分组 | 中文权限 | English | 勾选 | OSM 用途 |
| --- | --- | --- | --- | --- |
| DNS 和区域 / DNS & Zone | 区域 | Zone | 读取 / Read | 自动查找 Zone ID |
| DNS 和区域 / DNS & Zone | DNS | DNS | 编辑 / Edit | 创建入口、更新直连 IP、验证证书 |
| 规则和配置 / Rules & Settings | 单一重定向 | Single Redirect | 读取、编辑 / Read, Edit | 让播放器跳转到当前直连地址 |
| 规则和配置 / Rules & Settings | **源站规则** | **Origin Rules / Origin** | **读取、编辑 / Read, Edit** | 仅企微固定回调需要，让 Cloudflare 转发到当前公网端口 |

如果界面只允许选一个级别，选「编辑 / Edit」。英文权限列表中的 **Dynamic URL Redirects Write** 对应单一重定向，**Origin Read** 和 **Origin Write** 对应源站规则。请跳过「批量重定向 / Bulk Redirects」。仅用「编辑区域 DNS」模板会缺少规则权限。无需全选、全局 API 密钥或额外的证书管理权限。可核对 Cloudflare 的[权限说明](https://developers.cloudflare.com/fundamentals/api/reference/permissions/)和[单一重定向要求](https://developers.cloudflare.com/rules/url-forwarding/single-redirects/create-api/)。

**第三步，创建并复制。**

1. **令牌过期时间 / Token expiration** 可选有期限并设置更换提醒。选择「无过期时间 / No expiration」时，请妥善保管，停用后及时撤销。令牌过期会影响 IP 更新和证书续期。
2. **客户端 IP 地址过滤 / Client IP address filtering** 家庭出口 IP 会变化时留空，避免换 IP 后无法更新。不要填写内网 IP。
3. 点击 **继续查看摘要 / Continue to summary**，确认只授权了你的区域，再点 **创建令牌 / Create token**。
4. **令牌只显示一次。** 复制完整值，粘贴到 OSM 的 **API Token** 输入框。无需添加 `Bearer`，也不用填写 Zone ID、规则 ID 或 Webhook 脚本。已保存时留空会沿用原令牌。请勿把令牌发到群聊或截图里。

面板有差异时可参照 [Cloudflare 创建令牌官方步骤](https://developers.cloudflare.com/fundamentals/api/get-started/create-token/)。

### 已有令牌怎么补源站规则？ {#origin-rules}

如果媒体能播放，只有「企微固定回调」提示 `403 request is not authorized`，请先检查这项权限。媒体入口用单一重定向让播放器跳转。企微需要一个不带动态端口的固定地址，OSM 用[源站规则](https://developers.cloudflare.com/rules/origin-rules/)让 Cloudflare 在后台转发请求。

1. 打开 [API 令牌 / API Tokens](https://dash.cloudflare.com/profile/api-tokens)，找到 OSM 正在使用的令牌，选择 **编辑 / Edit**。
2. 在原来的 **Zone** 策略下确认选中了你的主域名。展开 **规则和配置 / Rules & Settings**，搜索 `Origin`，找到 **源站规则 / Origin Rules**。
3. 勾选 **读取 / Read** 和 **编辑 / Edit**，保留原有权限并保存。修改原令牌后，OSM 会自动重试。若换成新令牌，回到 OSM 粘贴新值并点击 **保存并应用**。
4. 如仍返回 403，检查 OSM 使用的令牌、授权区域、令牌有效期和客户端 IP 限制。固定回调未就绪时仍可用直连地址，端口变化后需要重新复制。

## 开启 HTTPS 并验证

1. 确认页面显示的内网目标与播放设置一致。阅读并同意 [Let's Encrypt 订户协议](https://letsencrypt.org/repository/) 后勾选自动申请与续期。使用企微固定回调时，同时勾选 **共用泛域名证书**。证书中的域名会公开进入证书透明度日志。
2. 如果 **OSM 自身用 Docker Bridge**，请把页面提示的 HTTPS 端口同号发布到宿主机，例如 `14443:14443/tcp`。内网媒体服务使用 HTTP，HTTPS 端口必须与其分开。已有自定义端口请按页面实际值发布。
3. 点击 **保存并应用**。保持「自动创建缺失的入口橙云 DNS 记录」开启。OSM 自动查询区域，管理重定向和 DNS 验证记录。首次签发和 DNS 生效需要时间，观察「连接状态」即可。
4. 手机关闭 Wi-Fi，用流量访问 `https://media.example.com`。跳到下表中的直连域名且证书正常、能登录即为成功。播放器始终保存入口域名，无需记动态端口。

### OSM 会用到哪些域名？ {#web-hosts}

| 名称 | Cloudflare 状态 | 用途 |
| --- | --- | --- |
| `media.example.com` | 橙云 / Proxied | 接收请求，返回 307 |
| `direct-media.example.com` | 灰云 / DNS only | 共用泛域名证书时的媒体直连地址 |
| `direct.media.example.com` | 灰云 / DNS only | 未勾选共用泛域名证书时的媒体直连地址 |
| `wecom-media.example.com` | 橙云 / Proxied | 仅企微固定回调使用，由源站规则指定回源端口 |

泛域名证书 `*.example.com` 可供 `direct-media.example.com` 和 `wecom-media.example.com` 共用，无法覆盖更深一层的 `direct.media.example.com`。切换证书模式后，入口域名不变，原直连地址会失效。

证书进入有效期最后三分之一时自动续期。更换令牌时先在 OSM 保存并验证新令牌，再撤销旧令牌。停用时先在 OSM 关闭 Web 服务，等规则清理后再撤销令牌。

### 让企微回调不再随端口变化 {#wecom-callback}

1. 确认令牌已加上[源站规则权限](#origin-rules)，并在 Cloudflare 检查 **SSL/TLS → 完全（严格）/ Full (strict)**。OSM 会自动创建所需的橙云记录和规则，无需手写脚本。
2. 在 **基础设置 → 网络穿透** 勾选 **自动申请并续期 HTTPS 证书 → 共用泛域名证书 → 企微固定回调**，点击 **保存并应用**。
3. 打开 OSM 的 **微信通知配置 → 接收消息与回调**。确认显示 **固定回调已就绪**，点击 **复制回调地址**。复制的地址会包含回调专用密钥，请勿分享完整地址或截图。
4. 在企微自建应用的 **接收消息 → 设置 API 接收** 粘贴完整 URL，填写对应的 Token 和 EncodingAESKey。先在 OSM 开启微信机器人并保存，再到企微保存验证。

固定地址形如 `https://wecom-media.example.com/api/wecom/callback?api_key=…`。如果之前填的是带端口的直连地址，请在企微后台替换一次。此后公网 IP 或端口变化由 OSM 自动同步。若更换 OSM 对外 API Token，需要重新复制地址。企业可信 IP 对应发消息的出口，请单独配置。

### 回家能切回缓存吗？

先开启[内网播放缓存](./playback-cache)。OSM 按新的取流请求判断网络。RouterOS 将来源改写成网关 IP 时，内置 HTTPS 代理会查询连接跟踪。能确认是家中设备时可恢复缓存，无法确认时按外网处理。已由播放器直连 115 的请求会在下一次向 OSM 取流时重新判断。家中通过同一域名访问还需要网络支持 NAT 回流。

## 下载器自动打洞 {#downloaders}

在 [PT 下载器](./pt) 启用需要的实例，先停用接管同一实例的其他打洞程序。回到网络穿透，勾选 **为所有已启用的下载器自动打洞** 并保存。没有已启用下载器时，首次配置不会显示此项。

- 自动读取 BT 监听端口，仅映射 TCP。支持独立汇报端口的 qBittorrent 保留监听端口，向 Tracker 汇报公网端口。其他版本或 Transmission 可能随公网端口调整监听端口。
- 多个下载器可共享宿主机 IP，每个实例需要独立可达的端口。Bridge 下支持独立汇报端口的 qB 若使用不同的内外端口，才需要在高级设置填写宿主机 **BT 端口**，例如 `41001:6881/tcp` 填 `41001`。管理页面端口不能用于 BT。
- 监听端口会动态变化的实例建议使用 Host 或独立 IP。停用前保持下载器和路由器在线，以便 OSM 恢复托管前设置。

## 常见问题

| 现象 | 先检查 |
| --- | --- |
| 找不到区域、Cloudflare 返回 403 | 主域名是否处于 Active、选对了特定区域、令牌是否过期或有 IP 限制，再对照[权限表](#cf-token) |
| 媒体正常，只有企微固定回调报 403 | 给原令牌[补上源站规则的读取和编辑权限](#origin-rules) |
| 企微能保存，但重拨后收不到消息 | 检查 URL 是否还带动态端口，等[固定回调就绪](#wecom-callback)后重新复制并保存 |
| 已有同域名规则或记录冲突 | 换用空闲入口，保留 Lucky 等服务现有规则 |
| 已跳转但连接超时 | 检查宿主机端口发布、防火墙和直连记录是否灰云，用手机流量复测 |
| 证书申请失败 | 确认 DNS 编辑权限及签发域名，检查 DNS 验证能否生效，避免反复提交 |
| TCP 回连失败 | 检查路由器映射、上级 NAT 和防火墙。部分宽带不支持此类打洞，已有其他公网入口时可用[外部反向代理](./reverse-proxy) |
