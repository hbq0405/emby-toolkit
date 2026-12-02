---
title: Privacy Policy — OneStopMedia (OSM)
description: Privacy Policy for OneStopMedia (OSM) and its Trakt integration.
sidebar: false
aside: false
prev: false
next: false
---

# Privacy Policy — OneStopMedia (OSM)

**Effective Date:** December 2, 2026

OneStopMedia (OSM) is a self-hosted personal media library server designed for individuals and families. This Privacy Policy explains how OneStopMedia (OSM) handles data when you connect your Trakt account.

## 1. Self-Hosted Architecture

OneStopMedia (OSM) runs on your own server or hardware. Your media library metadata, playback state, and Trakt credentials are stored locally in your own OSM database and are controlled solely by you (or your self-hosted server administrator).

## 2. Data Collected via Trakt Integration

When you choose to connect your Trakt account using OAuth 2.0 with PKCE:

- **OAuth Tokens (Stored Locally Only):** Your Trakt `access_token`, `refresh_token`, and token expiration metadata are stored exclusively in your self-hosted OSM instance database so OSM can scrobble playback, perform manual two-way watched history sync, and optionally fetch your personal recommendations.
- **Playback & Sync State (Stored Locally Only):** OSM stores pending scrobble events, sync checkpoints, and matched media IDs (such as TMDb/IMDb/Trakt IDs) locally to keep watch progress accurate and avoid duplicate requests.
- **Shared OAuth Callback Relay (`https://shared.55565576.xyz/oauth/trakt/callback`):** Because self-hosted instances often run on private LANs without a public HTTPS domain, OSM uses a minimal, stateless-boundary OAuth callback relay strictly to receive the short-lived OAuth authorization `code` (or `access_denied`) for a pre-registered opaque `state`. The relay **never** receives, logs, or stores your PKCE `code_verifier`, Trakt `access_token`, Trakt `refresh_token`, Trakt username, or viewing history.

## 3. Data Retention

- **OAuth Callback Relay:** Temporary authorization callback mailboxes are cleared immediately upon one-time claim or cancellation and automatically expire and are purged within **300 seconds (5 minutes)**.
- **Local OSM Instance:** Local Trakt tokens and sync records remain only on your self-hosted server until you disconnect Trakt or delete your OSM account/database.

## 4. Disconnecting & Deleting Your Data

You may disconnect your Trakt account at any time:

1. In OSM, open **Profile → Trakt** and click **Unlink Trakt** (`解绑 Trakt`). This immediately removes your stored Trakt tokens, active sessions, and pending scrobble queue entries from your OSM database.
2. You can also revoke authorization directly on Trakt under **Settings → Connected Apps**.

## 5. Third-Party Sharing

OneStopMedia (OSM) does not sell, rent, or share your Trakt data or personal information with advertisers or third-party data brokers. Data is transmitted only to Trakt (`auth.trakt.tv` and `api.trakt.tv`) to perform the synchronization actions you initiate.

## 6. Contact

For privacy questions or support regarding OneStopMedia (OSM), please open an issue at [github.com/hbq0405/emby-toolkit/issues](https://github.com/hbq0405/emby-toolkit/issues).

---

## 隐私政策（中文摘要）

- **本地自托管存储**：OneStopMedia（OSM）运行在你自己的服务器上，Trakt 的访问令牌、刷新令牌与同步进度仅保存在本机 OSM 数据库中。
- **共享回调中转边界**：`https://shared.55565576.xyz/oauth/trakt/callback` 仅在授权过程中暂存短时授权码（最长 300 秒，领取或取消后立即清除），不接触 PKCE `code_verifier`、用户令牌或任何观看记录。
- **随时解绑与删除**：可在 OSM「个人中心 → Trakt」点击 **解绑 Trakt** 立即清除本地令牌与待投递队列，也可在 Trakt 官网 **Settings → Connected Apps** 撤销应用授权。
- **无第三方出售**：不会向任何广告商或第三方出售、出租或共享你的数据。

---

::: info Trakt Attribution Notice
OneStopMedia (OSM) uses Trakt but is not endorsed or certified by Trakt.
:::
