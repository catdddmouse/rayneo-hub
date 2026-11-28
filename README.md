<p align="center">
  <img src="assets/logo.png" alt="RayNeoHub Logo" width="128" height="128" />
</p>

<h1 align="center">RayNeoHub</h1>

<p align="center">
  <strong>Human-in-the-Loop (HITL) Approval &amp; Execution Hub for RayNeo Smart Glasses</strong><br/>
  面向雷鸟智能眼镜的人在回路（HITL）消息分诊、强一致审批与后台执行中枢
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache--2.0-1CE885?style=flat-square" alt="Apache-2.0 License" /></a>
  <img src="https://img.shields.io/badge/Python-3.11%2B%20Stdlib%20Only-3776AB?style=flat-square" alt="Python 3.11+ Stdlib" />
  <img src="https://img.shields.io/badge/Database-SQLite%20WAL-0F80CC?style=flat-square" alt="SQLite WAL" />
  <a href="ROADMAP.md"><img src="https://img.shields.io/badge/Roadmap-Community%20Co--Creation-blueviolet?style=flat-square" alt="Roadmap" /></a>
</p>

> **Unofficial Community Project**: RayNeoHub is an independent open-source project and is **not affiliated with or endorsed by RayNeo / TCL**. All third-party bridges and device agents are **BYO (Bring Your Own)** external integrations—none are bundled in this repository.

---

## Why RayNeoHub? / 为什么做 RayNeoHub？

Smart glasses excel at **3-second glanceable triage and voice decisions**, not typing long replies or babysitting terminal agents. Meanwhile, letting an autonomous AI send messages or modify code without strict guardrails causes costly mistakes ("see A, send B" races, wrong chat windows, duplicate dispatches).

**RayNeoHub** sits in the middle as a **zero-dependency Python + SQLite safety gate**:
- **Glance & Triage**：把高频群消息、飞书待办、会议全天智记降噪分级（`L0` 归档 / `L1` 批处理 / `L2` 立即拍板）。
- **Approve with Certainty**：基于 SQLite 乐观锁与两步预览确认，支持雷鸟眼镜语音/镜腿、手机 `ntfy` 通知栏按钮、以及 macOS 悬浮看板多端同步审批。
- **Execute in Background**：审批通过后通过可插拔的外部 BYO Adapter 异步执行（如 Android 虚拟屏安全代发微信、Coding Agent 派单并在终态自动推镜回调）。

---

## Architecture / 四层可插拔架构

```mermaid
flowchart LR
  subgraph IN["1. Input & Glasses Clients (BYO)"]
    G1["RayNeo Glasses\n(OpenAI /v1/chat/completions\nor OpenRayneo Bridge)"]
    G2["Mobile Share / Lifelog\n(POST /v1/ingest)"]
    G3["macOS Floating HUD\n(RayNeoHubBar.app)"]
    G4["External Sync\n(Feishu / GitHub / Local Radar)"]
  end

  subgraph CORE["2. RayNeoHub Core (Pure Python Stdlib + SQLite WAL)"]
    T["Triage & Voice NLU\n(triage_engine.py · voice_resolver.py)"]
    SM["Optimistic-Lock State Machine\n(hub_store.py · revision + TTL)"]
    HTTP["Authenticated HTTP Gateway\n(hub_server.py :8778)"]
    JOB["Idempotent Job Ledger & Reconciler\n(approval_hub.py · 60s poll)"]
  end

  subgraph NOTIFY["3. Push & HUD Notifiers"]
    N1["ntfy / Bark / Webhook\n(Redacted Lockscreen + Action Buttons)"]
    N2["OpenRayneo Captions HUD\n& Teleprompter"]
  end

  subgraph EXEC["4. Pluggable BYO Executors (adapters.py)"]
    E1["Android Virtual Display\n(Agent-VScreen 2.0.0)"]
    E2["iOS USB Automation\n(Poki MCP, optional)"]
    E3["Coding Agent Dispatcher\n(T3 Code / Custom CLI)"]
    E4["Custom MessageSenderAdapter\n(Telegram / Slack / Feishu ...)"]
  end

  G1 & G2 & G3 & G4 --> HTTP --> T --> SM
  SM --> NOTIFY
  SM --> JOB --> E1 & E2 & E3 & E4
  E3 -. "done / waiting_input / failed" .-> JOB -.-> NOTIFY
```

---

## Core Safety Invariants / 核心安全护栏

Every guardrail below is enforced in code and covered by our automated test suite (`60+` unit & adversarial tests):

1. **Anti-"See A, Send B" Optimistic Locking**：所有确认、取消、改草稿与切换项目强绑定 `(decision_id, revision, expected_status)`；修改草稿立即递增 `revision` 并作废所有旧通知按钮（返回 `HTTP 409`）。
2. **Mandatory Two-Step Preview & Auto-TTL**：外发消息与 Agent 派单默认先进入 `awaiting_second_confirm` 锁定预览；超过 `SECOND_CONFIRM_TTL_MINUTES`（默认 30 分钟）自动过期并升版失效，杜绝隔夜误触旧按钮。
3. **Outbound Messaging Guardrails**：
   - 严格精确白名单（`~/.config/rayneo-hub/wechat-allowlist.txt`），未登记对象直接熔断拦截；
   - 发送前双重核验聊天顶栏标题（含群人数括号剥离）+ 发送前 `APP_IN_USE` 礼让 + 实拍/活体像素核验发送按钮 + 发送后强制截屏留底（`~/.local/share/rayneo-hub/audit/`）；
   - 跨进程设备独占文件锁 + 连续 3 次失败自动熔断器。
4. **Local-Only Privacy & Lockscreen Redaction**：手机锁屏推送与远端通知自动脱敏，不泄露原始私聊正文、手机号、验证码与 API Key；本地 VIP 雷达默认 100% 本地扫描。
5. **Async Idempotent Job Execution**：HTTP 确认端不阻塞等待设备 UI 操作（防移动端请求超时），副作用前先写入 SQLite `jobs` 幂等账本，由后台 worker 串行执行并推送终态回执。
6. **Zero Hardcoded Personal Data**：所有项目列表、仓库路径、基线分支、语音热词与外部同步参数统一外置到 `~/.config/rayneo-hub/projects.json`（由 [hub_config.py](hub_config.py) 单一真相加载）。

---

## Quickstart / 5 分钟上手

> **Runtime requirement**: Python **3.11+** (macOS / Linux). **Zero `pip install` dependencies** for the core hub.

### 1. Clone & Verify Core Tests

```bash
git clone https://github.com/catdddmouse/rayneo-hub.git
cd rayneo-hub
python3 -m unittest discover -s tests -v
```

### 2. Initialize Personal Config (Outside Git)

```bash
mkdir -p ~/.config/rayneo-hub
cp config.examples/env.example ~/.config/rayneo-hub/env
cp config.examples/projects.example.json ~/.config/rayneo-hub/projects.json
cp config.examples/wechat-allowlist.example.txt ~/.config/rayneo-hub/wechat-allowlist.txt
cp config.examples/vip-radar.example.json ~/.config/rayneo-hub/vip-radar.json
cp config.examples/contact-aliases.example.json ~/.config/rayneo-hub/contact-aliases.json
chmod 600 ~/.config/rayneo-hub/env ~/.config/rayneo-hub/projects.json
```

Edit `~/.config/rayneo-hub/env` and `~/.config/rayneo-hub/projects.json` with your own LLM endpoint (cloud OpenAI-compatible API or local Ollama), notification channel (`NTFY_URL` / `BARK_URL` / `NOTIFY_WEBHOOK_URL`), and projects.

### 3. Start Background Services & Check Health

```bash
./start-stack.sh
./status-stack.sh
python3 approval_hub.py test-push
```

### 4. (Optional) macOS Floating Approval HUD

Build the native SwiftUI menu-bar & floating HUD app (`⌃⌥→` Next / `⌃⌥↵` Confirm / `⌃⌥⌫` Skip / `⌃⌥Space` Toggle):

```bash
./macos-app/build-app.sh
open /Applications/RayNeoHubBar.app
```

---

## BYO Third-Party Integrations / 第三方生态接入（自行安装）

RayNeoHub intentionally **does not bundle** third-party device bridges or proprietary tools—it communicates strictly over standard local HTTP / CLI contracts. See **[ADAPTERS.md](ADAPTERS.md)** for full setup steps and how to write your own 30-line adapter.

| Capability | External BYO Tool | Transport / Contract | License Isolation |
| :--- | :--- | :--- | :--- |
| **Glasses Voice Gateway** | Any OpenAI-compatible glasses client (e.g. `LovelyRayNeoio`) | `POST /v1/chat/completions` (JSON + SSE) | Strict HTTP boundary (no code bundled) |
| **Glasses Direct HUD & Sync** | `OpenRayneo` (macOS / Android) | Local HTTP (`/v1/captions/*`, `/v1/todos`, `/v1/records`) | Optional BYO bridge |
| **Phone Push & Confirm Buttons** | `ntfy` / `Bark` / Generic Webhook | Outbound HTTP POST + HMAC-signed action URLs | Pure stdlib HTTP |
| **Android Background WeChat** | `Agent-VScreen 2.0.0` (Shizuku virtual display) | Signed local HTTP (`/v2/ping`, `/v2/run`) | External Android APK (BYO) |
| **iOS USB WeChat (Optional)** | `Poki MCP` | External MCP stdio daemon (`WECHAT_SENDER_BACKEND=poki`) | Separate AGPL-3.0 tool (not bundled) |
| **Coding Agent Dispatch** | `T3 Code` (extensible to Claude Code / Codex / OpenCode) | Local CLI (`t3 thread start/send/show --json`) | Pluggable `AgentDispatcherAdapter` |
| **Task Sync (Optional)** | `lark-cli` (Feishu) / `gh` (GitHub Issues) | Local CLI subprocess | Optional external sync |

---

## Documentation & Community / 文档与共创

- **[ROADMAP.md](ROADMAP.md)** — 4-phase community co-creation roadmap (`v0.1.0` → `v1.0.0`, multi-coding-agent, multi-glasses, PWA, Docker, MCP Server)
- **[ADAPTERS.md](ADAPTERS.md)** — BYO integration guides + tutorial for adding custom `MessageSenderAdapter` / `AgentDispatcherAdapter`
- **[CONTRIBUTING.md](CONTRIBUTING.md)** — Development workflow, testing standards, privacy & license rules

---

## Responsible Use & Compliance / 合规与安全声明

- RayNeoHub is designed strictly for **personal productivity, explicit human-in-the-loop approval, and allowlisted contacts**.
- Do **not** use outbound messaging adapters for spam, unsolicited bulk messaging, scraping, or violating any platform's Terms of Service.
- You are solely responsible for configuring allowlists, protecting `~/.config/rayneo-hub/env` (`chmod 600`), and complying with local laws and platform policies.

## License

Licensed under the **[Apache License, Version 2.0](LICENSE)**. See [NOTICE](NOTICE) for attribution and non-affiliation notices.
