# RayNeoHub Roadmap · 开源共创路线图

> **Core Philosophy**: Keep **RayNeoHub Core** ultra-lean (pure Python stdlib + SQLite WAL + rock-solid HITL safety invariants), while making every hardware device, glasses client, messaging app, and AI coding agent a **BYO pluggable adapter**.

---

## Phase 0 — `v0.1.0` Clean Open-Source Foundation ✅ (Current)

- [x] **Single Source of Truth Config (`hub_config.py`)**: Zero personal paths, repo names, device models, or secrets hardcoded in source or tests.
- [x] **Modular Storage & Diagnostics (`hub_store.py`, `hub_logging.py`)**: SQLite WAL optimistic-locking state machine, per-inode DDL caching, automatic TTL expiration (`SECOND_CONFIRM_TTL_MINUTES`, `PENDING_L1_TTL_DAYS`), structured auto-redacting JSONL event logs.
- [x] **Pluggable Adapter Contracts (`adapters.py`)**: `MessageSenderAdapter`, `AgentDispatcherAdapter`, `SourceAdapter`, `NotifierAdapter` `Protocol` definitions + runtime message-sender registry (`vscreen`, `poki`, custom).
- [x] **Production Reliability Hardening**:
  - Async HTTP `/v1/action/confirm` execution via SQLite `jobs` queue (eliminates mobile timeout failures).
  - Agent-VScreen 2.0.0 live `spots` green-pill Send verification & stale-draft guard + optional sleeping-device auto-wake / auto-resleep hook.
  - Numeral-safe Chinese voice target normalizer (protects person names containing numerals like `张三` / `一帆` / `小五`).
- [x] **Open-Source Packaging**: `Apache-2.0` license, `NOTICE`, `config.examples/*`, `ADAPTERS.md`, `CONTRIBUTING.md`, GitHub Actions CI (`60+` deterministic tests).

---

## Phase 1 — `v0.2.0` Full Adapter Ecosystem & Multi-Coding-Agent (Next)

Goal: Make it effortless for developers to plug in **any** messaging platform or Coding Agent without touching core files.

- [ ] **Split `approval_hub.py` into clean package modules** (`rayneohub/core/`, `rayneohub/cli.py`, `rayneohub/worker.py`, `rayneohub/voice.py`) while preserving CLI & import compatibility.
- [ ] **Multi-Coding-Agent Dispatchers** (`AgentDispatcherAdapter` implementations):
  - [x] `t3_code` (built-in)
  - [ ] `claude_code` (`claude -p` / headless session adapter) — *Good First Issue*
  - [ ] `codex_cli` (`codex exec` adapter) — *Good First Issue*
  - [ ] `opencode` / `aider` / generic shell webhook dispatcher — *Community Welcome*
- [ ] **Official Messaging Adapters** (`MessageSenderAdapter` implementations):
  - [x] `vscreen` (Android virtual display via BYO Agent-VScreen 2.0.0)
  - [x] `poki` (iOS USB via BYO Poki MCP)
  - [ ] `telegram_bot` (Telegram Bot API with allowlist + audit log) — *Good First Issue*
  - [ ] `slack_webhook` / `feishu_bot` / `discord_webhook` — *Good First Issue*
  - [ ] `noop_dryrun` (sandbox adapter for instant demoing without any phone/tablet!)
- [ ] **Entry-Point Plugin Discovery**: Auto-load third-party adapters via `pyproject.toml` entry points (`rayneohub.adapters`) or `~/.config/rayneo-hub/plugins/*.py`.

---

## Phase 2 — `v0.3.0` Cross-Platform Approval UI & Multi-Glasses

Goal: Remove macOS-only UI assumptions and broaden smart-glasses support.

- [ ] **Built-in Lightweight Web / Mobile PWA Approval Board** (served directly from `hub_server.py`, zero Node build required):
  - Real-time queue, draft editor with revision conflict banner, job progress timeline, audit screenshot viewer.
  - Works on Windows, Linux, Android, iOS, and macOS browsers over Tailscale/LAN.
- [ ] **Glasses Client Adapters**:
  - [x] RayNeo iO via OpenAI `/v1/chat/completions` & `OpenRayneo` HTTP Bridge
  - [ ] RayNeo X2 / X3 Pro (Android/Mercury SDK notification & voice bridge) — *Seeking Hardware Co-Maintainer*
  - [ ] Rokid / Even G1 / MentraOS (AugmentOS) webhook & HUD adapter — *Seeking Hardware Co-Maintainer*
- [ ] **Configurable Voice Grammar & i18n**: Externalize Chinese/English voice command triggers (`confirm`, `skip`, `next`, `send to ...`, `dispatch to ...`) so English-first users get first-class voice UX.

---

## Phase 3 — `v0.4.0 → v1.0.0` Privacy-First Local Ops, Docker & MCP Gate

Goal: Turn RayNeoHub into the universal **Human-in-the-Loop Safety Gate** for personal AI agents.

- [ ] **Linux & Docker First-Class Support**:
  - Official `Dockerfile` + `docker-compose.yml` + `systemd` user units (matching `install-schedules.sh` on macOS).
  - Cross-platform local-first setup wizard (`rayneohub init`).
- [ ] **100% Local LLM Privacy Mode**:
  - Pre-tested presets for Ollama / LM Studio / vLLM (`Qwen3`, `Llama`, `Gemma`) with structured JSON output validation and automatic zero-token rule fallback.
- [ ] **RayNeoHub as an MCP Approval Server**:
  - Expose `request_human_approval(summary, draft, risk, channel)` as a standard **Model Context Protocol (MCP)** tool so Claude Desktop, Cursor, Codex, or any autonomous agent can pause before high-risk actions and ping your smart glasses for 2-step confirmation!
- [ ] **Observability & Audit Export**:
  - Exportable daily/weekly decision digests, approval latency metrics, and cryptographic hash chaining for audit trails.

---

## How to Co-Create / 如何参与共创

1. Pick an unchecked item above (especially items marked **Good First Issue** or **Seeking Hardware Co-Maintainer**).
2. Read **[ADAPTERS.md](ADAPTERS.md)** and **[CONTRIBUTING.md](CONTRIBUTING.md)**.
3. Open a GitHub Issue or PR with unit tests—every core safety invariant must remain green in CI.
