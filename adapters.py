"""Formal BYO (Bring Your Own) adapter protocols & registry for RayNeo Hub.

Third-party tools (`Agent-VScreen`, `Poki MCP`, `OpenRayneo`, `ntfy`, `T3 Code`,
`Claude Code`, `Codex CLI`, `lark-cli`, etc.) are NEVER bundled into this repository.
Instead, contributors implement these small Protocol contracts to plug in new glasses
bridges, ingest sources, notification channels, messaging senders, or coding agents
without touching the core SQLite optimistic-locking state machine.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Callable, Protocol, runtime_checkable

from openrayneo_client import DEFAULT_ENV_FILE, get_config


@runtime_checkable
class MessageSenderAdapter(Protocol):
    """Guarded outbound messaging adapter (must enforce allowlist, lock, header verification & audit)."""

    name: str
    sent_summary: str

    def resolve_device(self, explicit_device: str | None = None, env_file: Path = DEFAULT_ENV_FILE) -> str | None:
        ...

    def send(
        self,
        *,
        device: str,
        target_chat: str,
        message: str,
        settle_s: float = 0.4,
        total_deadline_s: float = 90.0,
        call_tool_factory: Callable[[], Any] | None = None,
    ) -> dict[str, Any]:
        ...


@runtime_checkable
class AgentDispatcherAdapter(Protocol):
    """Async Coding / Ops Agent dispatcher with status polling for terminal callbacks."""

    name: str

    def dispatch(
        self,
        *,
        project: str,
        summary: str,
        instruction: str,
        env_file: Path = DEFAULT_ENV_FILE,
        **kwargs: Any,
    ) -> dict[str, Any]:
        ...

    def fetch_status(self, external_ref: str, *, expected_run_id: str = "") -> dict[str, Any]:
        ...


@runtime_checkable
class SourceAdapter(Protocol):
    """External read-only intake adapter (MUST produce `action_type='review_only'` items)."""

    name: str

    def sync(self, store: Any, **kwargs: Any) -> dict[str, Any]:
        ...


@runtime_checkable
class NotifierAdapter(Protocol):
    """Truthful outbound notification channel (returns ok=True ONLY on real delivery)."""

    active_channels: list[str]

    def send_notification(self, title: str, body: str, **kwargs: Any) -> dict[str, Any]:
        ...


class VScreenMessageAdapter:
    """Android background virtual-display WeChat sender via external Agent-VScreen 2.0.0 HTTP API."""

    name = "vscreen"
    sent_summary = "已在平板后台虚拟屏点击发送并截屏留底"

    def resolve_device(self, explicit_device: str | None = None, env_file: Path = DEFAULT_ENV_FILE) -> str | None:
        exp = (explicit_device or "").strip()
        if exp.lower().startswith("vscreen"):
            return exp
        model = get_config("VSCREEN_DEVICE_MODEL", "", env_file).strip() or "default"
        return f"vscreen:{model}"

    def send(
        self,
        *,
        device: str,
        target_chat: str,
        message: str,
        settle_s: float = 0.4,
        total_deadline_s: float = 90.0,
        call_tool_factory: Callable[[], Any] | None = None,
    ) -> dict[str, Any]:
        from vscreen_wechat_sender import send_wechat_via_vscreen

        return send_wechat_via_vscreen(
            device=device if device.lower().startswith("vscreen") else (self.resolve_device() or "vscreen:default"),
            target_chat=target_chat,
            message=message,
            glasses_client=None,
            settle_s=min(settle_s, 0.4),
            total_deadline_s=total_deadline_s,
        )


class PokiMessageAdapter:
    """Optional external iOS USB WeChat sender via user-installed Poki MCP CLI (AGPL upstream, not bundled)."""

    name = "poki"
    sent_summary = "已在手机点击发送并截屏留底"

    def resolve_device(self, explicit_device: str | None = None, env_file: Path = DEFAULT_ENV_FILE) -> str | None:
        exp = (explicit_device or "").strip()
        if exp and not exp.lower().startswith("vscreen"):
            return exp
        return get_config("POKI_DEVICE_ID", "", env_file).strip() or None

    def send(
        self,
        *,
        device: str,
        target_chat: str,
        message: str,
        settle_s: float = 0.5,
        total_deadline_s: float = 90.0,
        call_tool_factory: Callable[[], Any] | None = None,
    ) -> dict[str, Any]:
        from poki_wechat_sender import PokiCLICaller, send_wechat_guarded

        caller = call_tool_factory() if call_tool_factory is not None else PokiCLICaller()
        return send_wechat_guarded(
            device=device,
            target_chat=target_chat,
            message=message,
            call_tool=caller,
            glasses_client=None,
            settle_s=settle_s,
            total_deadline_s=total_deadline_s,
        )


_MESSAGE_ADAPTERS: dict[str, MessageSenderAdapter] = {
    "vscreen": VScreenMessageAdapter(),
    "poki": PokiMessageAdapter(),
}


def register_message_sender_adapter(adapter: MessageSenderAdapter) -> None:
    """Register a custom MessageSenderAdapter (e.g. Telegram, Slack, Feishu, macOS AX)."""
    _MESSAGE_ADAPTERS[adapter.name.strip().lower()] = adapter


def list_message_sender_adapters() -> list[str]:
    return sorted(_MESSAGE_ADAPTERS.keys())


def resolve_active_message_backend(
    explicit_device: str | None = None,
    env_file: Path = DEFAULT_ENV_FILE,
) -> str:
    dev = (explicit_device or "").strip().lower()
    if ":" in dev:
        prefix = dev.split(":", 1)[0]
        if prefix in _MESSAGE_ADAPTERS:
            return prefix
    if dev.startswith("vscreen"):
        return "vscreen"
    configured = get_config("WECHAT_SENDER_BACKEND", "", env_file).strip().lower()
    if configured in _MESSAGE_ADAPTERS:
        return configured
    return "poki"


def get_message_sender_adapter(
    explicit_device: str | None = None,
    env_file: Path = DEFAULT_ENV_FILE,
) -> MessageSenderAdapter:
    name = resolve_active_message_backend(explicit_device, env_file)
    return _MESSAGE_ADAPTERS.get(name) or _MESSAGE_ADAPTERS["poki"]
