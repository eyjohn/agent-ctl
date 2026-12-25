"""Shared Connect-RPC client for Antigravity LanguageServerService."""

from __future__ import annotations

import gzip
import json
import os
import struct
import time
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx

GEMINI_ROOT_DIR = Path.home() / ".gemini"
STANDARD_DAEMON_DIR = GEMINI_ROOT_DIR / "antigravity" / "daemon"
LSS_BASE_PATH = "/exa.language_server_pb.LanguageServerService"
HUB_CACHE_TTL = 30.0

RUNNING_CASCADE_STATUSES: frozenset[str] = frozenset(
    {
        "CASCADE_RUN_STATUS_RUNNING",
        "CASCADE_RUN_STATUS_BUSY",
        "CASCADE_RUN_STATUS_CANCELING",
    }
)


def _is_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except PermissionError:
        return True
    except OSError:
        return False


def _read_hub_lockfile(path: Path) -> tuple[str, str] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    pid = data.get("pid")
    http_port = data.get("httpPort")
    csrf = data.get("csrfToken")
    if (
        isinstance(pid, int)
        and _is_pid_alive(pid)
        and http_port
        and isinstance(csrf, str)
        and csrf.strip()
    ):
        return str(http_port), csrf.strip()
    return None


def discover_ls_hub(daemon_dir: Path | None = None) -> tuple[str, str]:
    """Discover active Antigravity Hub httpPort and csrfToken.

    When daemon_dir is omitted, scans all ~/.gemini/*/daemon/hub_*.json files
    and picks the newest live entry.
    """
    candidates: list[Path]
    if daemon_dir is not None:
        if daemon_dir.is_file():
            found = _read_hub_lockfile(daemon_dir)
            if found is not None:
                return found
            raise RuntimeError(
                f"Antigravity hub config is invalid or its pid is not running: {daemon_dir}."
            )
        if not daemon_dir.is_dir():
            raise RuntimeError(
                f"Antigravity hub daemon directory not found: {daemon_dir}. "
                "Single authoritative LS path requires active Hub."
            )
        try:
            candidates = list(daemon_dir.glob("hub_*.json"))
        except OSError as exc:
            raise RuntimeError(
                f"Failed scanning hub lockfiles in {daemon_dir}: {exc}"
            ) from exc
        search_desc = str(daemon_dir)
    else:
        try:
            candidates = list(GEMINI_ROOT_DIR.glob("*/daemon/hub_*.json"))
        except OSError as exc:
            raise RuntimeError(
                f"Failed scanning hub lockfiles in {GEMINI_ROOT_DIR}: {exc}"
            ) from exc
        search_desc = str(GEMINI_ROOT_DIR / "*" / "daemon" / "hub_*.json")

    candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    for path in candidates:
        found = _read_hub_lockfile(path)
        if found is not None:
            return found

    raise RuntimeError(
        f"Antigravity hub is not running (no live hub_*.json in {search_desc}). "
        "Single authoritative LS path requires active Hub."
    )


def parse_connect_frames(buf: bytearray) -> list[tuple[int, dict[str, Any]]]:
    """Drain complete 5-byte Connect-RPC streaming envelopes from a mutable buffer."""
    frames: list[tuple[int, dict[str, Any]]] = []
    while len(buf) >= 5:
        flags, length = struct.unpack(">BI", buf[:5])
        if len(buf) < 5 + length:
            break
        raw_payload = bytes(buf[5 : 5 + length])
        del buf[: 5 + length]
        if flags & 0x01:
            raw_payload = gzip.decompress(raw_payload)
        decoded_str = raw_payload.decode("utf-8", errors="replace").strip()
        payload = json.loads(decoded_str) if decoded_str else {}
        if not isinstance(payload, dict):
            payload = {}
        frames.append((flags, payload))
    return frames


class LanguageServerClient:
    """Pure Connect-RPC transport and mapped LSS calls against Antigravity Hub."""

    def __init__(
        self,
        daemon_dir: Path | None = None,
        *,
        cache_ttl: float = HUB_CACHE_TTL,
    ) -> None:
        self._daemon_dir = daemon_dir
        self._cache_ttl = cache_ttl
        self._hub_cache: tuple[str, str, float] | None = None

    def resolve_hub(self, force_refresh: bool = False) -> tuple[str, str]:
        now = time.time()
        if not force_refresh and self._hub_cache is not None:
            port, csrf, ts = self._hub_cache
            if now - ts < self._cache_ttl:
                return port, csrf
        port, csrf = discover_ls_hub(self._daemon_dir)
        self._hub_cache = (port, csrf, now)
        return port, csrf

    def invalidate_hub(self) -> None:
        self._hub_cache = None

    async def call_unary(
        self, method: str, payload: dict[str, Any], timeout: float = 10.0
    ) -> dict[str, Any]:
        last_err: Exception | None = None
        for attempt in range(2):
            port, csrf = self.resolve_hub(force_refresh=attempt > 0)
            url = f"http://127.0.0.1:{port}{LSS_BASE_PATH}/{method}"
            headers = {
                "Content-Type": "application/json",
                "Connect-Protocol-Version": "1",
                "x-codeium-csrf-token": csrf,
            }
            try:
                async with httpx.AsyncClient(
                    trust_env=False, timeout=timeout
                ) as client:
                    resp = await client.post(url, json=payload, headers=headers)
                if resp.status_code != 200:
                    body = resp.text.strip()
                    msg = (
                        f"LS RPC {method} failed (HTTP {resp.status_code}): "
                        f"{body or resp.reason_phrase}"
                    )
                    if resp.status_code in (400, 404):
                        raise RuntimeError(msg)
                    self._hub_cache = None
                    last_err = RuntimeError(msg)
                    continue
                raw = resp.text.strip()
                parsed = json.loads(raw) if raw else {}
                return parsed if isinstance(parsed, dict) else {}
            except (httpx.HTTPError, json.JSONDecodeError, OSError) as exc:
                self._hub_cache = None
                last_err = RuntimeError(f"LS RPC {method} failed: {exc}")
        assert last_err is not None
        raise last_err

    async def stream_connect(
        self, method: str, payload: dict[str, Any]
    ) -> AsyncIterator[dict[str, Any]]:
        port, csrf = self.resolve_hub()
        url = f"http://127.0.0.1:{port}{LSS_BASE_PATH}/{method}"
        raw_body = json.dumps(payload).encode("utf-8")
        framed_req = struct.pack(">BI", 0, len(raw_body)) + raw_body
        headers = {
            "Content-Type": "application/connect+json",
            "Connect-Protocol-Version": "1",
            "Accept-Encoding": "identity",
            "Connect-Accept-Encoding": "identity",
            "x-codeium-csrf-token": csrf,
        }
        timeout = httpx.Timeout(connect=5.0, read=None, write=10.0, pool=5.0)
        async with (
            httpx.AsyncClient(trust_env=False, timeout=timeout) as client,
            client.stream("POST", url, content=framed_req, headers=headers) as resp,
        ):
            if resp.status_code != 200:
                err_body = (
                    (await resp.aread()).decode("utf-8", errors="replace").strip()
                )
                raise RuntimeError(
                    f"LS stream {method} failed (HTTP {resp.status_code}): {err_body}"
                )
            buf = bytearray()
            async for chunk in resp.aiter_bytes():
                if not chunk:
                    continue
                buf.extend(chunk)
                for flags, msg in parse_connect_frames(buf):
                    if flags & 0x02:
                        err = msg.get("error")
                        if err:
                            raise RuntimeError(f"LS stream {method} error: {err}")
                        return
                    yield msg

    # --- Mapped LSS RPCs ---

    async def get_user_status(self) -> dict[str, Any]:
        return await self.call_unary("GetUserStatus", {})

    async def list_projects(self) -> list[str]:
        res = await self.call_unary("ListProjects", {})
        return [str(p) for p in (res.get("projectIds") or [])]

    async def read_projects(self, ids: list[str]) -> list[dict[str, Any]]:
        res = await self.call_unary("ReadProjects", {"ids": ids})
        return [p for p in (res.get("projects") or []) if isinstance(p, dict)]

    async def resolve_project_id_for_cwd(self, cwd: str | Path) -> str:
        resolved = Path(cwd).expanduser().resolve()
        pids = await self.list_projects()
        if not pids:
            raise RuntimeError(
                f"No Antigravity projects returned by LS for workspace '{resolved}'."
            )
        for proj in await self.read_projects(pids):
            resources = (proj.get("projectResources") or {}).get("resources") or []
            for res in resources:
                if not isinstance(res, dict):
                    continue
                f_uri = res.get("folderUri") or (res.get("gitFolder") or {}).get(
                    "folderUri"
                )
                if f_uri:
                    f_path = (
                        Path(str(f_uri).removeprefix("file://")).expanduser().resolve()
                    )
                    if f_path == resolved:
                        return str(proj.get("id") or "")
        raise RuntimeError(
            f"No Antigravity project found matching cwd '{resolved}' via LS."
        )

    async def start_cascade(
        self,
        project_id: str,
        model_enum: str,
        cascade_id: str | None = None,
    ) -> str:
        sid = cascade_id or str(uuid4())
        res = await self.call_unary(
            "StartCascade",
            {
                "cascadeId": sid,
                "source": "CORTEX_TRAJECTORY_SOURCE_CASCADE_CLIENT",
                "workspaceUris": [],
                "requestedModel": model_enum,
                "projectEnvConfig": {
                    "projectId": project_id,
                    "defaultProjectEnvironment": {},
                },
                "metadata": {
                    "ideName": "antigravity",
                    "extensionName": "antigravity",
                    "locale": "en",
                },
            },
        )
        return str(res.get("cascadeId") or sid)

    async def send_user_cascade_message(
        self,
        cascade_id: str,
        items: list[dict[str, Any]],
        media: list[dict[str, Any]],
        model_enum: str,
    ) -> dict[str, Any]:
        return await self.call_unary(
            "SendUserCascadeMessage",
            {
                "cascadeId": cascade_id,
                "items": items,
                "media": media,
                "cascadeConfig": {
                    "plannerConfig": {
                        "planModel": model_enum,
                        "supportsLatexRendering": True,
                        "conversational": {
                            "plannerMode": "CONVERSATIONAL_PLANNER_MODE_DEFAULT",
                            "agenticMode": True,
                        },
                    },
                    "executorConfig": {"useCoreDirect": True},
                },
                "deliveryStrategy": "MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION",
            },
        )

    async def cancel_cascade(
        self, cascade_id: str, *, kill_background_tasks: bool = True
    ) -> dict[str, Any]:
        return await self.call_unary(
            "CancelCascadeInvocation",
            {
                "cascadeId": cascade_id,
                "killBackgroundTasks": kill_background_tasks,
            },
        )

    async def send_agent_message(
        self,
        recipient: str,
        content: str,
        *,
        sender_id: str = "agent-ctl",
        display_title: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "recipient": recipient,
            "content": content,
            "senderId": sender_id,
        }
        if display_title:
            payload["displayTitle"] = display_title
        return await self.call_unary("SendAgentMessage", payload)

    async def update_conversation_annotations(
        self,
        cascade_id: str,
        annotations: dict[str, Any],
        *,
        merge: bool = True,
    ) -> dict[str, Any]:
        return await self.call_unary(
            "UpdateConversationAnnotations",
            {
                "cascadeId": cascade_id,
                "annotations": annotations,
                "mergeAnnotations": merge,
            },
        )

    async def rename_cascade(self, cascade_id: str, title: str) -> dict[str, Any]:
        clean_title = title.strip()
        if not clean_title:
            raise ValueError("Cascade title cannot be empty.")
        return await self.update_conversation_annotations(
            cascade_id, {"title": clean_title}
        )

    async def set_archived(self, cascade_id: str, archived: bool) -> dict[str, Any]:
        return await self.update_conversation_annotations(
            cascade_id, {"archived": archived}
        )

    async def get_cascade_trajectory(self, cascade_id: str) -> dict[str, Any]:
        return await self.call_unary("GetCascadeTrajectory", {"cascadeId": cascade_id})

    async def get_model_response(
        self,
        prompt: str,
        model: str,
        *,
        system_prompt: str | None = None,
        thinking_level: str | None = None,
        media: list[dict[str, Any]] | None = None,
        tools: list[dict[str, Any]] | None = None,
        tool_choice: dict[str, Any] | None = None,
        timeout: float = 60.0,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"prompt": prompt, "model": model}
        if system_prompt:
            payload["systemPrompt"] = system_prompt
        if thinking_level:
            payload["thinkingLevel"] = thinking_level
        if media:
            payload["media"] = media
        if tools:
            payload["tools"] = tools
        if tool_choice:
            payload["toolChoice"] = tool_choice
        return await self.call_unary("GetModelResponse", payload, timeout=timeout)

    def subscribe_summaries(self) -> AsyncIterator[dict[str, Any]]:
        return self.stream_connect("JetboxSubscribeToSummaries", {})

    def stream_agent_state(
        self,
        cascade_id: str,
        subscriber_id: str,
        *,
        start_index: int = -80,
    ) -> AsyncIterator[dict[str, Any]]:
        return self.stream_connect(
            "StreamAgentStateUpdates",
            {
                "conversationId": cascade_id,
                "subscriberId": subscriber_id,
                "initialStepsPageBounds": {"startIndex": start_index},
                "trajectoryVerbosity": "CLIENT_TRAJECTORY_VERBOSITY_FULL",
            },
        )
