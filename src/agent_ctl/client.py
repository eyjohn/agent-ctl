"""Connect-RPC client for dispatching to Antigravity cascades with incremental streaming."""

from __future__ import annotations

import asyncio
import base64
import mimetypes
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

from agent_ls import (
    RUNNING_CASCADE_STATUSES,
    LanguageServerClient,
    discover_ls_hub,
    parse_connect_frames,
)

__all__ = [
    "CascadeDispatchClient",
    "StreamChunk",
    "discover_ls_hub",
    "parse_connect_frames",
]

INTERNAL_IGNORED_STEP_TYPES: frozenset[str] = frozenset(
    {
        "CORTEX_STEP_TYPE_UNSPECIFIED",
        "CORTEX_STEP_TYPE_CHECKPOINT",
        "CORTEX_STEP_TYPE_CONVERSATION_HISTORY",
        "CORTEX_STEP_TYPE_KNOWLEDGE_ARTIFACTS",
        "CORTEX_STEP_TYPE_WAIT",
        "CORTEX_STEP_TYPE_DUMMY",
        "CORTEX_STEP_TYPE_TASK_BOUNDARY",
        "CORTEX_STEP_TYPE_EPHEMERAL_MESSAGE",
        "CORTEX_STEP_TYPE_MEMORY",
        "CORTEX_STEP_TYPE_RETRIEVE_MEMORY",
        "CORTEX_STEP_TYPE_DIRECTORY_RULES",
    }
)

TOOL_PAYLOAD_KEYS: tuple[str, ...] = (
    "runCommand",
    "viewFile",
    "codeAction",
    "grepSearch",
    "find",
    "listDirectory",
    "mcpTool",
    "searchWeb",
    "readUrlContent",
    "invokeSubagent",
    "generic",
    "commandStatus",
    "sendCommandInput",
    "deleteDirectory",
    "move",
    "fileChange",
    "listResources",
    "readResource",
    "generateImage",
    "browserSubagent",
    "openBrowserUrl",
    "executeBrowserJavascript",
    "captureBrowserScreenshot",
    "clickBrowserPixel",
    "readNotebook",
    "editNotebook",
    "executeNotebook",
    "gitCommit",
    "lintDiff",
    "codeSearch",
    "shellExec",
    "writeBlob",
    "askQuestion",
)


@dataclass(frozen=True)
class StreamChunk:
    """Incremental update emitted while streaming a cascade turn."""

    kind: str  # "thought" | "message" | "tool" | "error" | "waiting" | "status"
    cascade_id: str
    step_index: int = -1
    delta: str = ""
    status: str = ""
    data: dict[str, Any] = field(default_factory=dict)


def _infer_tool_summary(step: dict[str, Any]) -> tuple[str, str]:
    meta = step.get("metadata") or {}
    tc = meta.get("toolCall") or {}
    name = str(tc.get("name") or "")
    if not name:
        for key in TOOL_PAYLOAD_KEYS:
            if key in step:
                name = key
                break
    if not name:
        name = str(step.get("type") or "tool").removeprefix("CORTEX_STEP_TYPE_").lower()

    summary = str(meta.get("toolSummary") or "").strip()
    if not summary and isinstance(step.get("runCommand"), dict):
        summary = str(
            step["runCommand"].get("commandLine")
            or step["runCommand"].get("command")
            or ""
        ).strip()
    if not summary and isinstance(step.get("viewFile"), dict):
        summary = str(step["viewFile"].get("absolutePath") or "").strip()
    if not summary and isinstance(step.get("codeAction"), dict):
        summary = str(step["codeAction"].get("description") or "").strip()
    if not summary and isinstance(step.get("generic"), dict):
        res = step["generic"].get("result")
        if isinstance(res, dict):
            ri = res.get("stepRenderInfo")
            if isinstance(ri, dict):
                summary = str(ri.get("title") or "").strip()
    return name, summary


def _extract_error_text(step: dict[str, Any]) -> str:
    err = (step.get("errorMessage") or {}).get("error") or {}
    summary = str(err.get("userErrorMessage") or "").strip()
    detail = str(err.get("shortError") or err.get("fullError") or "").strip()
    if summary and detail and detail != summary:
        return f"{summary}\n{detail}"
    return summary or detail or "Agent execution terminated due to error."


def _summary_cwd(summary: dict[str, Any]) -> str:
    workspaces = summary.get("workspaces") or []
    for ws in workspaces:
        if isinstance(ws, dict):
            uri = ws.get("workspaceFolderAbsoluteUri") or ws.get("gitRootAbsoluteUri")
            if isinstance(uri, str) and uri.strip():
                return str(
                    Path(uri.removeprefix("file://").strip()).expanduser().resolve()
                )
    traj_meta = summary.get("trajectoryMetadata") or {}
    for uri in traj_meta.get("workspaceUris") or []:
        if isinstance(uri, str) and uri.strip():
            return str(Path(uri.removeprefix("file://").strip()).expanduser().resolve())
    for ws in traj_meta.get("workspaces") or []:
        if isinstance(ws, dict):
            uri = ws.get("workspaceFolderAbsoluteUri") or ws.get("gitRootAbsoluteUri")
            if isinstance(uri, str) and uri.strip():
                return str(
                    Path(uri.removeprefix("file://").strip()).expanduser().resolve()
                )
    return ""


def _is_top_level_summary(summary: dict[str, Any]) -> bool:
    if summary.get("parentCascadeId"):
        return False
    traj_meta = summary.get("trajectoryMetadata") or {}
    if traj_meta.get("parentConversationId"):
        return False
    traj_type = str(summary.get("trajectoryType") or "")
    return not (
        traj_type
        and traj_type
        not in (
            "CORTEX_TRAJECTORY_TYPE_UNSPECIFIED",
            "CORTEX_TRAJECTORY_TYPE_CASCADE",
        )
    )


def _summary_title(summary: dict[str, Any]) -> str:
    annotations = summary.get("annotations") or {}
    ann_title = str(annotations.get("title") or "").strip()
    if ann_title:
        return ann_title
    raw_summary = str(summary.get("summary") or "").strip()
    return raw_summary or "Untitled Session"


def _compute_delta(prev: str, current: str) -> str:
    if not current or current == prev:
        return ""
    if current.startswith(prev):
        return current[len(prev) :]
    return current


def _prepare_media_attachments(paths: list[Path]) -> list[dict[str, Any]]:
    media_items: list[dict[str, Any]] = []
    for path in paths:
        resolved = path.expanduser().resolve()
        if not resolved.is_file():
            raise FileNotFoundError(f"Attachment not found: {resolved}")
        mime_type, _ = mimetypes.guess_type(str(resolved))
        b64_data = base64.b64encode(resolved.read_bytes()).decode("ascii")
        media_items.append(
            {
                "mimeType": mime_type or "application/octet-stream",
                "inlineData": b64_data,
                "displayName": resolved.name,
                "description": resolved.name,
            }
        )
    return media_items


class CascadeDispatchClient:
    """High-level cascade dispatch and incremental streaming over LanguageServerClient."""

    def __init__(self, daemon_dir: Path | None = None) -> None:
        self._ls = LanguageServerClient(daemon_dir=daemon_dir)

    async def call_unary(
        self, method: str, payload: dict[str, Any], timeout: float = 15.0
    ) -> dict[str, Any]:
        return await self._ls.call_unary(method, payload, timeout=timeout)

    def stream_connect(
        self, method: str, payload: dict[str, Any]
    ) -> AsyncIterator[dict[str, Any]]:
        return self._ls.stream_connect(method, payload)

    async def get_available_models(self) -> list[dict[str, Any]]:
        status_res = await self.call_unary("GetUserStatus", {})
        client_configs = (
            status_res.get("userStatus", {})
            .get("cascadeModelConfigData", {})
            .get("clientModelConfigs", [])
        )
        models: list[dict[str, Any]] = []
        seen: set[str] = set()
        for c in client_configs:
            if not isinstance(c, dict):
                continue
            mid = c.get("modelId")
            lbl = c.get("label")
            menum = (c.get("modelOrAlias") or {}).get("model")
            if mid and lbl and str(mid) not in seen:
                seen.add(str(mid))
                entry: dict[str, Any] = {
                    "id": str(mid),
                    "label": str(lbl),
                    "modelEnum": str(menum or ""),
                }
                quota = c.get("quotaInfo")
                if isinstance(quota, dict):
                    entry["quota"] = {
                        "remainingFraction": quota.get("remainingFraction"),
                        "resetTime": quota.get("resetTime"),
                    }
                models.append(entry)
        return models

    async def resolve_model_enum(self, model: str | None) -> str:
        if model and model.startswith("MODEL_"):
            return model
        models = await self.get_available_models()
        if model:
            needle = model.strip().lower()
            for m in models:
                if (m["id"].lower() == needle or m["label"].lower() == needle) and m[
                    "modelEnum"
                ]:
                    return str(m["modelEnum"])
            raise RuntimeError(
                f"Unknown model '{model}'. Run 'agent-ctl models' to list options."
            )
        if models and models[0]["modelEnum"]:
            return models[0]["modelEnum"]
        return "MODEL_PLACEHOLDER_M319"

    async def start_cascade(
        self, cwd: str | Path, model: str | None = None
    ) -> tuple[str, str]:
        """Create a new cascade session and return (cascade_id, model_enum)."""
        project_id = await self._ls.resolve_project_id_for_cwd(cwd)
        model_enum = await self.resolve_model_enum(model)
        sid = await self._ls.start_cascade(project_id, model_enum)
        return sid, model_enum

    async def send_message(
        self,
        cascade_id: str,
        prompt: str,
        *,
        attachments: list[Path] | None = None,
        model_enum: str | None = None,
    ) -> None:
        resolved_model = model_enum or await self.resolve_model_enum(None)
        items = [{"text": prompt.strip()}] if prompt.strip() else []
        media = _prepare_media_attachments(attachments or [])
        if not items and not media:
            raise ValueError("Prompt or attachment is required.")
        await self._ls.send_user_cascade_message(
            cascade_id, items, media, resolved_model
        )

    async def send_agent_message(
        self,
        conversation_id: str,
        content: str,
        *,
        sender_id: str = "agent-ctl",
        display_title: str | None = None,
    ) -> None:
        text = content.strip()
        if not text:
            raise ValueError("Message content is required.")
        await self._ls.send_agent_message(
            conversation_id,
            text,
            sender_id=sender_id,
            display_title=display_title,
        )

    async def cancel(self, cascade_id: str) -> None:
        await self._ls.cancel_cascade(cascade_id, kill_background_tasks=True)

    async def rename(self, cascade_id: str, title: str) -> str:
        clean_title = title.strip()
        if not clean_title:
            raise ValueError("Cascade title cannot be empty.")
        await self._ls.rename_cascade(cascade_id, clean_title)
        return clean_title

    async def set_archived(self, cascade_id: str, archived: bool) -> None:
        await self._ls.set_archived(cascade_id, archived)

    async def get_model_response(
        self,
        prompt: str,
        *,
        model: str | None = None,
        system_prompt: str | None = None,
        thinking_level: str | None = None,
        attachments: list[Path] | None = None,
        tools: list[dict[str, Any]] | None = None,
        tool_choice: dict[str, Any] | None = None,
        timeout: float = 60.0,
    ) -> dict[str, Any]:
        media = _prepare_media_attachments(attachments or [])
        if not prompt.strip() and not media:
            raise ValueError("Prompt or attachment is required.")
        model_enum = await self.resolve_model_enum(model)
        return await self._ls.get_model_response(
            prompt,
            model_enum,
            system_prompt=system_prompt,
            thinking_level=thinking_level,
            media=media or None,
            tools=tools,
            tool_choice=tool_choice,
            timeout=timeout,
        )

    async def list_cascades(
        self,
        cwd: str | Path | None = None,
        *,
        running_only: bool = False,
        include_archived: bool = False,
        archived_only: bool = False,
    ) -> list[dict[str, Any]]:
        target_cwd = str(Path(cwd).expanduser().resolve()) if cwd is not None else None
        summaries: dict[str, dict[str, Any]] = {}
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 4.0
        async for frame in self.stream_connect("JetboxSubscribeToSummaries", {}):
            updates = frame.get("updates")
            if isinstance(updates, dict):
                for sid, summary in updates.items():
                    if isinstance(summary, dict):
                        summaries[str(sid)] = summary
            if not isinstance(updates, dict) or len(updates) < 100:
                break
            if loop.time() >= deadline:
                break

        out: list[dict[str, Any]] = []
        for sid, summary in summaries.items():
            if not _is_top_level_summary(summary):
                continue
            s_cwd = _summary_cwd(summary)
            if target_cwd is not None and s_cwd != target_cwd:
                continue
            annotations = summary.get("annotations") or {}
            is_archived = bool(annotations.get("archived", False))
            if archived_only and not is_archived:
                continue
            if not archived_only and not include_archived and is_archived:
                continue
            status = str(summary.get("status") or "")
            is_running = status in RUNNING_CASCADE_STATUSES
            if running_only and not is_running:
                continue
            out.append(
                {
                    "cascade_id": sid,
                    "title": _summary_title(summary),
                    "cwd": s_cwd,
                    "status": status,
                    "is_running": is_running,
                    "is_archived": is_archived,
                    "step_count": int(summary.get("stepCount") or 0),
                    "last_modified": str(summary.get("lastModifiedTime") or ""),
                }
            )
        out.sort(key=lambda item: item["last_modified"], reverse=True)
        return out

    async def stream_cascade(
        self,
        cascade_id: str,
        *,
        on_ready: Callable[[], asyncio.Future[Any] | Any] | None = None,
        seed_initial: bool = True,
        expect_run: bool = False,
        timeout: float | None = None,
    ) -> AsyncIterator[StreamChunk]:
        """Stream incremental deltas for a cascade until it finishes running."""
        payload = {
            "conversationId": cascade_id,
            "subscriberId": f"agent-ctl-{uuid4()}",
            "initialStepsPageBounds": {"startIndex": -80},
            "trajectoryVerbosity": "CLIENT_TRAJECTORY_VERBOSITY_FULL",
        }
        printed_thoughts: dict[int, str] = {}
        printed_messages: dict[int, str] = {}
        seen_tools: dict[int, tuple[str, str, str]] = {}
        emitted_errors: set[int] = set()
        emitted_waiting: set[int] = set()

        seeded = not seed_initial
        ready_fired = False
        saw_running = expect_run
        current_status = ""

        async def _iter_updates() -> AsyncIterator[StreamChunk]:
            nonlocal seeded, ready_fired, saw_running, current_status
            async for update in self.stream_connect("StreamAgentStateUpdates", payload):
                has_status = bool(update.get("status"))
                if has_status:
                    current_status = str(update["status"])
                    if current_status in RUNNING_CASCADE_STATUSES:
                        saw_running = True

                mtu = update.get("mainTrajectoryUpdate") or {}
                su = mtu.get("stepsUpdate") or {}
                indices = su.get("indices") or []
                steps = su.get("steps") or []
                pairs = sorted(
                    (
                        (int(i), s)
                        for i, s in zip(indices, steps, strict=False)
                        if isinstance(s, dict)
                    ),
                    key=lambda p: p[0],
                )

                if not seeded:
                    for idx, step in pairs:
                        stype = str(step.get("type") or "")
                        if stype == "CORTEX_STEP_TYPE_PLANNER_RESPONSE":
                            pr = step.get("plannerResponse") or {}
                            printed_thoughts[idx] = str(pr.get("thinking") or "")
                            printed_messages[idx] = str(
                                pr.get("response") or pr.get("modifiedResponse") or ""
                            )
                        elif stype == "CORTEX_STEP_TYPE_ERROR_MESSAGE":
                            emitted_errors.add(idx)
                        else:
                            t_name, t_sum = _infer_tool_summary(step)
                            seen_tools[idx] = (
                                str(step.get("status") or ""),
                                t_name,
                                t_sum,
                            )
                    seeded = True
                    if not ready_fired:
                        ready_fired = True
                        if on_ready is not None:
                            res = on_ready()
                            if asyncio.iscoroutine(res):
                                await res
                    continue

                if not ready_fired:
                    ready_fired = True
                    if on_ready is not None:
                        res = on_ready()
                        if asyncio.iscoroutine(res):
                            await res

                waiting_hit = False
                for idx, step in pairs:
                    stype = str(step.get("type") or "")
                    raw_status = str(step.get("status") or "")
                    meta = step.get("metadata") or {}

                    if stype == "CORTEX_STEP_TYPE_PLANNER_RESPONSE":
                        pr = step.get("plannerResponse") or {}
                        thinking = str(pr.get("thinking") or "")
                        thought_delta = _compute_delta(
                            printed_thoughts.get(idx, ""), thinking
                        )
                        if thought_delta:
                            printed_thoughts[idx] = thinking
                            yield StreamChunk(
                                kind="thought",
                                cascade_id=cascade_id,
                                step_index=idx,
                                delta=thought_delta,
                                status=raw_status,
                            )
                        msg = str(
                            pr.get("response") or pr.get("modifiedResponse") or ""
                        )
                        msg_delta = _compute_delta(printed_messages.get(idx, ""), msg)
                        if msg_delta:
                            printed_messages[idx] = msg
                            yield StreamChunk(
                                kind="message",
                                cascade_id=cascade_id,
                                step_index=idx,
                                delta=msg_delta,
                                status=raw_status,
                            )
                    elif stype == "CORTEX_STEP_TYPE_ERROR_MESSAGE":
                        if idx not in emitted_errors:
                            emitted_errors.add(idx)
                            yield StreamChunk(
                                kind="error",
                                cascade_id=cascade_id,
                                step_index=idx,
                                delta=_extract_error_text(step),
                                status="failed",
                            )
                    else:
                        has_tool = (
                            bool(meta.get("toolCall"))
                            or "requestedInteraction" in step
                            or any(k in step for k in TOOL_PAYLOAD_KEYS)
                        )
                        if has_tool and stype not in INTERNAL_IGNORED_STEP_TYPES:
                            t_name, t_sum = _infer_tool_summary(step)
                            sig = (raw_status, t_name, t_sum)
                            if seen_tools.get(idx) != sig:
                                seen_tools[idx] = sig
                                yield StreamChunk(
                                    kind="tool",
                                    cascade_id=cascade_id,
                                    step_index=idx,
                                    delta=t_sum,
                                    status=raw_status,
                                    data={"tool": t_name, "summary": t_sum},
                                )
                            if (
                                raw_status == "CORTEX_STEP_STATUS_WAITING"
                                and idx not in emitted_waiting
                            ):
                                emitted_waiting.add(idx)
                                waiting_hit = True
                                yield StreamChunk(
                                    kind="waiting",
                                    cascade_id=cascade_id,
                                    step_index=idx,
                                    delta=t_sum or "Waiting for user interaction",
                                    status=raw_status,
                                )

                if waiting_hit:
                    yield StreamChunk(
                        kind="status",
                        cascade_id=cascade_id,
                        status="waiting",
                        data={"is_running": False, "waiting": True},
                    )
                    return

                if (
                    saw_running
                    and has_status
                    and current_status not in RUNNING_CASCADE_STATUSES
                ):
                    yield StreamChunk(
                        kind="status",
                        cascade_id=cascade_id,
                        status="completed",
                        data={
                            "is_running": False,
                            "cascade_status": current_status,
                        },
                    )
                    return

        async with asyncio.timeout(timeout):
            async for chunk in _iter_updates():
                yield chunk
