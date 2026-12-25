"""CLI entrypoint for agent-ctl."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Any

from .client import CascadeDispatchClient


def _format_tool_status(status: str) -> str:
    return status.removeprefix("CORTEX_STEP_STATUS_").lower() or "running"


def _emit_json(obj: dict[str, Any]) -> None:
    print(json.dumps(obj, ensure_ascii=False), flush=True)


async def _stream_and_print(
    client: CascadeDispatchClient,
    conversation_id: str,
    *,
    on_ready: Any = None,
    seed_initial: bool = True,
    expect_run: bool = False,
    timeout: float | None = None,
    show_thinking: bool = False,
    show_tools: bool = True,
    json_mode: bool = False,
) -> int:
    """Consume incremental stream chunks and return exit code (0=ok, 1=error, 2=waiting)."""
    saw_error = False
    saw_waiting = False
    wrote_stdout = False
    last_was_thought = False

    async for chunk in client.stream_cascade(
        conversation_id,
        on_ready=on_ready,
        seed_initial=seed_initial,
        expect_run=expect_run,
        timeout=timeout,
    ):
        if json_mode:
            _emit_json(
                {
                    "type": chunk.kind,
                    "conversation_id": chunk.cascade_id,
                    "step_index": chunk.step_index,
                    "delta": chunk.delta,
                    "status": chunk.status,
                    **({"data": chunk.data} if chunk.data else {}),
                }
            )
            if chunk.kind == "error":
                saw_error = True
            elif chunk.kind == "waiting":
                saw_waiting = True
            continue

        if chunk.kind == "thought":
            if show_thinking and chunk.delta:
                if not last_was_thought:
                    sys.stderr.write("[thinking] ")
                sys.stderr.write(chunk.delta)
                sys.stderr.flush()
                last_was_thought = True
        elif chunk.kind == "message":
            if last_was_thought:
                sys.stderr.write("\n")
                sys.stderr.flush()
                last_was_thought = False
            if chunk.delta:
                sys.stdout.write(chunk.delta)
                sys.stdout.flush()
                wrote_stdout = True
        elif chunk.kind == "tool":
            if show_tools:
                if last_was_thought:
                    sys.stderr.write("\n")
                    sys.stderr.flush()
                    last_was_thought = False
                t_name = chunk.data.get("tool") or "tool"
                t_stat = _format_tool_status(chunk.status)
                detail = f": {chunk.delta}" if chunk.delta else ""
                sys.stderr.write(f"[tool:{t_stat}] {t_name}{detail}\n")
                sys.stderr.flush()
        elif chunk.kind == "error":
            saw_error = True
            if last_was_thought:
                sys.stderr.write("\n")
                sys.stderr.flush()
                last_was_thought = False
            sys.stderr.write(f"\n[error] {chunk.delta}\n")
            sys.stderr.flush()
        elif chunk.kind == "waiting":
            saw_waiting = True
            if last_was_thought:
                sys.stderr.write("\n")
                sys.stderr.flush()
                last_was_thought = False
            sys.stderr.write(f"\n[waiting] {chunk.delta}\n")
            sys.stderr.flush()

    if not json_mode:
        if last_was_thought:
            sys.stderr.write("\n")
            sys.stderr.flush()
        if wrote_stdout:
            sys.stdout.write("\n")
            sys.stdout.flush()

    if saw_error:
        return 1
    if saw_waiting:
        return 2
    return 0


def _read_prompt(raw_prompt: str | None) -> str:
    if raw_prompt == "-" or (raw_prompt is None and not sys.stdin.isatty()):
        return sys.stdin.read()
    return raw_prompt or ""


def _make_client(args: argparse.Namespace) -> CascadeDispatchClient:
    hub_config = Path(args.hub_config).expanduser() if args.hub_config else None
    return CascadeDispatchClient(daemon_dir=hub_config)


async def _cmd_new(args: argparse.Namespace) -> int:
    client = _make_client(args)
    prompt = _read_prompt(args.prompt)
    attachments = [Path(p) for p in (args.attach or [])]
    has_payload = bool(prompt.strip() or attachments)
    cwd = args.workspace or os.getcwd()

    conversation_id, model_enum = await client.start_cascade(cwd, model=args.model)

    async def _apply_title() -> str | None:
        if args.title and args.title.strip():
            return await client.rename(conversation_id, args.title)
        return None

    if not has_payload:
        title = await _apply_title()
        if args.json:
            payload: dict[str, Any] = {
                "type": "created",
                "conversation_id": conversation_id,
            }
            if title:
                payload["title"] = title
            _emit_json(payload)
        else:
            print(conversation_id)
        return 0

    async def _send() -> None:
        await client.send_message(
            conversation_id,
            prompt,
            attachments=attachments,
            model_enum=model_enum,
        )

    if not args.wait:
        await _send()
        title = await _apply_title()
        if args.json:
            payload = {
                "type": "created",
                "conversation_id": conversation_id,
                "sent": True,
            }
            if title:
                payload["title"] = title
            _emit_json(payload)
        else:
            print(conversation_id)
        return 0

    if args.json:
        _emit_json(
            {
                "type": "created",
                "conversation_id": conversation_id,
                "sent": True,
            }
        )
    else:
        sys.stderr.write(f"[conversation] {conversation_id}\n")
        sys.stderr.flush()

    try:
        rc = await _stream_and_print(
            client,
            conversation_id,
            on_ready=_send,
            seed_initial=False,
            expect_run=True,
            timeout=args.timeout,
            show_thinking=args.thinking,
            show_tools=not args.no_tools,
            json_mode=args.json,
        )
        await _apply_title()
        return rc
    except TimeoutError:
        sys.stderr.write(
            f"\n[timeout] Conversation {conversation_id} did not finish within {args.timeout}s\n"
        )
        return 124
    except KeyboardInterrupt:
        if args.cancel_on_interrupt:
            await client.cancel(conversation_id)
            sys.stderr.write(f"\n[cancelled] {conversation_id}\n")
        return 130


async def _cmd_send(args: argparse.Namespace) -> int:
    client = _make_client(args)
    prompt = _read_prompt(args.prompt)
    attachments = [Path(p) for p in (args.attach or [])]

    if args.system and attachments:
        raise ValueError("--attach is not supported with --system.")
    if not prompt.strip() and not attachments:
        raise ValueError("A prompt or --attach file is required.")

    if args.conversation:
        conversation_id = args.conversation
        model_enum = (
            await client.resolve_model_enum(args.model)
            if args.model and not args.system
            else None
        )
        created = False
    else:
        cwd = args.workspace or os.getcwd()
        conversation_id, model_enum = await client.start_cascade(cwd, model=args.model)
        created = True

    async def _send() -> None:
        if args.system:
            await client.send_agent_message(
                conversation_id,
                prompt,
                sender_id=args.sender,
                display_title=args.title,
            )
        else:
            await client.send_message(
                conversation_id,
                prompt,
                attachments=attachments,
                model_enum=model_enum,
            )

    if not args.wait:
        await _send()
        if args.json:
            _emit_json(
                {
                    "type": "sent",
                    "conversation_id": conversation_id,
                    "created": created,
                }
            )
        else:
            print(conversation_id)
        return 0

    if args.json:
        _emit_json(
            {
                "type": "sent",
                "conversation_id": conversation_id,
                "created": created,
            }
        )
    else:
        sys.stderr.write(f"[conversation] {conversation_id}\n")
        sys.stderr.flush()

    try:
        return await _stream_and_print(
            client,
            conversation_id,
            on_ready=_send,
            seed_initial=not created,
            expect_run=True,
            timeout=args.timeout,
            show_thinking=args.thinking,
            show_tools=not args.no_tools,
            json_mode=args.json,
        )
    except TimeoutError:
        sys.stderr.write(
            f"\n[timeout] Conversation {conversation_id} did not finish within {args.timeout}s\n"
        )
        return 124
    except KeyboardInterrupt:
        if args.cancel_on_interrupt:
            await client.cancel(conversation_id)
            sys.stderr.write(f"\n[cancelled] {conversation_id}\n")
        return 130


async def _cmd_watch(args: argparse.Namespace) -> int:
    client = _make_client(args)
    try:
        return await _stream_and_print(
            client,
            args.conversation_id,
            seed_initial=False,
            expect_run=True,
            timeout=args.timeout,
            show_thinking=args.thinking,
            show_tools=not args.no_tools,
            json_mode=args.json,
        )
    except TimeoutError:
        sys.stderr.write(
            f"\n[timeout] Conversation {args.conversation_id} did not finish within {args.timeout}s\n"
        )
        return 124
    except KeyboardInterrupt:
        if args.cancel_on_interrupt:
            await client.cancel(args.conversation_id)
            sys.stderr.write(f"\n[cancelled] {args.conversation_id}\n")
        return 130


async def _cmd_list(args: argparse.Namespace) -> int:
    client = _make_client(args)
    cwd = None if args.all else args.workspace
    items = await client.list_cascades(
        cwd=cwd,
        running_only=args.running,
        include_archived=args.all or args.include_archived,
        archived_only=args.archived,
    )
    if args.limit > 0:
        items = items[: args.limit]
    if args.json:
        out = [
            {
                "conversation_id": item["cascade_id"],
                "title": item["title"],
                "workspace": item["cwd"],
                "status": item["status"],
                "is_running": item["is_running"],
                "is_archived": item["is_archived"],
                "step_count": item["step_count"],
                "last_modified": item["last_modified"],
            }
            for item in items
        ]
        print(json.dumps(out, indent=2))
        return 0
    if not items:
        print("No conversations found.")
        return 0
    for item in items:
        state = "running" if item["is_running"] else "idle"
        if item.get("is_archived"):
            state = f"{state},archived"
        print(
            f"{item['cascade_id']}  [{state}]  ({item['step_count']} steps)  "
            f"{item['title']}  {item['cwd']}"
        )
    return 0


async def _cmd_models(args: argparse.Namespace) -> int:
    client = _make_client(args)
    models = await client.get_available_models()
    if args.json:
        print(json.dumps(models, indent=2))
        return 0
    for m in models:
        quota = m.get("quota") or {}
        rem = quota.get("remainingFraction")
        reset = quota.get("resetTime")
        if isinstance(rem, int | float):
            quota_str = f"{rem * 100:.1f}%"
            if reset:
                quota_str = f"{quota_str} (reset {reset})"
        else:
            quota_str = "-"
        print(f"{m['id']}\t{m['label']}\t{m['modelEnum']}\t{quota_str}")
    return 0


async def _cmd_cancel(args: argparse.Namespace) -> int:
    client = _make_client(args)
    await client.cancel(args.conversation_id)
    if args.json:
        _emit_json({"type": "cancelled", "conversation_id": args.conversation_id})
    else:
        print(f"Cancelled {args.conversation_id}")
    return 0


async def _cmd_rename(args: argparse.Namespace) -> int:
    client = _make_client(args)
    title = await client.rename(args.conversation_id, args.title)
    if args.json:
        _emit_json(
            {
                "type": "renamed",
                "conversation_id": args.conversation_id,
                "title": title,
            }
        )
    else:
        print(f"Renamed {args.conversation_id} -> {title}")
    return 0


async def _cmd_archive(args: argparse.Namespace) -> int:
    client = _make_client(args)
    await client.set_archived(args.conversation_id, True)
    if args.json:
        _emit_json(
            {
                "type": "archived",
                "conversation_id": args.conversation_id,
                "archived": True,
            }
        )
    else:
        print(f"Archived {args.conversation_id}")
    return 0


async def _cmd_unarchive(args: argparse.Namespace) -> int:
    client = _make_client(args)
    await client.set_archived(args.conversation_id, False)
    if args.json:
        _emit_json(
            {
                "type": "unarchived",
                "conversation_id": args.conversation_id,
                "archived": False,
            }
        )
    else:
        print(f"Unarchived {args.conversation_id}")
    return 0


def _load_tools_arg(raw: str | None) -> list[dict[str, Any]] | None:
    if not raw:
        return None
    if raw.startswith("@"):
        text = Path(raw[1:]).expanduser().read_text(encoding="utf-8")
    else:
        text = raw
    parsed = json.loads(text)
    if not isinstance(parsed, list) or not all(isinstance(x, dict) for x in parsed):
        raise ValueError("--tools must be a JSON array of tool definition objects.")
    return parsed


async def _cmd_call(args: argparse.Namespace) -> int:
    client = _make_client(args)
    prompt = _read_prompt(args.prompt)
    attachments = [Path(p) for p in (args.attach or [])]
    if not prompt.strip() and not attachments:
        raise ValueError("A prompt or --attach file is required.")
    tools = _load_tools_arg(args.tools)
    tool_choice = {"toolName": args.tool_name} if args.tool_name else None
    res = await client.get_model_response(
        prompt,
        model=args.model,
        system_prompt=args.system,
        thinking_level=args.thinking_level,
        attachments=attachments,
        tools=tools,
        tool_choice=tool_choice,
        timeout=args.timeout,
    )
    if args.json:
        print(json.dumps(res, indent=2, ensure_ascii=False))
    elif res.get("response"):
        print(str(res["response"]))
    elif res.get("toolCalls"):
        print(json.dumps(res["toolCalls"], indent=2, ensure_ascii=False))
    else:
        print()
    return 0


def _add_stream_flags(p: argparse.ArgumentParser) -> None:
    p.add_argument(
        "--timeout",
        type=float,
        default=None,
        help="Max seconds to wait for completion",
    )
    p.add_argument(
        "--thinking",
        action="store_true",
        help="Stream model thinking deltas to stderr",
    )
    p.add_argument(
        "--no-tools",
        action="store_true",
        help="Suppress tool progress lines on stderr",
    )
    p.add_argument(
        "--cancel-on-interrupt",
        action="store_true",
        help="Cancel the active run if interrupted with Ctrl-C",
    )


def _add_common_flags(p: argparse.ArgumentParser) -> None:
    p.add_argument(
        "--hub-config",
        default=None,
        help="Path to LS hub config lockfile (hub_*.json) or daemon dir",
    )
    p.add_argument("--json", action="store_true", help="Emit JSON / NDJSON output")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agent-ctl",
        description="Manage Antigravity conversations and run stateless model calls.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    # new
    p_new = subparsers.add_parser(
        "new",
        help="Create a new conversation (optionally send a prompt and set title after send)",
    )
    p_new.add_argument(
        "prompt",
        nargs="?",
        default=None,
        help="Optional initial prompt text (or '-' / piped stdin)",
    )
    p_new.add_argument(
        "--workspace",
        default=None,
        help="Workspace directory for the new conversation (defaults to current directory)",
    )
    p_new.add_argument("--model", default=None, help="Model ID, label, or enum")
    p_new.add_argument(
        "--title",
        default=None,
        help="Title to set (applied after send if a prompt is given)",
    )
    p_new.add_argument(
        "--attach",
        action="append",
        default=[],
        help="File path to attach (repeatable)",
    )
    p_new.add_argument(
        "--wait",
        action="store_true",
        help="Wait for completion while streaming incremental output",
    )
    _add_stream_flags(p_new)
    _add_common_flags(p_new)
    p_new.set_defaults(handler=_cmd_new)

    # send
    p_send = subparsers.add_parser(
        "send",
        help="Send a prompt to an existing or new conversation",
    )
    p_send.add_argument(
        "prompt",
        nargs="?",
        default=None,
        help="Prompt text (or '-' / piped stdin)",
    )
    p_send.add_argument(
        "--conversation",
        default=None,
        help="Existing conversation ID to target (starts a new one if omitted)",
    )
    p_send.add_argument(
        "--workspace",
        default=None,
        help="Workspace directory when starting a new conversation",
    )
    p_send.add_argument("--model", default=None, help="Model ID, label, or enum")
    p_send.add_argument(
        "--attach",
        action="append",
        default=[],
        help="File path to attach (repeatable)",
    )
    p_send.add_argument(
        "--system",
        action="store_true",
        help="Send as a native system/agent message via SendAgentMessage instead of a user turn",
    )
    p_send.add_argument(
        "--sender",
        default="agent-ctl",
        help="Sender ID when using --system (default: agent-ctl)",
    )
    p_send.add_argument(
        "--title",
        default=None,
        help="Display title when using --system",
    )
    p_send.add_argument(
        "--wait",
        action="store_true",
        help="Wait for completion while streaming incremental output",
    )
    _add_stream_flags(p_send)
    _add_common_flags(p_send)
    p_send.set_defaults(handler=_cmd_send)

    # watch
    p_watch = subparsers.add_parser(
        "watch",
        help="Attach to a conversation and stream until its active run finishes",
    )
    p_watch.add_argument("conversation_id", help="Conversation ID to watch")
    _add_stream_flags(p_watch)
    _add_common_flags(p_watch)
    p_watch.set_defaults(handler=_cmd_watch)

    # list
    p_list = subparsers.add_parser(
        "list", help="List conversations from the Language Server"
    )
    p_list.add_argument(
        "--workspace",
        default=None,
        help="Filter by workspace path",
    )
    p_list.add_argument(
        "--all",
        action="store_true",
        help="Show conversations across all workspaces including archived",
    )
    p_list.add_argument(
        "--include-archived",
        action="store_true",
        help="Include archived conversations",
    )
    p_list.add_argument(
        "--archived",
        action="store_true",
        help="Show only archived conversations",
    )
    p_list.add_argument(
        "--running",
        action="store_true",
        help="Show only conversations with an active run",
    )
    p_list.add_argument(
        "--limit",
        type=int,
        default=30,
        help="Max conversations to display (0 for all, default: 30)",
    )
    _add_common_flags(p_list)
    p_list.set_defaults(handler=_cmd_list)

    # rename
    p_rename = subparsers.add_parser("rename", help="Set a conversation title")
    p_rename.add_argument("conversation_id", help="Conversation ID to rename")
    p_rename.add_argument("title", help="New title")
    _add_common_flags(p_rename)
    p_rename.set_defaults(handler=_cmd_rename)

    # archive
    p_archive = subparsers.add_parser("archive", help="Archive a conversation")
    p_archive.add_argument("conversation_id", help="Conversation ID to archive")
    _add_common_flags(p_archive)
    p_archive.set_defaults(handler=_cmd_archive)

    # unarchive
    p_unarchive = subparsers.add_parser("unarchive", help="Unarchive a conversation")
    p_unarchive.add_argument("conversation_id", help="Conversation ID to unarchive")
    _add_common_flags(p_unarchive)
    p_unarchive.set_defaults(handler=_cmd_unarchive)

    # call (stateless GetModelResponse)
    p_call = subparsers.add_parser(
        "call",
        help="Stateless one-shot model call without a conversation (GetModelResponse)",
    )
    p_call.add_argument(
        "prompt",
        nargs="?",
        default=None,
        help="Prompt text (or '-' / piped stdin)",
    )
    p_call.add_argument("--model", default=None, help="Model ID, label, or enum")
    p_call.add_argument("--system", default=None, help="Optional system prompt")
    p_call.add_argument(
        "--attach",
        action="append",
        default=[],
        help="File path to attach as inline media (repeatable)",
    )
    p_call.add_argument(
        "--tools",
        default=None,
        help="JSON array of tool definitions, or @path/to/tools.json",
    )
    p_call.add_argument(
        "--tool-name",
        default=None,
        help="Force a specific tool call by name",
    )
    p_call.add_argument(
        "--thinking-level",
        default=None,
        choices=("MINIMAL", "LOW", "MEDIUM", "HIGH", "XHIGH"),
        help="Optional thinking level",
    )
    p_call.add_argument(
        "--timeout",
        type=float,
        default=60.0,
        help="Request timeout in seconds (default: 60)",
    )
    _add_common_flags(p_call)
    p_call.set_defaults(handler=_cmd_call)

    # models
    p_models = subparsers.add_parser("models", help="List available models")
    _add_common_flags(p_models)
    p_models.set_defaults(handler=_cmd_models)

    # cancel
    p_cancel = subparsers.add_parser(
        "cancel", help="Cancel a conversation's active run"
    )
    p_cancel.add_argument("conversation_id", help="Conversation ID to cancel")
    _add_common_flags(p_cancel)
    p_cancel.set_defaults(handler=_cmd_cancel)

    return parser


def main(argv: list[str] | None = None) -> int:
    raw_args = list(sys.argv[1:] if argv is None else argv)
    parser = build_parser()
    args = parser.parse_args(raw_args)
    handler = getattr(args, "handler", None)
    if handler is None:
        parser.print_help()
        return 1

    try:
        return asyncio.run(handler(args))
    except (RuntimeError, ValueError, FileNotFoundError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
