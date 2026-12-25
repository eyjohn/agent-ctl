"""Unit tests for the standalone agent-ctl CLI and Connect-RPC client."""

from __future__ import annotations

import gzip
import json
import os
import struct
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from agent_ctl.cli import main as cli_main
from agent_ctl.client import (
    CascadeDispatchClient,
    discover_ls_hub,
    parse_connect_frames,
)


def _encode_frame(payload: dict[str, Any], *, flags: int = 0) -> bytes:
    raw = json.dumps(payload).encode("utf-8")
    if flags & 0x01:
        raw = gzip.compress(raw)
    return struct.pack(">BI", flags, len(raw)) + raw


def test_discover_ls_hub_picks_newest_live_pid(tmp_path: Path) -> None:
    dead = tmp_path / "hub_dead.json"
    dead.write_text(
        json.dumps({"pid": 99999999, "httpPort": 1111, "csrfToken": "dead"}),
        encoding="utf-8",
    )
    live = tmp_path / "hub_live.json"
    live.write_text(
        json.dumps({"pid": os.getpid(), "httpPort": 4321, "csrfToken": "tok-123"}),
        encoding="utf-8",
    )
    port, csrf = discover_ls_hub(tmp_path)
    assert port == "4321"
    assert csrf == "tok-123"
    assert discover_ls_hub(live) == ("4321", "tok-123")


def test_discover_ls_hub_fails_fast_when_missing(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="not running"):
        discover_ls_hub(tmp_path)


def test_discover_ls_hub_scans_all_gemini_dirs_by_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import agent_ls.client as ls_client

    old_dir = tmp_path / "antigravity" / "daemon"
    new_dir = tmp_path / "antigravity-alt" / "daemon"
    old_dir.mkdir(parents=True)
    new_dir.mkdir(parents=True)

    old_file = old_dir / "hub_4401.json"
    old_file.write_text(
        json.dumps({"pid": os.getpid(), "httpPort": 4401, "csrfToken": "old"}),
        encoding="utf-8",
    )
    os.utime(old_file, (1000, 1000))

    new_file = new_dir / "hub_4402.json"
    new_file.write_text(
        json.dumps({"pid": os.getpid(), "httpPort": 4402, "csrfToken": "new"}),
        encoding="utf-8",
    )
    os.utime(new_file, (2000, 2000))

    monkeypatch.setattr(ls_client, "GEMINI_ROOT_DIR", tmp_path)
    assert discover_ls_hub() == ("4402", "new")


def test_parse_connect_frames_handles_partial_and_gzip() -> None:
    f1 = _encode_frame({"hello": "world"})
    f2 = _encode_frame({"compressed": True}, flags=0x01)
    buf = bytearray(f1 + f2[:6])
    first = parse_connect_frames(buf)
    assert first == [(0, {"hello": "world"})]
    assert len(buf) == 6
    buf.extend(f2[6:])
    second = parse_connect_frames(buf)
    assert second == [(1, {"compressed": True})]
    assert len(buf) == 0


@pytest.mark.asyncio
async def test_stream_cascade_incremental_deltas_and_completion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = CascadeDispatchClient()
    frames: list[dict[str, Any]] = [
        # Initial snapshot (seeded, should not be emitted when seed_initial=True)
        {
            "status": "CASCADE_RUN_STATUS_IDLE",
            "mainTrajectoryUpdate": {
                "stepsUpdate": {
                    "indices": [0],
                    "steps": [
                        {
                            "type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                            "status": "CORTEX_STEP_STATUS_DONE",
                            "plannerResponse": {"response": "Old answer"},
                        }
                    ],
                }
            },
        },
        # New turn starts: thinking + partial message
        {
            "status": "CASCADE_RUN_STATUS_RUNNING",
            "mainTrajectoryUpdate": {
                "stepsUpdate": {
                    "indices": [1, 2],
                    "steps": [
                        {
                            "type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                            "status": "CORTEX_STEP_STATUS_GENERATING",
                            "plannerResponse": {
                                "thinking": "Plan: ",
                                "response": "Hello",
                            },
                        },
                        {
                            "type": "CORTEX_STEP_TYPE_RUN_COMMAND",
                            "status": "CORTEX_STEP_STATUS_RUNNING",
                            "runCommand": {"commandLine": "pytest"},
                        },
                    ],
                }
            },
        },
        # Incremental growth + tool completion
        {
            "status": "CASCADE_RUN_STATUS_RUNNING",
            "mainTrajectoryUpdate": {
                "stepsUpdate": {
                    "indices": [1, 2],
                    "steps": [
                        {
                            "type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                            "status": "CORTEX_STEP_STATUS_DONE",
                            "plannerResponse": {
                                "thinking": "Plan: check",
                                "response": "Hello world!",
                            },
                        },
                        {
                            "type": "CORTEX_STEP_TYPE_RUN_COMMAND",
                            "status": "CORTEX_STEP_STATUS_DONE",
                            "runCommand": {"commandLine": "pytest"},
                        },
                    ],
                }
            },
        },
        # Cascade goes idle
        {
            "status": "CASCADE_RUN_STATUS_IDLE",
            "fullyIdle": True,
        },
    ]

    async def fake_stream(
        _method: str, _payload: dict[str, Any]
    ) -> AsyncIterator[dict[str, Any]]:
        for frame in frames:
            yield frame

    ready_called = False

    def on_ready() -> None:
        nonlocal ready_called
        ready_called = True

    monkeypatch.setattr(client, "stream_connect", fake_stream)
    chunks = [
        c
        async for c in client.stream_cascade(
            "cid-1", on_ready=on_ready, seed_initial=True, expect_run=True
        )
    ]

    assert ready_called is True
    assert [(c.kind, c.delta) for c in chunks] == [
        ("thought", "Plan: "),
        ("message", "Hello"),
        ("tool", "pytest"),
        ("thought", "check"),
        ("message", " world!"),
        ("tool", "pytest"),
        ("status", ""),
    ]


def test_cli_dispatch_without_wait(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    async def fake_start(
        _self: CascadeDispatchClient, _cwd: Any, model: str | None = None
    ) -> tuple[str, str]:
        assert model == "flash"
        return "cascade-xyz", "MODEL_FLASH"

    sent: list[tuple[str, str, str | None]] = []

    async def fake_send(
        _self: CascadeDispatchClient,
        cascade_id: str,
        prompt: str,
        *,
        attachments: list[Path] | None = None,
        model_enum: str | None = None,
    ) -> None:
        sent.append((cascade_id, prompt, model_enum))

    monkeypatch.setattr(CascadeDispatchClient, "start_cascade", fake_start)
    monkeypatch.setattr(CascadeDispatchClient, "send_message", fake_send)

    rc = cli_main(["send", "--workspace", "/tmp", "--model", "flash", "Do the thing"])
    assert rc == 0
    assert sent == [("cascade-xyz", "Do the thing", "MODEL_FLASH")]
    assert capsys.readouterr().out.strip() == "cascade-xyz"


def test_cli_new_with_title_after_send(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    events: list[tuple[str, Any]] = []

    async def fake_start(
        _self: CascadeDispatchClient, _cwd: Any, model: str | None = None
    ) -> tuple[str, str]:
        events.append(("start", model))
        return "conv-new", "MODEL_FLASH"

    async def fake_send(
        _self: CascadeDispatchClient,
        conversation_id: str,
        prompt: str,
        *,
        attachments: list[Path] | None = None,
        model_enum: str | None = None,
    ) -> None:
        events.append(("send", (conversation_id, prompt, model_enum)))

    async def fake_rename(
        _self: CascadeDispatchClient, conversation_id: str, title: str
    ) -> str:
        events.append(("rename", (conversation_id, title)))
        return title.strip()

    monkeypatch.setattr(CascadeDispatchClient, "start_cascade", fake_start)
    monkeypatch.setattr(CascadeDispatchClient, "send_message", fake_send)
    monkeypatch.setattr(CascadeDispatchClient, "rename", fake_rename)

    rc = cli_main(
        ["new", "--workspace", "/tmp", "--model", "flash", "--title", "My Title", "Hi"]
    )
    assert rc == 0
    assert capsys.readouterr().out.strip() == "conv-new"
    assert events == [
        ("start", "flash"),
        ("send", ("conv-new", "Hi", "MODEL_FLASH")),
        ("rename", ("conv-new", "My Title")),
    ]


def test_cli_send_system_agent_message(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    async def fake_call_unary(
        _self: Any,
        method: str,
        payload: dict[str, Any],
        timeout: float = 10.0,
    ) -> dict[str, Any]:
        calls.append((method, payload))
        return {}

    from agent_ls.client import LanguageServerClient

    monkeypatch.setattr(LanguageServerClient, "call_unary", fake_call_unary)

    rc = cli_main(
        [
            "send",
            "--conversation",
            "conv-1",
            "--system",
            "--sender",
            "bot",
            "--title",
            "Note",
            "Background update",
        ]
    )
    assert rc == 0
    assert capsys.readouterr().out.strip() == "conv-1"
    assert calls == [
        (
            "SendAgentMessage",
            {
                "recipient": "conv-1",
                "content": "Background update",
                "senderId": "bot",
                "displayTitle": "Note",
            },
        )
    ]


def test_cli_dispatch_with_wait_streams_stdout(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    async def fake_start(
        _self: CascadeDispatchClient, _cwd: Any, model: str | None = None
    ) -> tuple[str, str]:
        return "cascade-wait", "MODEL_DEFAULT"

    async def fake_send(
        _self: CascadeDispatchClient,
        cascade_id: str,
        prompt: str,
        *,
        attachments: list[Path] | None = None,
        model_enum: str | None = None,
    ) -> None:
        return None

    async def fake_stream(
        _self: CascadeDispatchClient,
        _method: str,
        _payload: dict[str, Any],
    ) -> AsyncIterator[dict[str, Any]]:
        yield {
            "status": "CASCADE_RUN_STATUS_RUNNING",
            "mainTrajectoryUpdate": {
                "stepsUpdate": {
                    "indices": [0],
                    "steps": [
                        {
                            "type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                            "status": "CORTEX_STEP_STATUS_GENERATING",
                            "plannerResponse": {"response": "Part 1 "},
                        }
                    ],
                }
            },
        }
        yield {
            "status": "CASCADE_RUN_STATUS_IDLE",
            "mainTrajectoryUpdate": {
                "stepsUpdate": {
                    "indices": [0],
                    "steps": [
                        {
                            "type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
                            "status": "CORTEX_STEP_STATUS_DONE",
                            "plannerResponse": {"response": "Part 1 Part 2"},
                        }
                    ],
                }
            },
        }

    monkeypatch.setattr(CascadeDispatchClient, "start_cascade", fake_start)
    monkeypatch.setattr(CascadeDispatchClient, "send_message", fake_send)
    monkeypatch.setattr(CascadeDispatchClient, "stream_connect", fake_stream)

    rc = cli_main(["send", "--wait", "Hello"])
    assert rc == 0
    captured = capsys.readouterr()
    assert captured.out == "Part 1 Part 2\n"
    assert "[conversation] cascade-wait" in captured.err


def test_cli_list_filters_updates_and_running(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    async def fake_stream(
        _self: CascadeDispatchClient,
        _method: str,
        _payload: dict[str, Any],
    ) -> AsyncIterator[dict[str, Any]]:
        yield {
            "updates": {
                "c-idle": {
                    "summary": "Idle task",
                    "status": "CASCADE_RUN_STATUS_IDLE",
                    "stepCount": 3,
                    "lastModifiedTime": "2026-12-08T10:00:00Z",
                    "workspaces": [
                        {"workspaceFolderAbsoluteUri": "file:///tmp/repo-a"}
                    ],
                },
                "c-run": {
                    "summary": "Active task",
                    "status": "CASCADE_RUN_STATUS_RUNNING",
                    "stepCount": 7,
                    "lastModifiedTime": "2026-12-08T11:00:00Z",
                    "workspaces": [
                        {"workspaceFolderAbsoluteUri": "file:///tmp/repo-b"}
                    ],
                },
                "c-sub": {
                    "parentCascadeId": "c-run",
                    "summary": "Subagent",
                    "status": "CASCADE_RUN_STATUS_RUNNING",
                },
            }
        }

    monkeypatch.setattr(CascadeDispatchClient, "stream_connect", fake_stream)
    rc = cli_main(["list", "--running"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "c-run" in out
    assert "Active task" in out
    assert "c-idle" not in out
    assert "c-sub" not in out


def test_cli_list_archived_and_ws_filters(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    async def fake_stream(
        _self: CascadeDispatchClient,
        _method: str,
        _payload: dict[str, Any],
    ) -> AsyncIterator[dict[str, Any]]:
        yield {
            "updates": {
                "c-a": {
                    "summary": "Repo A active",
                    "status": "CASCADE_RUN_STATUS_IDLE",
                    "stepCount": 1,
                    "lastModifiedTime": "2026-12-08T10:00:00Z",
                    "workspaces": [
                        {"workspaceFolderAbsoluteUri": "file:///tmp/repo-a"}
                    ],
                },
                "c-b-arch": {
                    "summary": "Repo B archived",
                    "annotations": {"archived": True},
                    "status": "CASCADE_RUN_STATUS_IDLE",
                    "stepCount": 2,
                    "lastModifiedTime": "2026-12-08T11:00:00Z",
                    "workspaces": [
                        {"workspaceFolderAbsoluteUri": "file:///tmp/repo-b"}
                    ],
                },
            }
        }

    monkeypatch.setattr(CascadeDispatchClient, "stream_connect", fake_stream)

    assert cli_main(["list", "--workspace", "/tmp/repo-a"]) == 0
    out = capsys.readouterr().out
    assert "c-a" in out and "c-b-arch" not in out

    assert cli_main(["list"]) == 0
    out = capsys.readouterr().out
    assert "c-a" in out and "c-b-arch" not in out

    assert cli_main(["list", "--archived"]) == 0
    out = capsys.readouterr().out
    assert "c-b-arch" in out and "[idle,archived]" in out and "c-a" not in out

    assert cli_main(["list", "--all"]) == 0
    out = capsys.readouterr().out
    assert "c-a" in out and "c-b-arch" in out


def test_cli_rename_archive_unarchive(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    async def fake_call_unary(
        _self: CascadeDispatchClient,
        method: str,
        payload: dict[str, Any],
        timeout: float = 10.0,
    ) -> dict[str, Any]:
        calls.append((method, payload))
        return {}

    from agent_ls.client import LanguageServerClient

    monkeypatch.setattr(LanguageServerClient, "call_unary", fake_call_unary)

    assert cli_main(["rename", "c-1", "  New Title  "]) == 0
    assert "Renamed c-1 -> New Title" in capsys.readouterr().out

    assert cli_main(["archive", "c-1"]) == 0
    assert "Archived c-1" in capsys.readouterr().out

    assert cli_main(["unarchive", "c-1", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "type": "unarchived",
        "conversation_id": "c-1",
        "archived": False,
    }

    assert calls == [
        (
            "UpdateConversationAnnotations",
            {
                "cascadeId": "c-1",
                "annotations": {"title": "New Title"},
                "mergeAnnotations": True,
            },
        ),
        (
            "UpdateConversationAnnotations",
            {
                "cascadeId": "c-1",
                "annotations": {"archived": True},
                "mergeAnnotations": True,
            },
        ),
        (
            "UpdateConversationAnnotations",
            {
                "cascadeId": "c-1",
                "annotations": {"archived": False},
                "mergeAnnotations": True,
            },
        ),
    ]


def test_cli_gen_stateless_model_response(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    async def fake_call_unary(
        _self: CascadeDispatchClient,
        method: str,
        payload: dict[str, Any],
        timeout: float = 10.0,
    ) -> dict[str, Any]:
        calls.append((method, payload))
        return {
            "response": "pong",
            "servedModel": "gemini-4-helium",
            "usage": {"inputTokens": 3, "outputTokens": 1},
        }

    from agent_ls.client import LanguageServerClient

    monkeypatch.setattr(LanguageServerClient, "call_unary", fake_call_unary)

    assert (
        cli_main(
            [
                "call",
                "--model",
                "MODEL_PLACEHOLDER_M198",
                "--system",
                "Be terse",
                "--thinking-level",
                "LOW",
                "ping",
            ]
        )
        == 0
    )
    assert capsys.readouterr().out.strip() == "pong"

    assert (
        cli_main(["call", "--model", "MODEL_PLACEHOLDER_M198", "--json", "ping"]) == 0
    )
    assert json.loads(capsys.readouterr().out)["response"] == "pong"

    assert calls == [
        (
            "GetModelResponse",
            {
                "prompt": "ping",
                "model": "MODEL_PLACEHOLDER_M198",
                "systemPrompt": "Be terse",
                "thinkingLevel": "LOW",
            },
        ),
        (
            "GetModelResponse",
            {
                "prompt": "ping",
                "model": "MODEL_PLACEHOLDER_M198",
            },
        ),
    ]


def test_cli_requires_subcommand() -> None:
    with pytest.raises(SystemExit) as exc:
        cli_main(["--wait", "Hello"])
    assert exc.value.code == 2


def test_cli_models_includes_quota(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    async def fake_call_unary(
        _self: CascadeDispatchClient,
        method: str,
        payload: dict[str, Any],
        timeout: float = 15.0,
    ) -> dict[str, Any]:
        assert method == "GetUserStatus"
        return {
            "userStatus": {
                "cascadeModelConfigData": {
                    "clientModelConfigs": [
                        {
                            "modelId": "gemini-4-neon-high",
                            "label": "Gemini 4 Neon (High)",
                            "modelOrAlias": {"model": "MODEL_PLACEHOLDER_M1"},
                            "quotaInfo": {
                                "remainingFraction": 0.975,
                                "resetTime": "2026-12-25T18:04:31Z",
                            },
                        },
                        {
                            "modelId": "no-quota-model",
                            "label": "No Quota",
                            "modelOrAlias": {"model": "MODEL_PLACEHOLDER_M2"},
                        },
                    ]
                }
            }
        }

    monkeypatch.setattr(CascadeDispatchClient, "call_unary", fake_call_unary)

    assert cli_main(["models"]) == 0
    out = capsys.readouterr().out
    assert "97.5% (reset 2026-12-25T18:04:31Z)" in out
    assert "no-quota-model\tNo Quota\tMODEL_PLACEHOLDER_M2\t-" in out

    assert cli_main(["models", "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data[0]["quota"] == {
        "remainingFraction": 0.975,
        "resetTime": "2026-12-25T18:04:31Z",
    }
    assert "quota" not in data[1]


def test_cli_call_attachments_and_tools(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    img = tmp_path / "dot.png"
    img.write_bytes(b"\x89PNG\r\n\x1a\n")
    tools_file = tmp_path / "tools.json"
    tools_spec = [
        {
            "name": "get_weather",
            "description": "Get weather",
            "jsonSchemaString": '{"type":"object"}',
        }
    ]
    tools_file.write_text(json.dumps(tools_spec), encoding="utf-8")

    captured: dict[str, Any] = {}

    async def fake_call_unary(
        _self: Any,
        method: str,
        payload: dict[str, Any],
        timeout: float = 10.0,
    ) -> dict[str, Any]:
        assert method == "GetModelResponse"
        captured.update(payload)
        return {
            "toolCalls": [
                {
                    "id": "call_1",
                    "name": "get_weather",
                    "argumentsJson": '{"city":"Tokyo"}',
                }
            ]
        }

    from agent_ls.client import LanguageServerClient

    monkeypatch.setattr(LanguageServerClient, "call_unary", fake_call_unary)

    rc = cli_main(
        [
            "call",
            "--model",
            "MODEL_PLACEHOLDER_M198",
            "--attach",
            str(img),
            "--tools",
            f"@{tools_file}",
            "--tool-name",
            "get_weather",
            "Weather?",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out[0]["name"] == "get_weather"
    assert captured["media"][0]["mimeType"] == "image/png"
    assert captured["tools"] == tools_spec
    assert captured["toolChoice"] == {"toolName": "get_weather"}
