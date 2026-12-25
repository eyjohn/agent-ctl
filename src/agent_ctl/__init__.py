"""Standalone CLI utility for dispatching prompts to Antigravity agent cascades."""

from .client import (
    CascadeDispatchClient,
    StreamChunk,
    discover_ls_hub,
    parse_connect_frames,
)

__all__ = [
    "CascadeDispatchClient",
    "StreamChunk",
    "discover_ls_hub",
    "parse_connect_frames",
]
