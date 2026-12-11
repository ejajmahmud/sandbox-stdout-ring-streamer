"""Sandbox Stdout Ring Streamer: bounded ANSI-stripped stdout/stderr multiplexer."""
from .core import (
    DropPolicy,
    StdoutRingStreamer,
    StreamChannel,
    StreamError,
    StreamFrame,
    StreamStats,
    strip_ansi_and_cr,
)

__version__ = "0.1.0"
__all__ = [
    "DropPolicy",
    "StdoutRingStreamer",
    "StreamChannel",
    "StreamError",
    "StreamFrame",
    "StreamStats",
    "strip_ansi_and_cr",
]
