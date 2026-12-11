"""Core bounded non-blocking stdout/stderr multiplexer with ANSI stripping and drop markers."""
import codecs
import re
import time
from collections import deque
from dataclasses import dataclass
from enum import Enum
from typing import Any, Deque, Dict, List, Optional


class StreamChannel(str, Enum):
    STDOUT = "stdout"
    STDERR = "stderr"
    SYSTEM = "system"


class DropPolicy(str, Enum):
    HEAD_DROP = "head_drop"
    TAIL_DROP = "tail_drop"


class StreamError(ValueError):
    """Raised on invalid ring streamer configuration or stream operation."""


# Matches CSI (\x1b[...), OSC (\x1b]...\x07 or \x1b]...\x1b\\), and 2-byte ESC sequences
_ANSI_RE = re.compile(
    r"\x1b\[[0-9;?]*[ -/]*[@-~]"
    r"|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)"
    r"|\x1b[@-Z\\-_]"
)


def strip_ansi_and_cr(line: str) -> str:
    """Strip ANSI CSI/OSC escape codes and resolve carriage-return spinner overwrites."""
    cleaned = _ANSI_RE.sub("", line)
    if "\r" in cleaned:
        segments = cleaned.split("\r")
        # Keep the final non-empty overwrite segment, or empty if ends cleanly
        resolved = ""
        for seg in segments:
            if seg != "":
                resolved = seg
        cleaned = resolved
    return cleaned


@dataclass
class StreamFrame:
    seq: int
    channel: StreamChannel
    text: str
    timestamp_ms: int
    raw_bytes: int
    truncated_line: bool = False
    is_drop_marker: bool = False

    @property
    def byte_size(self) -> int:
        return len(self.text.encode("utf-8"))

    def to_dict(self) -> Dict[str, Any]:
        return {
            "seq": self.seq,
            "channel": self.channel.value,
            "text": self.text,
            "timestamp_ms": self.timestamp_ms,
            "raw_bytes": self.raw_bytes,
            "truncated_line": self.truncated_line,
            "is_drop_marker": self.is_drop_marker,
        }


@dataclass
class StreamStats:
    buffered_frames: int
    buffered_bytes: int
    total_frames_in: int
    total_bytes_in: int
    dropped_frames: int
    dropped_bytes: int

    def to_dict(self) -> Dict[str, Any]:
        return {
            "buffered_frames": self.buffered_frames,
            "buffered_bytes": self.buffered_bytes,
            "total_frames_in": self.total_frames_in,
            "total_bytes_in": self.total_bytes_in,
            "dropped_frames": self.dropped_frames,
            "dropped_bytes": self.dropped_bytes,
        }


class StdoutRingStreamer:
    """Bounded non-blocking stdout/stderr chunk multiplexer with ANSI stripping and drop markers."""

    def __init__(
        self,
        max_bytes: int = 65536,
        max_lines: int = 500,
        max_line_chars: int = 2048,
        drop_policy: DropPolicy = DropPolicy.HEAD_DROP,
        strip_ansi: bool = True,
    ) -> None:
        if max_bytes <= 0 or max_lines <= 0 or max_line_chars <= 0:
            raise StreamError("max_bytes, max_lines, and max_line_chars must be positive")
        self.max_bytes = max_bytes
        self.max_lines = max_lines
        self.max_line_chars = max_line_chars
        self.drop_policy = drop_policy
        self.strip_ansi = strip_ansi

        self._ring: Deque[StreamFrame] = deque()
        self._buffered_bytes = 0
        self._seq = 0
        self._total_frames_in = 0
        self._total_bytes_in = 0
        self._dropped_frames = 0
        self._dropped_bytes = 0
        self._tail_drop_active = False
        self._tail_drop_frames = 0
        self._tail_drop_bytes = 0
        self._head_drop_frames = 0
        self._head_drop_bytes = 0

        self._decoders = {
            StreamChannel.STDOUT: codecs.getincrementaldecoder("utf-8")(errors="replace"),
            StreamChannel.STDERR: codecs.getincrementaldecoder("utf-8")(errors="replace"),
            StreamChannel.SYSTEM: codecs.getincrementaldecoder("utf-8")(errors="replace"),
        }
        self._partial_lines: Dict[StreamChannel, str] = {
            StreamChannel.STDOUT: "",
            StreamChannel.STDERR: "",
            StreamChannel.SYSTEM: "",
        }

    def feed_bytes(self, channel: StreamChannel, data: bytes, timestamp_ms: Optional[int] = None) -> List[StreamFrame]:
        """Feed raw bytes incrementally (handles split multi-byte UTF-8 and partial lines)."""
        if not data:
            return []
        self._total_bytes_in += len(data)
        text = self._decoders[channel].decode(data, final=False)
        return self._ingest_text(channel, text, raw_bytes_total=len(data), timestamp_ms=timestamp_ms)

    def feed_text(self, channel: StreamChannel, text: str, timestamp_ms: Optional[int] = None) -> List[StreamFrame]:
        """Feed decoded text chunks into the incremental line framer."""
        if not text:
            return []
        self._total_bytes_in += len(text.encode("utf-8"))
        return self._ingest_text(channel, text, raw_bytes_total=len(text.encode("utf-8")), timestamp_ms=timestamp_ms)

    def _sanitize_line(self, raw_line: str) -> Tuple[str, bool]:
        text = strip_ansi_and_cr(raw_line) if self.strip_ansi else raw_line
        truncated = False
        if len(text) > self.max_line_chars:
            text = text[: self.max_line_chars - 3] + "..."
            truncated = True
        return text, truncated

    def _ingest_text(
        self,
        channel: StreamChannel,
        text: str,
        raw_bytes_total: int,
        timestamp_ms: Optional[int],
    ) -> List[StreamFrame]:
        ts = int(time.time() * 1000) if timestamp_ms is None else int(timestamp_ms)
        combined = self._partial_lines[channel] + text
        parts = combined.split("\n")
        self._partial_lines[channel] = parts[-1]
        completed = parts[:-1]

        emitted: List[StreamFrame] = []
        per_line_raw = max(1, raw_bytes_total // max(1, len(completed))) if completed else 0
        for raw_line in completed:
            frame = self._push_line(channel, raw_line, per_line_raw, ts)
            if frame is not None:
                emitted.append(frame)
        return emitted

    def _push_line(self, channel: StreamChannel, raw_line: str, raw_bytes: int, ts: int) -> Optional[StreamFrame]:
        self._total_frames_in += 1
        clean_text, trunc = self._sanitize_line(raw_line)
        line_bytes = len(clean_text.encode("utf-8"))

        if self.drop_policy == DropPolicy.TAIL_DROP:
            would_exceed = (
                self._tail_drop_active
                or len(self._ring) >= self.max_lines
                or (self._buffered_bytes + line_bytes > self.max_bytes and len(self._ring) > 0)
            )
            if would_exceed:
                self._tail_drop_active = True
                self._dropped_frames += 1
                self._dropped_bytes += max(1, line_bytes)
                self._tail_drop_frames += 1
                self._tail_drop_bytes += max(1, line_bytes)
                self._upsert_tail_drop_marker(ts)
                return None

            if line_bytes > self.max_bytes and len(self._ring) == 0:
                # Single line exceeds entire max_bytes: clip to fit
                clean_text = clean_text.encode("utf-8")[: max(1, self.max_bytes - 3)].decode("utf-8", errors="ignore") + "..."
                line_bytes = len(clean_text.encode("utf-8"))
                trunc = True

            self._seq += 1
            frame = StreamFrame(self._seq, channel, clean_text, ts, raw_bytes, truncated_line=trunc)
            self._ring.append(frame)
            self._buffered_bytes += line_bytes
            return frame

        # HEAD_DROP policy: evict oldest frames until budget fits
        if line_bytes > self.max_bytes:
            clean_text = clean_text.encode("utf-8")[: max(1, self.max_bytes - 3)].decode("utf-8", errors="ignore") + "..."
            line_bytes = len(clean_text.encode("utf-8"))
            trunc = True

        while self._ring and (len(self._ring) >= self.max_lines or self._buffered_bytes + line_bytes > self.max_bytes):
            evicted = self._ring.popleft()
            eb = evicted.byte_size
            self._buffered_bytes -= eb
            if not evicted.is_drop_marker:
                self._dropped_frames += 1
                self._dropped_bytes += eb
                self._head_drop_frames += 1
                self._head_drop_bytes += eb

        self._seq += 1
        frame = StreamFrame(self._seq, channel, clean_text, ts, raw_bytes, truncated_line=trunc)
        self._ring.append(frame)
        self._buffered_bytes += line_bytes
        return frame

    def _upsert_tail_drop_marker(self, ts: int) -> None:
        marker_text = (
            f"[... backpressure tail-drop: {self._tail_drop_frames} lines / "
            f"{self._tail_drop_bytes} bytes dropped ...]"
        )
        if self._ring and self._ring[-1].is_drop_marker:
            old = self._ring[-1]
            self._buffered_bytes -= old.byte_size
            old.text = marker_text
            old.timestamp_ms = ts
            self._buffered_bytes += old.byte_size
        else:
            self._seq += 1
            marker = StreamFrame(
                seq=self._seq,
                channel=StreamChannel.SYSTEM,
                text=marker_text,
                timestamp_ms=ts,
                raw_bytes=0,
                is_drop_marker=True,
            )
            self._ring.append(marker)
            self._buffered_bytes += marker.byte_size

    def flush(self, timestamp_ms: Optional[int] = None) -> List[StreamFrame]:
        """Flush any buffered partial UTF-8 bytes or incomplete trailing lines."""
        ts = int(time.time() * 1000) if timestamp_ms is None else int(timestamp_ms)
        emitted: List[StreamFrame] = []
        for ch in (StreamChannel.STDOUT, StreamChannel.STDERR, StreamChannel.SYSTEM):
            rem = self._decoders[ch].decode(b"", final=True)
            if rem:
                self._partial_lines[ch] += rem
            partial = self._partial_lines[ch]
            if partial:
                self._partial_lines[ch] = ""
                frame = self._push_line(ch, partial, len(partial.encode("utf-8")), ts)
                if frame is not None:
                    emitted.append(frame)
        return emitted

    def snapshot(self) -> List[StreamFrame]:
        """Return buffered frames including synthetic head-drop marker if any head eviction occurred."""
        frames = list(self._ring)
        if self.drop_policy == DropPolicy.HEAD_DROP and self._head_drop_frames > 0:
            marker = StreamFrame(
                seq=0,
                channel=StreamChannel.SYSTEM,
                text=(
                    f"[... ring head-drop: {self._head_drop_frames} lines / "
                    f"{self._head_drop_bytes} bytes evicted ...]"
                ),
                timestamp_ms=frames[0].timestamp_ms if frames else 0,
                raw_bytes=0,
                is_drop_marker=True,
            )
            return [marker] + frames
        return frames

    def drain(self) -> List[StreamFrame]:
        """Atomically return all buffered frames and reset ring buffer capacity."""
        frames = self.snapshot()
        self._ring.clear()
        self._buffered_bytes = 0
        self._tail_drop_active = False
        self._tail_drop_frames = 0
        self._tail_drop_bytes = 0
        self._head_drop_frames = 0
        self._head_drop_bytes = 0
        return frames

    def stats(self) -> StreamStats:
        return StreamStats(
            buffered_frames=len(self._ring),
            buffered_bytes=self._buffered_bytes,
            total_frames_in=self._total_frames_in,
            total_bytes_in=self._total_bytes_in,
            dropped_frames=self._dropped_frames,
            dropped_bytes=self._dropped_bytes,
        )

    def render_transcript(self, include_channel_prefix: bool = True) -> str:
        lines: List[str] = []
        for f in self.snapshot():
            if include_channel_prefix:
                lines.append(f"[{f.channel.value}] {f.text}")
            else:
                lines.append(f.text)
        return "\n".join(lines)
