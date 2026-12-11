"""CLI for Sandbox Stdout Ring Streamer."""
import argparse
import json
from typing import List, Optional
from .core import DropPolicy, StdoutRingStreamer, StreamChannel


def _demo_stream(streamer: StdoutRingStreamer) -> None:
    streamer.feed_bytes(StreamChannel.STDOUT, b"\x1b[36m[build]\x1b[0m compiling crate...\n")
    streamer.feed_bytes(StreamChannel.STDOUT, b"progress 20%\rprogress 100%\n")
    streamer.feed_bytes(StreamChannel.STDERR, b"\x1b[33mwarning:\x1b[0m unused variable `tmp`\n")
    for i in range(6):
        streamer.feed_text(StreamChannel.STDOUT, f"test_case_{i} ... ok\n")
    streamer.flush()


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Bounded stdout/stderr multiplexer with ANSI stripping and drop markers")
    parser.add_argument("--input-file", help="Path to text file to stream through ring buffer")
    parser.add_argument("--channel", choices=["stdout", "stderr"], default="stdout", help="Channel for --input-file")
    parser.add_argument("--max-bytes", type=int, default=4096, help="Maximum ring buffer bytes")
    parser.add_argument("--max-lines", type=int, default=6, help="Maximum ring buffer lines")
    parser.add_argument("--policy", choices=["head_drop", "tail_drop"], default="tail_drop", help="Backpressure drop policy")
    args = parser.parse_args(argv)

    streamer = StdoutRingStreamer(
        max_bytes=args.max_bytes,
        max_lines=args.max_lines,
        drop_policy=DropPolicy(args.policy),
    )
    if args.input_file:
        with open(args.input_file, "rb") as fh:
            data = fh.read()
        streamer.feed_bytes(StreamChannel(args.channel), data)
        streamer.flush()
    else:
        _demo_stream(streamer)

    frames = [f.to_dict() for f in streamer.snapshot()]
    out = {
        "stats": streamer.stats().to_dict(),
        "frames": frames,
        "transcript": streamer.render_transcript(),
    }
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
