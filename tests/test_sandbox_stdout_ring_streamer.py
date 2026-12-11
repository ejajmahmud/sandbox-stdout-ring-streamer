import contextlib
import io
import json
import os
import tempfile
import unittest
from sandbox_stdout_ring_streamer import (
    DropPolicy,
    StdoutRingStreamer,
    StreamChannel,
    StreamError,
    strip_ansi_and_cr,
)
from sandbox_stdout_ring_streamer.cli import main


class TestSandboxStdoutRingStreamer(unittest.TestCase):
    def test_strips_ansi_csi_osc_and_resolves_carriage_return(self):
        raw = "\x1b[31mERROR\x1b[0m \x1b]0;title\x07step 1\rstep 2 done"
        self.assertEqual(strip_ansi_and_cr(raw), "step 2 done")

    def test_incremental_split_utf8_and_partial_lines(self):
        streamer = StdoutRingStreamer(max_bytes=4096, max_lines=10)
        # Split a multi-byte UTF-8 checkmark (\xe2\x9c\x93) across two chunks
        chunk1 = b"check \xe2\x9c"
        chunk2 = b"\x93 passed\npartial"
        self.assertEqual(streamer.feed_bytes(StreamChannel.STDOUT, chunk1), [])
        frames = streamer.feed_bytes(StreamChannel.STDOUT, chunk2)
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].text, "check \u2713 passed")
        flushed = streamer.flush()
        self.assertEqual(len(flushed), 1)
        self.assertEqual(flushed[0].text, "partial")

    def test_tail_drop_policy_emits_backpressure_marker_and_caps_lines(self):
        streamer = StdoutRingStreamer(max_bytes=4096, max_lines=3, drop_policy=DropPolicy.TAIL_DROP)
        for i in range(6):
            streamer.feed_text(StreamChannel.STDOUT, f"line-{i}\n")
        snap = streamer.snapshot()
        self.assertTrue(snap[-1].is_drop_marker)
        self.assertIn("3 lines", snap[-1].text)
        self.assertEqual(streamer.stats().dropped_frames, 3)

    def test_head_drop_policy_evicts_oldest_and_prepends_marker(self):
        streamer = StdoutRingStreamer(max_bytes=4096, max_lines=2, drop_policy=DropPolicy.HEAD_DROP)
        for i in range(4):
            streamer.feed_text(StreamChannel.STDOUT, f"msg-{i}\n")
        snap = streamer.snapshot()
        self.assertTrue(snap[0].is_drop_marker)
        self.assertEqual([f.text for f in snap[1:]], ["msg-2", "msg-3"])

    def test_drain_resets_buffer_and_multiplexes_stderr(self):
        streamer = StdoutRingStreamer()
        streamer.feed_text(StreamChannel.STDOUT, "out\n")
        streamer.feed_text(StreamChannel.STDERR, "err\n")
        drained = streamer.drain()
        self.assertEqual([(f.channel, f.text) for f in drained], [(StreamChannel.STDOUT, "out"), (StreamChannel.STDERR, "err")])
        self.assertEqual(streamer.stats().buffered_frames, 0)

    def test_invalid_config_raises_stream_error(self):
        with self.assertRaises(StreamError):
            StdoutRingStreamer(max_bytes=0)

    def test_cli_demo_and_input_file_mode(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = main([])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertGreater(data["stats"]["dropped_frames"], 0)

        with tempfile.TemporaryDirectory() as tmp:
            p = os.path.join(tmp, "out.log")
            with open(p, "wb") as fh:
                fh.write(b"\x1b[32mok\x1b[0m\n")
            buf2 = io.StringIO()
            with contextlib.redirect_stdout(buf2):
                rc2 = main(["--input-file", p, "--channel", "stderr"])
            self.assertEqual(rc2, 0)
            res = json.loads(buf2.getvalue())
            self.assertEqual(res["frames"][0]["text"], "ok")
            self.assertEqual(res["frames"][0]["channel"], "stderr")
