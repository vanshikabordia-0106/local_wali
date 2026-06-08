#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
video_trim_server.py
════════════════════
Socket server that receives signals from video_client_multi.py and trims
NTP-synchronised clips from all RTSP streams hosted by multi_stream_ntp.py.

Designed for: PRE_TRIGGER = 5s, POST_TRIGGER = 900s (15 minutes), 2 streams.

HOW CLIPPING WORKS (read this before changing anything)
────────────────────────────────────────────────────────

A live RTSP stream cannot be rewound.  The clip is assembled from two parts:

  Part A – Pre-roll  [T-5s .. T]
  ───────────────────────────────
  PrerollRecorder runs a persistent ffmpeg process in segment mode.
  It writes short compressed .mp4 segments (SEGMENT_SECS each) in a ring.
  On a LIDAR trigger we take the last N segments that together cover at least
  PRE_TRIGGER_SECS, then trim them precisely to [T-PRE, T] using:

      ffmpeg -i concat_of_segments -sseof -<PRE> -t <PRE> -c copy pre.mp4

  -sseof seeks from the END of the concatenated input, so we always get
  exactly PRE_TRIGGER_SECS regardless of where the segment boundary fell.
  No frames are decoded.

  Part B – Post-roll  [T .. T+900s]
  ───────────────────────────────────
  ffmpeg connects to the live RTSP URL and records for POST_TRIGGER_SECS:

      ffmpeg -rtsp_transport tcp -i <url> -t 900 -c copy post.mp4

  This runs for exactly 15 minutes.  Because we control the RTSP server
  (multi_stream_ntp.py on the same host) the stream is stable.  Network
  reconnection flags are set as insurance.

  Part C – Concat
  ───────────────
  ffmpeg -f concat -c copy pre.mp4 post.mp4 → <NTP_TIMESTAMP>.mp4

  The final file is complete and seekable at T+900+concat_overhead.
  It cannot be opened mid-record.  If you need live access while recording
  see the HLS_MODE note below.

NTP SYNCHRONISATION ACROSS STREAMS
────────────────────────────────────
  Both streams are hosted by the same multi_stream_ntp.py process on the
  same machine, sharing the same system clock.  Their NTP timestamps are
  therefore already identical within microseconds.

  The TrimCoordinator captures consumer.timestamp from BOTH streams at the
  same instant (before spawning any threads) and uses that as the shared
  NTP anchor.  All ffmpeg jobs start simultaneously in parallel threads.

  For real IP cameras on a network: all cameras must sync to the same NTP
  server (e.g. same GPS-disciplined server) or the timestamps will diverge.

DEBOUNCE NOTE
─────────────
  LIDAR_DEBOUNCE_SECS = PRE + POST + 5 = 910s by default.
  A second LIDAR trigger within 910s of the first is rejected.
  Change ALLOW_CONCURRENT_CLIPS = True to allow overlapping clips
  (each gets its own output file; disk space doubles).

HLS_MODE (optional, for watching the clip while it records)
────────────────────────────────────────────────────────────
  Set HLS_MODE = True to write the post-roll as a growing HLS playlist
  instead of a single MP4.  The playlist is playable in VLC immediately:

      vlc ./clips/cam0/<timestamp>/index.m3u8

  The final MP4 is assembled from HLS segments after recording finishes.

SIGNAL BEHAVIOUR
────────────────
  LIDAR  →  trim [T-PRE .. T+POST] from ALL streams simultaneously
  RADAR  →  text overlay on annotated RTSP stream, expires after OVERLAY_TTL_SECS
  RFID   →  same as RADAR

FILE LAYOUT
────────────
  ./clips/
    cam0/
      _segments/          ← pre-roll ring (auto-pruned)
        seg_00001.mp4
        seg_00002.mp4
        …
      2024-01-15T14-23-01.123456/
        pre.mp4            ← pre-roll (5s)
        post.mp4           ← post-roll (900s, deleted after concat)
        clip.mp4           ← final concat (905s total)
    cam1/
      …  (same structure)

USAGE
─────
  # Run streams + trim server together:
  python video_trim_server.py --launch-streams

  # Or separately:
  python multi_stream_ntp.py &
  python video_trim_server.py

  # Client (any terminal / machine):
  python video_client_multi.py --cameras cam0 cam1
  # Press L to trigger simultaneous clip on both streams
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import threading
import time
import datetime
import argparse
import sys
import types
from collections import deque
from pathlib import Path
from typing import Dict, List, Optional, Tuple

# ─── tuneable constants ────────────────────────────────────────────────────────

TCP_HOST              = "0.0.0.0"
TCP_PORT              = 65432

PRE_TRIGGER_SECS      = 5.0     # seconds of footage kept BEFORE the LIDAR trigger
POST_TRIGGER_SECS     = 900.0   # seconds of footage kept AFTER  the LIDAR trigger

# Each pre-roll ring segment duration.  Shorter = finer granularity but more
# file-open overhead.  2s is a good balance for a 5s pre-roll window.
SEGMENT_SECS          = 2.0

# Keep enough segments to always cover PRE_TRIGGER_SECS + one full segment
# (the in-progress one is not yet flushed at trigger time).
RING_SIZE             = int(PRE_TRIGGER_SECS / SEGMENT_SECS) + 3

# Minimum gap between two accepted LIDAR triggers on the SAME stream.
# Set ALLOW_CONCURRENT_CLIPS = True to let clips overlap (uses more disk).
ALLOW_CONCURRENT_CLIPS = False
LIDAR_DEBOUNCE_SECS   = PRE_TRIGGER_SECS + POST_TRIGGER_SECS + 5.0

OVERLAY_TTL_SECS      = 10.0   # how long RADAR/RFID text stays on screen
OUTPUT_DIR            = "./clips"
FFMPEG_BIN            = "ffmpeg"

# Set True to write post-roll as HLS (watchable in VLC while recording).
# The final MP4 is still assembled after recording completes.
HLS_MODE              = False
HLS_SEGMENT_SECS      = 4

# ──────────────────────────────────────────────────────────────────────────────
# Global logging state
_log_file             = None
_log_lock             = threading.Lock()

# ──────────────────────────────────────────────────────────────────────────────


def _log(tag: str, msg: str) -> None:
    ts = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
    formatted = f"[{ts}] [{tag}] {msg}"
    print(formatted, flush=True)
    
    # Write to log file if initialized
    if _log_file is not None:
        with _log_lock:
            try:
                _log_file.write(formatted + "\n")
                _log_file.flush()
            except (OSError, ValueError):
                # Silently ignore write errors to avoid disrupting the application
                pass


# ══════════════════════════════════════════════════════════════════════════════
# 1.  Shared overlay state  (RADAR / RFID text drawn on annotated frames)
# ══════════════════════════════════════════════════════════════════════════════

class SignalOverlayState:
    """
    Thread-safe list of active overlay lines for one stream.
    Written by the TCP server thread; read by StreamConsumer on every frame.
    """

    def __init__(self):
        self._lock    = threading.Lock()
        self._entries: List[Tuple[str, float]] = []   # (text, expiry_monotonic)

    def add(self, signal: str, camera_id: str, client_time: str) -> None:
        label  = f"{signal}  cam={camera_id}  {client_time}"
        expiry = time.monotonic() + OVERLAY_TTL_SECS
        with self._lock:
            self._entries.append((label, expiry))

    def get_lines(self) -> List[str]:
        now = time.monotonic()
        with self._lock:
            self._entries = [(t, e) for t, e in self._entries if e > now]
            return [t for t, _ in self._entries]


_overlay_states: Dict[str, SignalOverlayState] = {}


# ══════════════════════════════════════════════════════════════════════════════
# 2.  Pre-roll ring recorder  (always running, one per stream)
# ══════════════════════════════════════════════════════════════════════════════

class PrerollRecorder:
    """
    Runs ffmpeg in segment mode to write a compressed rolling ring of short
    .mp4 files.  No video frames are decoded; ffmpeg copies packets straight
    from the RTSP stream to disk.

    Memory usage: ~0 bytes in Python.  Disk usage: approx.
        RING_SIZE × SEGMENT_SECS × bitrate_MB_per_s
    For 1280×720 @ 30fps H.264, that's roughly 5 × 2s × 0.3 MB/s ≈ 3 MB.
    """

    def __init__(self, stream_name: str, rtsp_url: str):
        self.stream_name  = stream_name
        self.rtsp_url     = rtsp_url
        self._stop_evt    = threading.Event()
        self._seg_dir     = Path(OUTPUT_DIR) / stream_name / "_segments"
        self._seg_dir.mkdir(parents=True, exist_ok=True)
        self._proc: Optional[subprocess.Popen] = None
        self._thread      = threading.Thread(
            target=self._loop, name=f"preroll-{stream_name}", daemon=True)

    def start(self) -> None:
        self._thread.start()
        _log("PREROLL",
             f"[{self.stream_name}] started  "
             f"(seg={SEGMENT_SECS:.1f}s  ring={RING_SIZE}  "
             f"covers≥{RING_SIZE * SEGMENT_SECS:.0f}s)")

    def stop(self) -> None:
        self._stop_evt.set()
        if self._proc:
            try:
                self._proc.terminate()
            except OSError:
                pass

    def get_segments(self) -> List[Path]:
        """Return all completed segment files, sorted oldest-first."""
        return sorted(self._seg_dir.glob("seg_*.mp4"))

    # ------------------------------------------------------------------
    def _loop(self) -> None:
        # Use strftime-style naming so segments sort chronologically.
        # %05d gives 00001, 00002, … which sorts correctly up to 99999.
        pattern = str(self._seg_dir / "seg_%05d.mp4")

        while not self._stop_evt.is_set():
            cmd = [
                FFMPEG_BIN,
                "-loglevel",       "warning",
                "-rtsp_transport", "tcp",
                # stimeout: socket I/O timeout in microseconds (10s).
                # If the RTSP server goes silent, ffmpeg exits after this
                # and the Python restart loop reconnects.
                # NOTE: -reconnect / -reconnect_streamed are HTTP-only options
                # and will cause ffmpeg to exit immediately on RTSP streams.
                "-stimeout",       "10000000",
                "-i",              self.rtsp_url,
                # -c copy: no decode, packets go straight to disk
                "-c",              "copy",
                "-f",              "segment",
                "-segment_time",   str(SEGMENT_SECS),
                "-segment_format", "mp4",
                # Write timestamps relative to each segment start so concat works
                "-reset_timestamps", "1",
                # Force keyframes at segment boundaries for clean cuts
                "-force_key_frames", f"expr:gte(t,n_forced*{SEGMENT_SECS})",
                # Wrap segment index at 99999 to prevent unbounded growth
                "-segment_wrap",   "99999",
                "-y",              pattern,
            ]
            _log("PREROLL", f"[{self.stream_name}] ffmpeg: {' '.join(cmd)}")

            try:
                self._proc = subprocess.Popen(
                    cmd,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )

                # Log stderr without blocking the main thread
                def _drain(proc=self._proc, name=self.stream_name):
                    for line in proc.stderr:
                        line = line.strip()
                        if line:
                            _log("PREROLL", f"[{name}] {line}")
                threading.Thread(target=_drain, daemon=True).start()

                # Prune the ring every second while ffmpeg runs
                while not self._stop_evt.is_set():
                    try:
                        self._proc.wait(timeout=1.0)
                        break   # ffmpeg exited unexpectedly
                    except subprocess.TimeoutExpired:
                        self._prune()

            except Exception as exc:
                _log("PREROLL", f"[{self.stream_name}] launch error: {exc}")
            finally:
                if self._proc:
                    try:
                        self._proc.kill()
                    except OSError:
                        pass
                    self._proc = None

            if not self._stop_evt.is_set():
                _log("PREROLL",
                     f"[{self.stream_name}] ffmpeg exited; restarting in 3s…")
                time.sleep(3.0)

    def _prune(self) -> None:
        segs = sorted(self._seg_dir.glob("seg_*.mp4"))
        for old in segs[:-RING_SIZE]:
            try:
                old.unlink()
            except OSError:
                pass


# ══════════════════════════════════════════════════════════════════════════════
# 3.  Clip trimmer  (fired on LIDAR, one per stream)
# ══════════════════════════════════════════════════════════════════════════════

class ClipTrimmer:
    """
    Assembles one clip per LIDAR trigger.

    Step 1  build_preroll()  – concatenate ring segments then trim with -sseof
    Step 2  record_postroll() – record POST_TRIGGER_SECS from live stream
    Step 3  concat()          – join pre + post into final clip

    All ffmpeg calls use -c copy (no decode, no RAM).
    """

    def __init__(self, stream_name: str, rtsp_url: str,
                 preroll_recorder: PrerollRecorder):
        self.stream_name = stream_name
        self.rtsp_url    = rtsp_url
        self._preroll    = preroll_recorder
        self._lock       = threading.Lock()
        self._last_trig  = -LIDAR_DEBOUNCE_SECS   # allow immediate first trigger

    # ------------------------------------------------------------------
    def trigger(self, ntp_anchor: str) -> None:
        """
        Called from TrimCoordinator.  Runs in its own thread.
        ntp_anchor : ISO timestamp string from consumer.timestamp
        """
        now = time.monotonic()
        if not ALLOW_CONCURRENT_CLIPS:
            with self._lock:
                if now - self._last_trig < LIDAR_DEBOUNCE_SECS:
                    remaining = LIDAR_DEBOUNCE_SECS - (now - self._last_trig)
                    _log("TRIMMER",
                         f"[{self.stream_name}] debounced – "
                         f"next trigger allowed in {remaining:.0f}s")
                    return
                self._last_trig = now

        # Create a dedicated output directory per clip, named by NTP time
        safe_ts  = ntp_anchor.replace(":", "-").replace(".", "-")
        clip_dir = Path(OUTPUT_DIR) / self.stream_name / safe_ts
        clip_dir.mkdir(parents=True, exist_ok=True)

        _log("TRIMMER",
             f"[{self.stream_name}] ▶ clip  NTP={ntp_anchor}  "
             f"pre={PRE_TRIGGER_SECS:.0f}s  post={POST_TRIGGER_SECS:.0f}s  "
             f"→ {clip_dir}")

        pre_path  = clip_dir / "pre.mp4"
        post_path = clip_dir / "post.mp4"
        out_path  = clip_dir / "clip.mp4"

        # Step 1 – pre-roll (blocking, fast – just file I/O)
        ok = self._build_preroll(pre_path)

        # Step 2 – post-roll (blocking for POST_TRIGGER_SECS seconds)
        self._record_postroll(post_path)

        # Step 3 – concat
        if ok and pre_path.exists() and post_path.exists():
            self._concat(pre_path, post_path, out_path)
            # Clean up intermediates
            pre_path.unlink(missing_ok=True)
            post_path.unlink(missing_ok=True)
            _log("TRIMMER", f"[{self.stream_name}] ✓ done → {out_path}")
        elif post_path.exists():
            # Pre-roll failed; save post-roll alone
            post_path.rename(out_path)
            _log("TRIMMER",
                 f"[{self.stream_name}] ✓ post-only → {out_path}  "
                 f"(pre-roll unavailable)")
        else:
            _log("TRIMMER", f"[{self.stream_name}] ✗ both parts failed")

    # ------------------------------------------------------------------
    def _build_preroll(self, out: Path) -> bool:
        """
        Take the last N ring segments, concatenate them in-memory (no disk
        intermediate), then seek from the END by PRE_TRIGGER_SECS so the
        output is exactly [T-PRE .. T] regardless of segment boundaries.

        Uses  ffmpeg -sseof -<PRE> -t <PRE>  which seeks from the tail of the
        input.  Combined with -c copy this is a pure packet-copy operation.

        Returns True on success.
        """
        segs = self._preroll.get_segments()

        if not segs:
            _log("TRIMMER",
                 f"[{self.stream_name}] no pre-roll segments yet – "
                 f"stream may have just started")
            return False

        # We need segments that together cover at least PRE_TRIGGER_SECS.
        # Take the most recent RING_SIZE segments (they're already pruned to
        # cover at most RING_SIZE × SEGMENT_SECS).
        needed_segs = segs[-(RING_SIZE):]

        if len(needed_segs) == 1:
            # Only one segment available; use it directly
            src_arg  = ["-i", str(needed_segs[0])]
            filter_arg = []
        else:
            # Build a concat list file (no temp file written to /tmp – kept in
            # the clip_dir which is already on disk)
            list_path = out.parent / "_pre_list.txt"
            list_path.write_text(
                "\n".join(f"file '{s.resolve()}'" for s in needed_segs) + "\n"
            )
            src_arg   = ["-f", "concat", "-safe", "0", "-i", str(list_path)]
            filter_arg = []

        cmd = [
            FFMPEG_BIN,
            "-loglevel", "warning",
        ] + src_arg + [
            # -sseof: seek relative to end of input.  Negative = from end.
            # This guarantees we end at T and start at T-PRE regardless of
            # where the last segment boundary was.
            "-sseof", f"-{PRE_TRIGGER_SECS:.3f}",
            "-t",     f"{PRE_TRIGGER_SECS:.3f}",
            "-c",     "copy",
            "-avoid_negative_ts", "make_zero",
            "-y",     str(out),
        ]

        _log("TRIMMER", f"[{self.stream_name}] pre-roll: {' '.join(cmd)}")
        try:
            r = subprocess.run(cmd, timeout=30.0, capture_output=True, text=True)
            if r.returncode != 0:
                _log("TRIMMER",
                     f"[{self.stream_name}] pre-roll ffmpeg error:\n"
                     f"{r.stderr[-800:]}")
                return False
        except subprocess.TimeoutExpired:
            _log("TRIMMER", f"[{self.stream_name}] pre-roll timed out")
            return False
        finally:
            # Clean up list file
            lp = out.parent / "_pre_list.txt"
            lp.unlink(missing_ok=True)

        _log("TRIMMER",
             f"[{self.stream_name}] pre-roll ✓  ({PRE_TRIGGER_SECS:.0f}s)")
        return True

    # ------------------------------------------------------------------
    def _record_postroll(self, out: Path) -> None:
        """
        Record POST_TRIGGER_SECS of live video starting RIGHT NOW.

        ffmpeg connects to the RTSP stream and copies packets to disk for
        exactly POST_TRIGGER_SECS.  With POST=900 this blocks for 15 minutes.
        No video is decoded; no data passes through Python.

        HLS_MODE = True writes a growing HLS playlist instead so VLC can
        open the clip while recording is still in progress.
        """
        if HLS_MODE:
            self._record_postroll_hls(out)
            return

        cmd = [
            FFMPEG_BIN,
            "-loglevel",       "warning",
            "-rtsp_transport", "tcp",
            # stimeout: socket I/O timeout in microseconds.
            # Set large enough that brief network stalls don't abort the clip.
            # -reconnect / -reconnect_streamed are HTTP-only; do NOT use on RTSP.
            "-stimeout",       str(int((POST_TRIGGER_SECS + 60) * 1_000_000)),
            "-i",              self.rtsp_url,
            "-t",              str(POST_TRIGGER_SECS),
            "-c",              "copy",
            # faststart moves the moov atom to the front so the file is
            # seekable as soon as ffmpeg finishes writing
            "-movflags",       "+faststart",
            "-y",              str(out),
        ]
        _log("TRIMMER",
             f"[{self.stream_name}] post-roll start  "
             f"(will take {POST_TRIGGER_SECS:.0f}s): {' '.join(cmd)}")

        try:
            r = subprocess.run(
                cmd,
                # Add generous buffer: POST + 60s for connection / finalization
                timeout=POST_TRIGGER_SECS + 60.0,
                capture_output=True,
                text=True,
            )
            if r.returncode != 0:
                _log("TRIMMER",
                     f"[{self.stream_name}] post-roll ffmpeg error:\n"
                     f"{r.stderr[-800:]}")
            else:
                _log("TRIMMER",
                     f"[{self.stream_name}] post-roll ✓  "
                     f"({POST_TRIGGER_SECS:.0f}s)")
        except subprocess.TimeoutExpired:
            _log("TRIMMER", f"[{self.stream_name}] post-roll timed out")

    def _record_postroll_hls(self, mp4_out: Path) -> None:
        """
        Alternative post-roll: write a growing HLS playlist.
        VLC can open <clip_dir>/index.m3u8 immediately.
        After recording, concatenate .ts segments into the final MP4.
        """
        hls_dir = mp4_out.parent / "hls"
        hls_dir.mkdir(exist_ok=True)
        playlist = hls_dir / "index.m3u8"

        cmd = [
            FFMPEG_BIN,
            "-loglevel",       "warning",
            "-rtsp_transport", "tcp",
            "-stimeout",       str(int((POST_TRIGGER_SECS + 60) * 1_000_000)),
            "-i",              self.rtsp_url,
            "-t",              str(POST_TRIGGER_SECS),
            "-c",              "copy",
            "-f",              "hls",
            "-hls_time",           str(HLS_SEGMENT_SECS),
            "-hls_list_size",      "0",      # keep all segments in playlist
            "-hls_flags",          "append_list+delete_segments",
            "-y",                  str(playlist),
        ]
        _log("TRIMMER",
             f"[{self.stream_name}] post-roll HLS → {playlist}: "
             f"{' '.join(cmd)}")
        _log("TRIMMER",
             f"[{self.stream_name}] VLC: vlc {playlist}")

        try:
            r = subprocess.run(
                cmd, timeout=POST_TRIGGER_SECS + 60.0,
                capture_output=True, text=True)
            if r.returncode != 0:
                _log("TRIMMER",
                     f"[{self.stream_name}] HLS post-roll error:\n"
                     f"{r.stderr[-800:]}")
                return
        except subprocess.TimeoutExpired:
            _log("TRIMMER", f"[{self.stream_name}] HLS post-roll timed out")
            return

        # Assemble .ts segments into MP4
        ts_files = sorted(hls_dir.glob("*.ts"))
        if not ts_files:
            return
        seg_list = mp4_out.parent / "_hls_list.txt"
        seg_list.write_text(
            "\n".join(f"file '{f.resolve()}'" for f in ts_files) + "\n")
        cmd_mp4 = [
            FFMPEG_BIN, "-loglevel", "warning",
            "-f", "concat", "-safe", "0", "-i", str(seg_list),
            "-c", "copy", "-movflags", "+faststart",
            "-y", str(mp4_out),
        ]
        subprocess.run(cmd_mp4, timeout=60.0, capture_output=True)
        seg_list.unlink(missing_ok=True)
        _log("TRIMMER", f"[{self.stream_name}] HLS → MP4 ✓")

    # ------------------------------------------------------------------
    def _concat(self, pre: Path, post: Path, out: Path) -> None:
        """Join pre.mp4 and post.mp4 into clip.mp4 with no re-encode."""
        list_file = out.parent / "_concat_list.txt"
        list_file.write_text(
            f"file '{pre.resolve()}'\nfile '{post.resolve()}'\n"
        )
        cmd = [
            FFMPEG_BIN,
            "-loglevel", "warning",
            "-f",        "concat",
            "-safe",     "0",
            "-i",        str(list_file),
            "-c",        "copy",
            "-movflags", "+faststart",
            "-y",        str(out),
        ]
        _log("TRIMMER", f"[{self.stream_name}] concat: {' '.join(cmd)}")
        try:
            r = subprocess.run(cmd, timeout=60.0, capture_output=True, text=True)
            if r.returncode != 0:
                _log("TRIMMER",
                     f"[{self.stream_name}] concat error:\n{r.stderr[-400:]}")
        except subprocess.TimeoutExpired:
            _log("TRIMMER", f"[{self.stream_name}] concat timed out")
        finally:
            list_file.unlink(missing_ok=True)


# ══════════════════════════════════════════════════════════════════════════════
# 4.  Trim coordinator  (fires all trimmers simultaneously)
# ══════════════════════════════════════════════════════════════════════════════

class TrimCoordinator:
    """
    On a LIDAR trigger:
      1. Read consumer.timestamp from ALL streams at the same instant
         (before any thread is spawned) to get a consistent NTP anchor.
      2. Fire one ClipTrimmer thread per stream simultaneously.
         Both post-roll recordings start within milliseconds of each other.

    This is what makes the clips NTP-synchronised: the anchor is read at the
    same wall-clock moment and passed to all trimmers as a fixed string.
    """

    def __init__(self, stream_configs: List[dict],
                 consumer_map: Dict[str, object]):
        self._consumers = consumer_map
        self._trimmers:  Dict[str, ClipTrimmer]     = {}
        self._prerolls:  Dict[str, PrerollRecorder] = {}

        for cfg in stream_configs:
            name    = cfg["name"]
            raw_url = (f"rtsp://192.168.3.225:{cfg['raw_port']}"
                       f"{cfg['stream_uri']}")
            # raw_url = (f"rtsp://192.168.3.225:{cfg['raw_port']}"
            #            f"{cfg['stream_uri']}_annotated")
            pr = PrerollRecorder(name, raw_url)
            self._prerolls[name] = pr
            self._trimmers[name] = ClipTrimmer(name, raw_url, pr)

    def start_prerolls(self) -> None:
        for pr in self._prerolls.values():
            pr.start()

    def stop_prerolls(self) -> None:
        for pr in self._prerolls.values():
            pr.stop()

    def on_lidar(self, client_time: str) -> None:
        """
        Step 1: capture NTP anchors from all consumers RIGHT NOW
                (synchronous, before any thread starts).
        Step 2: start all trimmer threads simultaneously.
        """
        _log("COORD", f"LIDAR received  client_time={client_time}")

        # ── Read NTP anchors synchronously ─────────────────────────────────
        anchors: Dict[str, str] = {}
        for name, trimmer in self._trimmers.items():
            consumer = self._consumers.get(name)
            if consumer and getattr(consumer, "timestamp", ""):
                anchors[name] = consumer.timestamp
            else:
                # Fallback: use client-reported time (less accurate)
                anchors[name] = client_time
                _log("COORD",
                     f"  [{name}] no NTP yet – using client time as fallback")
            _log("COORD", f"  [{name}] NTP anchor = {anchors[name]}")

        # ── Fire all trimmers simultaneously ───────────────────────────────
        threads = []
        for name, trimmer in self._trimmers.items():
            t = threading.Thread(
                target=trimmer.trigger,
                args=(anchors[name],),
                name=f"trim-{name}",
                daemon=True,
            )
            t.start()
            threads.append(t)

        _log("COORD",
             f"  {len(threads)} trimmer thread(s) started simultaneously.  "
             f"Post-roll will finish in ~{POST_TRIGGER_SECS:.0f}s.")
        # We deliberately do NOT join threads here.
        # The TCP server ACKs the client immediately.


# ══════════════════════════════════════════════════════════════════════════════
# 5.  Consumer patcher  (draws RADAR/RFID overlay without touching multi_stream_ntp.py)
# ══════════════════════════════════════════════════════════════════════════════

def _draw_overlay_lines(frame, lines: List[str]):
    import cv2
    font   = cv2.FONT_HERSHEY_SIMPLEX
    scale  = 0.6
    thick  = 2
    h, w   = frame.shape[:2]
    margin = 10
    line_h = 30
    for i, text in enumerate(lines):
        (tw, th), _ = cv2.getTextSize(text, font, scale, thick)
        x = w - tw - margin - 4
        y = margin + th + i * line_h
        cv2.rectangle(frame,
                      (x - 4, y - th - 4),
                      (x + tw + 4, y + 6),
                      (0, 0, 0), cv2.FILLED)
        cv2.putText(frame, text, (x, y), font, scale, (0, 200, 255), thick)
    return frame


def patch_consumer(consumer, overlay_state: SignalOverlayState) -> None:
    """
    Attach overlay_state to a live StreamConsumer instance.
    Replaces _on_new_sample only on this instance (not the class),
    so other consumers are unaffected.
    """
    import numpy as np
    from gi.repository import Gst

    consumer._overlay_state = overlay_state

    # Keep a reference to the original method so we can disconnect it
    original_method = consumer._on_new_sample

    def _patched(self_inner, sink) -> Gst.FlowReturn:
        sample = sink.emit("pull-sample")
        if not sample:
            return Gst.FlowReturn.OK

        buf    = sample.get_buffer()
        caps   = sample.get_caps()
        width  = caps.get_structure(0).get_int("width")[1]
        height = caps.get_structure(0).get_int("height")[1]

        ok, map_info = buf.map(Gst.MapFlags.READ)
        if ok:
            frame = np.ndarray(
                (height, width, 3),
                buffer=map_info.data,
                dtype=np.uint8,
            ).copy()
            buf.unmap(map_info)

            from multi_stream_ntp import draw_timestamp
            import cv2, os

            ts        = self_inner.timestamp
            annotated = draw_timestamp(frame, ts)

            lines = self_inner._overlay_state.get_lines()
            if lines:
                annotated = _draw_overlay_lines(annotated, lines)

            self_inner.frame_queue.append((annotated, ts))

            if self_inner.save_frames and ts:
                safe_ts  = ts.replace(":", "-").replace(".", "-")
                cv2.imwrite(
                    os.path.join(self_inner.output_dir,
                                 f"{self_inner.name}_{safe_ts}.jpg"),
                    annotated)

        return Gst.FlowReturn.OK

    bound = types.MethodType(_patched, consumer)
    consumer.appsink.disconnect_by_func(original_method)
    consumer._on_new_sample = bound
    consumer.appsink.connect("new-sample", consumer._on_new_sample)


# ══════════════════════════════════════════════════════════════════════════════
# 6.  TCP signal server
# ══════════════════════════════════════════════════════════════════════════════

class SignalServer:
    """
    Listens for newline-terminated JSON from video_client_multi.py.
    Handles multiple concurrent clients.  ACKs every message immediately
    so the client is never blocked waiting for a 15-minute clip to finish.
    """

    def __init__(self, host: str, port: int,
                 coordinator: TrimCoordinator,
                 overlay_states: Dict[str, SignalOverlayState]):
        self._host        = host
        self._port        = port
        self._coord       = coordinator
        self._overlays    = overlay_states
        self._sock        = None
        self._running     = False

    def start(self) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((self._host, self._port))
        self._sock.listen(16)
        self._running = True
        _log("SERVER", f"Listening on {self._host}:{self._port}")
        threading.Thread(target=self._accept, name="accept-loop",
                         daemon=True).start()

    def stop(self) -> None:
        self._running = False
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass

    def _accept(self) -> None:
        while self._running:
            try:
                conn, addr = self._sock.accept()
                _log("SERVER", f"Client connected: {addr}")
                threading.Thread(
                    target=self._handle,
                    args=(conn, addr),
                    daemon=True,
                ).start()
            except OSError:
                break

    def _handle(self, conn: socket.socket, addr) -> None:
        buf = b""
        try:
            conn.settimeout(60.0)
            while True:
                chunk = conn.recv(4096)
                if not chunk:
                    break
                buf += chunk
                while b"\n" in buf:
                    line, buf = buf.split(b"\n", 1)
                    self._dispatch(
                        line.decode("utf-8", errors="replace"), conn, addr)
        except (OSError, ConnectionResetError) as e:
            _log("SERVER", f"Client {addr}: {e}")
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _dispatch(self, raw: str, conn: socket.socket, addr) -> None:
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            _log("SERVER", f"Bad JSON from {addr}: {raw!r}")
            self._ack(conn, "ERR")
            return

        signal      = msg.get("signal", "").upper()
        camera_id   = msg.get("camera_id", "")
        client_time = msg.get("time", "")

        _log("SERVER", f"▶ {signal}  cam={camera_id}  t={client_time}  from={addr}")

        if signal == "LIDAR":
            self._coord.on_lidar(client_time)

        elif signal in ("RADAR", "RFID"):
            for state in self._overlays.values():
                state.add(signal, camera_id, client_time)
            _log("SERVER",
                 f"  Overlay active on all streams for "
                 f"{OVERLAY_TTL_SECS:.0f}s")

        else:
            _log("SERVER", f"  Unknown signal: {signal!r}")

        # ACK immediately – the client should never wait for ffmpeg
        self._ack(conn)

    @staticmethod
    def _ack(conn: socket.socket, msg: str = "ACK") -> None:
        try:
            conn.sendall((msg + "\n").encode("utf-8"))
        except OSError:
            pass


# ══════════════════════════════════════════════════════════════════════════════
# 7.  Stream launcher (--launch-streams mode)
# ══════════════════════════════════════════════════════════════════════════════

def _launch_streams(stream_configs: List[dict]) -> Tuple[Dict, list]:
    """Start multi_stream_ntp sessions in-process and return consumer map."""
    parent = str(Path(__file__).parent.resolve())
    if parent not in sys.path:
        sys.path.insert(0, parent)

    import multi_stream_ntp as mnt

    sessions = []
    for cfg in stream_configs:
        try:
            s = mnt.StreamSession(cfg)
            s.start()
            sessions.append(s)
            _log("LAUNCH", f"Session started: {cfg['name']}")
        except Exception as exc:
            _log("LAUNCH", f"Failed to start '{cfg['name']}': {exc}")

    _log("LAUNCH", "Waiting 6s for consumers to connect and reach PLAYING…")
    time.sleep(6.0)

    consumer_map: Dict[str, object] = {}
    for s in sessions:
        if s._consumer:
            consumer_map[s.name] = s._consumer
            _log("LAUNCH", f"  consumer ready: {s.name}  "
                           f"(NTP={s._consumer.timestamp or 'pending'})")

    return consumer_map, sessions


# ══════════════════════════════════════════════════════════════════════════════
# 8.  Entry point
# ══════════════════════════════════════════════════════════════════════════════

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Video trim server",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--host",  default=TCP_HOST)
    p.add_argument("--port",  type=int, default=TCP_PORT)
    p.add_argument("--pre",   type=float, default=PRE_TRIGGER_SECS,
                   help="Pre-trigger seconds")
    p.add_argument("--post",  type=float, default=POST_TRIGGER_SECS,
                   help="Post-trigger seconds (900 = 15 min)")
    p.add_argument("--out",   default=OUTPUT_DIR,
                   help="Output directory for clips")
    p.add_argument("--hls",   action="store_true",
                   help="Post-roll as growing HLS (watchable in VLC during recording)")
    p.add_argument("--allow-concurrent", action="store_true",
                   help="Allow overlapping clips (disables debounce)")
    p.add_argument("--launch-streams", action="store_true",
                   help="Also start multi_stream_ntp.py in this process")
    return p.parse_args()


def main() -> None:
    global PRE_TRIGGER_SECS, POST_TRIGGER_SECS, OUTPUT_DIR
    global LIDAR_DEBOUNCE_SECS, HLS_MODE, ALLOW_CONCURRENT_CLIPS
    global _log_file

    args = parse_args()
    PRE_TRIGGER_SECS      = args.pre
    POST_TRIGGER_SECS     = args.post
    OUTPUT_DIR            = args.out
    HLS_MODE              = args.hls
    ALLOW_CONCURRENT_CLIPS = args.allow_concurrent
    LIDAR_DEBOUNCE_SECS   = PRE_TRIGGER_SECS + POST_TRIGGER_SECS + 5.0
    
    # Initialize log file
    log_dir = Path(OUTPUT_DIR) / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / f"trim_server_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
    try:
        _log_file = open(log_path, "w")
    except OSError as e:
        print(f"Warning: Could not open log file {log_path}: {e}", file=sys.stderr)

    parent = str(Path(__file__).parent.resolve())
    if parent not in sys.path:
        sys.path.insert(0, parent)

    from multi_stream_ntp import STREAM_CONFIGS

    _log("MAIN", "=" * 60)
    _log("MAIN", "Video Trim Server")
    _log("MAIN", "=" * 60)
    _log("MAIN", f"Streams       : {[c['name'] for c in STREAM_CONFIGS]}")
    _log("MAIN", f"Pre-trigger   : {PRE_TRIGGER_SECS:.1f}s")
    _log("MAIN", f"Post-trigger  : {POST_TRIGGER_SECS:.1f}s  "
                 f"({'HLS mode' if HLS_MODE else 'MP4 mode'})")
    _log("MAIN", f"Clip total    : {PRE_TRIGGER_SECS + POST_TRIGGER_SECS:.1f}s")
    _log("MAIN", f"Debounce      : {LIDAR_DEBOUNCE_SECS:.0f}s  "
                 f"({'disabled – concurrent clips allowed' if ALLOW_CONCURRENT_CLIPS else 'enabled'})")
    _log("MAIN", f"Output dir    : {OUTPUT_DIR}")

    # Build overlay states
    for cfg in STREAM_CONFIGS:
        _overlay_states[cfg["name"]] = SignalOverlayState()

    # Launch streams if requested
    consumer_map: Dict[str, object] = {}
    sessions = []
    if args.launch_streams:
        consumer_map, sessions = _launch_streams(STREAM_CONFIGS)
        for name, consumer in consumer_map.items():
            if name in _overlay_states:
                try:
                    patch_consumer(consumer, _overlay_states[name])
                    _log("MAIN", f"Overlay patch applied: {name}")
                except Exception as exc:
                    _log("MAIN", f"Patch failed for {name}: {exc}")
    else:
        _log("MAIN",
             "NOTE: streams not launched.  "
             "Run multi_stream_ntp.py first, or use --launch-streams.")

    # Build coordinator + start pre-roll recorders
    coordinator = TrimCoordinator(STREAM_CONFIGS, consumer_map)
    coordinator.start_prerolls()
    _log("MAIN", "Pre-roll recorders running (ring buffer warming up…)")

    # Start TCP server
    server = SignalServer(
        host           = args.host,
        port           = args.port,
        coordinator    = coordinator,
        overlay_states = _overlay_states,
    )
    server.start()

    _log("MAIN", "-" * 60)
    _log("MAIN", "Ready.  Connect from client:")
    _log("MAIN",
         f"  python video_client_multi.py "
         f"--cameras {' '.join(c['name'] for c in STREAM_CONFIGS)}")
    _log("MAIN", "  L → LIDAR (trim all streams simultaneously)")
    _log("MAIN", "  R → RADAR / F → RFID (overlay, no clip)")
    if HLS_MODE:
        _log("MAIN",
             "  HLS mode: open VLC → clips/<cam>/<ts>/hls/index.m3u8 "
             "while recording")
    _log("MAIN", "-" * 60)

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        _log("MAIN", "Shutting down…")
        server.stop()
        coordinator.stop_prerolls()
        if sessions:
            from multi_stream_ntp import _GLIB_LOOP
            _GLIB_LOOP.quit()
        _log("MAIN", "Done.")
    finally:
        # Close log file
        if _log_file is not None:
            try:
                _log_file.close()
            except OSError:
                pass


if __name__ == "__main__":
    main()
    
    #filetobe
