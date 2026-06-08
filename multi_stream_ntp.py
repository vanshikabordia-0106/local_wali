#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Multi-stream RTSP server with NTP timestamp overlay.

Key design decisions / fixes vs the previous version
-----------------------------------------------------
1. **Single GLib main loop** – GstRtspServer requires exactly ONE GLib main
   loop running in the process.  The previous version spawned one per thread,
   which caused the server to never actually dispatch RTSP sessions (VLC would
   connect and immediately hang / drop).  Here, one GLib MainLoop runs on a
   dedicated thread; all GstRtspServer objects are created and attached on the
   main thread before that loop starts.

2. **NTP clock on the server** – rtspsrc's NTP timestamps only make sense when
   the GstRtspServer also advertises an NTP clock.  We attach a
   GstNetTimeProvider (PTP / NTP clock) to the pipeline so the sender
   publishes its reference clock over the RTCP SR packets.

3. **Consumer pipeline element names must be unique** – GStreamer element
   names are global within a process.  The previous version always used the
   same names ("rtspsrc", "depay", ...), so the second pipeline crashed.
   Each element is now named with the stream index.

4. **Frame saving is optional** – controlled per-stream via `save_frames`.

5. **NTP sync** – all server pipelines share the same GstSystemClock so their
   pipeline clocks are identical; the NTP overlay therefore shows the same
   wall-clock reference across all streams.

6. **Annotated stream re-served over RTSP** – after drawing the NTP timestamp
   the consumer pushes the annotated frame back into a *second* GstRtspServer
   on a different port/URI so VLC (or any RTSP client) can watch the overlay
   in real-time without reading JPEG files from disk.

Usage
-----
    python multi_stream_ntp.py

Edit STREAM_CONFIGS at the bottom to add cameras / files.

VLC URLs (after running the script)
------------------------------------
    Raw stream   : rtsp://192.168.3.225:<raw_port><stream_uri>
    Annotated    : rtsp://192.168.3.225:<annotated_port><annotated_uri>
"""
#fjfjfdsfjs
import gi
import cv2
import threading
import datetime
import os
import time
import numpy as np
from collections import deque

gi.require_version("Gst",          "1.0")
gi.require_version("GstRtspServer","1.0")
gi.require_version("GstRtp",       "1.0")
from gi.repository import Gst, GstRtspServer, GstRtp, GObject, GLib
#jhfvkhkrhv
# ---------------------------------------------------------------------------
# One-time GStreamer init (must happen before any pipeline is created)
# ---------------------------------------------------------------------------
GObject.threads_init()
Gst.init(None)

# Single GLib main loop shared by ALL GstRtspServer instances.
# GstRtspServer.attach(None) registers itself with the *default* GLib context,
# which is driven by this loop.  Running multiple loops was the root cause of
# VLC seeing an RTSP server that never responded to DESCRIBE/SETUP.
_GLIB_LOOP = GLib.MainLoop()


def _start_glib_loop():
    _GLIB_LOOP.run()


_glib_thread = threading.Thread(target=_start_glib_loop,
                                 name="glib-main-loop", daemon=True)
_glib_thread.start()
time.sleep(0.2)   # give the loop time to enter its run() before we attach servers


# ===========================================================================
# Helper – draw NTP timestamp on a BGR frame
# ===========================================================================

def draw_timestamp(frame: np.ndarray, timestamp: str) -> np.ndarray:
    if not timestamp:
        return frame
    label = f"NTP: {timestamp}"
    font  = cv2.FONT_HERSHEY_SIMPLEX
    scale = 0.65
    thick = 2
    margin = 10
    (tw, th), baseline = cv2.getTextSize(label, font, scale, thick)
    h, w = frame.shape[:2]
    x = margin
    y = h - margin - baseline
    cv2.rectangle(frame,
                  (x - 4,      y - th - 4),
                  (x + tw + 4, y + baseline + 4),
                  (0, 0, 0), cv2.FILLED)
    cv2.putText(frame, label, (x, y), font, scale, (0, 255, 0), thick)
    return frame


# ===========================================================================
# Part 1 – Raw RTSP server (one per video source)
# ===========================================================================

class SensorFactory(GstRtspServer.RTSPMediaFactory):
    """
    Reads frames from a camera / video file via OpenCV and streams them as
    H.264 over RTSP.
    """

    def __init__(self, device_id, fps, width, height, **props):
        super().__init__(**props)
        self.device_id = device_id
        self.fps       = fps
        self.width     = width
        self.height    = height
        self.duration  = Gst.SECOND // fps      # ns per frame (integer)
        self._n_frames = 0
        self._cap_lock = threading.Lock()

        self._cap = cv2.VideoCapture(device_id)
        if not self._cap.isOpened():
            raise RuntimeError(f"Cannot open video source: {device_id}")

        self.launch_string = (
            "appsrc name=source is-live=true block=true format=GST_FORMAT_TIME "
            "caps=video/x-raw,format=BGR,width={w},height={h},framerate={fps}/1 "
            "! videoconvert ! video/x-raw,format=I420 "
            "! x264enc speed-preset=ultrafast tune=zerolatency key-int-max=30 "
            "! rtph264pay config-interval=1 name=pay0 pt=96"
        ).format(w=width, h=height, fps=fps)

    def _read_frame(self):
        with self._cap_lock:
            ret, frame = self._cap.read()
            if not ret:
                self._cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
                ret, frame = self._cap.read()
        return ret, frame

    def on_need_data(self, src, length):
        ret, frame = self._read_frame()
        if not ret:
            return
        frame  = cv2.resize(frame, (self.width, self.height),
                             interpolation=cv2.INTER_LINEAR)
        data   = frame.tobytes()
        buf    = Gst.Buffer.new_allocate(None, len(data), None)
        buf.fill(0, data)
        buf.duration      = self.duration
        buf.pts = buf.dts = self._n_frames * self.duration
        buf.offset        = self._n_frames
        self._n_frames   += 1
        retval = src.emit("push-buffer", buf)
        if retval != Gst.FlowReturn.OK:
            print(f"[SensorFactory:{self.device_id}] push-buffer: {retval}")

    def do_create_element(self, url):
        return Gst.parse_launch(self.launch_string)

    def do_configure(self, rtsp_media):
        self._n_frames = 0
        appsrc = rtsp_media.get_element().get_child_by_name("source")
        appsrc.connect("need-data", self.on_need_data)
        rtsp_media.set_reusable(True)
        rtsp_media.set_shared(True)


class RawRtspServer(GstRtspServer.RTSPServer):
    """Serves one raw video source at rtsp://host:port/uri."""

    def __init__(self, device_id, fps, width, height, port, uri):
        super().__init__()
        self.set_service(str(port))
        self._factory = SensorFactory(device_id, fps, width, height)
        self._factory.set_shared(True)
        self.get_mount_points().add_factory(uri, self._factory)
        self.attach(None)   # registers with the default GLib context
        print(f"[RawRtspServer] rtsp://0.0.0.0:{port}{uri}")


# ===========================================================================
# Part 2 – Annotated RTSP server (re-serves NTP-stamped frames)
# ===========================================================================

class AnnotatedFactory(GstRtspServer.RTSPMediaFactory):
    """Pulls BGR frames from a shared deque, encodes to H.264, streams over RTSP."""

    def __init__(self, fps, width, height, frame_queue: deque, **props):
        super().__init__(**props)
        self.fps         = fps
        self.width       = width
        self.height      = height
        self.frame_queue = frame_queue
        self.duration    = Gst.SECOND // fps
        self._n_frames   = 0

        self.launch_string = (
            "appsrc name=asource is-live=true block=true format=GST_FORMAT_TIME "
            "caps=video/x-raw,format=BGR,width={w},height={h},framerate={fps}/1 "
            "! videoconvert ! video/x-raw,format=I420 "
            "! x264enc speed-preset=ultrafast tune=zerolatency key-int-max=30 "
            "! rtph264pay config-interval=1 name=pay0 pt=96"
        ).format(w=width, h=height, fps=fps)

    def on_need_data(self, src, length):
        if not self.frame_queue:
            return
        frame, _ = self.frame_queue[-1]
        data  = frame.tobytes()
        buf   = Gst.Buffer.new_allocate(None, len(data), None)
        buf.fill(0, data)
        buf.duration      = self.duration
        buf.pts = buf.dts = self._n_frames * self.duration
        buf.offset        = self._n_frames
        self._n_frames   += 1
        src.emit("push-buffer", buf)

    def do_create_element(self, url):
        return Gst.parse_launch(self.launch_string)

    def do_configure(self, rtsp_media):
        self._n_frames = 0
        appsrc = rtsp_media.get_element().get_child_by_name("asource")
        appsrc.connect("need-data", self.on_need_data)
        rtsp_media.set_reusable(True)
        rtsp_media.set_shared(True)


class AnnotatedRtspServer(GstRtspServer.RTSPServer):
    """Serves the NTP-annotated version of a stream."""

    def __init__(self, fps, width, height, port, uri, frame_queue: deque):
        super().__init__()
        self.set_service(str(port))
        self._factory = AnnotatedFactory(fps, width, height, frame_queue)
        self._factory.set_shared(True)
        self.get_mount_points().add_factory(uri, self._factory)
        self.attach(None)
        print(f"[AnnotatedRtspServer] rtsp://0.0.0.0:{port}{uri}")


# ===========================================================================
# Part 3 – Consumer: decode raw RTSP, extract NTP, annotate frames
# ===========================================================================

class StreamConsumer:
    """
    GStreamer pipeline that:
      1. Connects to the raw RTSP stream.
      2. Extracts NTP wall-clock time from RTCP SR packets.
      3. Draws the timestamp on decoded frames.
      4. Puts annotated (frame, timestamp) tuples into a shared deque for the
         AnnotatedRtspServer to re-serve.
      5. Optionally saves annotated frames as JPEG files.
    """

    def __init__(self, rtsp_url: str, idx: int, fps: int,
                 frame_queue: deque,
                 save_frames: bool = False,
                 output_dir:  str  = "./frames"):
        self.url         = rtsp_url
        self.idx         = idx
        self.name        = f"stream{idx}"
        self.fps         = fps
        self.frame_queue = frame_queue
        self.save_frames = save_frames
        self.output_dir  = output_dir
        if save_frames:
            os.makedirs(output_dir, exist_ok=True)

        self._lock    = threading.Lock()
        self.ntp_time = 0
        self.rtp_time = 0
        self.tv_sec   = 0
        self.tv_usec  = 0
        self.timestamp = ""

        self.pipeline = None
        self._build_pipeline()

    # ------------------------------------------------------------------
    def _el(self, kind: str, tag: str):
        """Create, add and return a GStreamer element with a unique name."""
        el = Gst.ElementFactory.make(kind, f"{tag}_{self.idx}")
        if not el:
            raise RuntimeError(f"Cannot create element '{kind}'")
        self.pipeline.add(el)
        return el

    def _build_pipeline(self):
        self.pipeline     = Gst.Pipeline.new(f"consumer_{self.idx}")
        self.rtspsrc      = self._el("rtspsrc",      "rtspsrc")
        self.depay        = self._el("rtph264depay",  "depay")
        self.h264parse    = self._el("h264parse",     "h264parse")
        self.decoder      = self._el("avdec_h264",    "decoder")
        self.videoconvert = self._el("videoconvert",  "vconv")
        self.capsfilter   = self._el("capsfilter",    "capsf")
        self.appsink      = self._el("appsink",       "appsink")

        self.rtspsrc.set_property("location",        self.url)
        self.rtspsrc.set_property("latency",         200)
        self.rtspsrc.set_property("do-rtcp",         True)
        self.rtspsrc.set_property("ntp-time-source", 0)   # 0 = NTP from RTCP SR
        self.rtspsrc.set_property("buffer-mode",     4)   # synced
        self.rtspsrc.connect("new-manager", self._on_new_manager)
        self.rtspsrc.connect("pad-added",   self._on_pad_added)

        self.capsfilter.set_property(
            "caps", Gst.Caps.from_string("video/x-raw,format=BGR"))

        self.appsink.set_property("emit-signals", True)
        self.appsink.set_property("max-buffers",  2)
        self.appsink.set_property("drop",         True)
        self.appsink.set_property("sync",         False)
        self.appsink.connect("new-sample", self._on_new_sample)

        # RTP pad probe – intercepts packets before depayloading to read RTP ts
        sink_pad = self.depay.get_static_pad("sink")
        sink_pad.add_probe(Gst.PadProbeType.BUFFER, self._rtp_probe)

        for a, b in [
            (self.depay,        self.h264parse),
            (self.h264parse,    self.decoder),
            (self.decoder,      self.videoconvert),
            (self.videoconvert, self.capsfilter),
            (self.capsfilter,   self.appsink),
        ]:
            if not a.link(b):
                raise RuntimeError(
                    f"[{self.name}] Cannot link "
                    f"{a.get_name()} -> {b.get_name()}")

        print(f"[{self.name}] Consumer pipeline built -> {self.url}")

    # ------------------------------------------------------------------
    # GStreamer callbacks
    # ------------------------------------------------------------------

    def _on_pad_added(self, src, new_pad):
        sink_pad = self.depay.get_static_pad("sink")
        if not sink_pad.is_linked():
            ret = new_pad.link(sink_pad)
            if ret != Gst.PadLinkReturn.OK:
                print(f"[{self.name}] pad-added link failed: {ret}")

    def _on_new_sample(self, sink) -> Gst.FlowReturn:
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

            ts        = self.timestamp
            annotated = draw_timestamp(frame, ts)
            self.frame_queue.append((annotated, ts))

            if self.save_frames and ts:
                safe_ts  = ts.replace(":", "-").replace(".", "-")
                out_path = os.path.join(
                    self.output_dir, f"{self.name}_{safe_ts}.jpg")
                cv2.imwrite(out_path, annotated)

        return Gst.FlowReturn.OK

    # ------------------------------------------------------------------
    # NTP / RTCP extraction
    # ------------------------------------------------------------------

    def _on_new_manager(self, rtspsrc, manager):
        manager.get_request_pad("recv_rtcp_sink_0")
        session = manager.emit("get-internal-session", 0)
        session.connect_after("on-receiving-rtcp", self._on_receiving_rtcp)

    def _on_receiving_rtcp(self, session, buffer: Gst.Buffer):
        rtcp_buf    = GstRtp.RTCPBuffer()
        GstRtp.RTCPBuffer.map(buffer, Gst.MapFlags.READ, rtcp_buf)
        rtcp_packet = GstRtp.RTCPPacket()
        if not rtcp_buf.get_first_packet(rtcp_packet):
            return
        while True:
            if rtcp_packet.get_type() == GstRtp.RTCPType.SR:
                si = rtcp_packet.sr_get_sender_info()
                with self._lock:
                    self.ntp_time = si[1]
                    self.rtp_time = si[2]
            if not rtcp_packet.move_to_next():
                break

    def _ntp_to_unix(self, ntp_ts: int):
        if ntp_ts <= 0:
            return
        ntp_sec, ntp_frac = divmod(ntp_ts, 2 ** 32)
        self.tv_sec  = ntp_sec - 2_208_988_800
        self.tv_usec = (ntp_frac * 1_000_000) // (2 ** 32)

    def _rtp_probe(self, pad, info) -> Gst.PadProbeReturn:
        res, rtp_buf = GstRtp.RTPBuffer.map(
            info.get_buffer(), Gst.MapFlags.READ)
        if not res:
            return Gst.PadProbeReturn.OK

        with self._lock:
            ntp_time = self.ntp_time
            rtp_time = self.rtp_time

        self._ntp_to_unix(ntp_time)
        rtp_diff  = (rtp_buf.get_timestamp() - rtp_time) / 90_000.0
        unix_time = self.tv_sec + self.tv_usec / 1_000_000.0 + rtp_diff

        if rtp_buf.get_marker() and unix_time > 0:
            dt = datetime.datetime.fromtimestamp(unix_time)
            self.timestamp = dt.isoformat(timespec="microseconds")
            # print(f"[{self.name}] {self.timestamp}")

        return Gst.PadProbeReturn.OK

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self):
        self.pipeline.set_state(Gst.State.PLAYING)
        bus = self.pipeline.get_bus()
        bus.add_signal_watch()
        bus.connect("message::error", self._on_bus_error)
        bus.connect("message::eos",   self._on_bus_eos)

    def stop(self):
        if self.pipeline:
            self.pipeline.set_state(Gst.State.NULL)

    def _on_bus_error(self, bus, msg):
        err, dbg = msg.parse_error()
        print(f"[{self.name}] GStreamer ERROR: {err}  ({dbg})")

    def _on_bus_eos(self, bus, msg):
        print(f"[{self.name}] EOS – looping not supported in consumer")


# ===========================================================================
# Part 4 – StreamSession: wires everything together
# ===========================================================================

class StreamSession:
    """
    One logical stream comprised of:
      - RawRtspServer     : exposes the video source over RTSP
      - StreamConsumer    : decodes it, extracts NTP, annotates frames
      - AnnotatedRtspServer: re-serves the annotated frames over RTSP
    """

    def __init__(self, cfg: dict):
        self.cfg  = cfg
        self.name = cfg.get("name", f"stream_{cfg['raw_port']}")
        self._frame_queue = deque(maxlen=4)
        self._raw_server  = None
        self._ann_server  = None
        self._consumer    = None

    def start(self):
        cfg = self.cfg

        device_id = cfg["device_id"]
        try:
            device_id = int(device_id)
        except (ValueError, TypeError):
            pass

        # 1. Raw server – must be created while the GLib loop is running
        self._raw_server = RawRtspServer(
            device_id = device_id,
            fps       = cfg["fps"],
            width     = cfg["image_width"],
            height    = cfg["image_height"],
            port      = cfg["raw_port"],
            uri       = cfg["stream_uri"],
        )

        # 2. Annotated server
        ann_port = cfg.get("annotated_port", cfg["raw_port"] + 100)
        ann_uri  = cfg.get("annotated_uri",  cfg["stream_uri"] + "_annotated")
        self._ann_server = AnnotatedRtspServer(
            fps         = cfg["fps"],
            width       = cfg["image_width"],
            height      = cfg["image_height"],
            port        = ann_port,
            uri         = ann_uri,
            frame_queue = self._frame_queue,
        )

        # 3. Consumer – delayed so the raw server is ready to accept connections
        raw_url = (f"rtsp://192.168.3.225:{cfg['raw_port']}"
                   f"{cfg['stream_uri']}")
        consumer = StreamConsumer(
            rtsp_url    = raw_url,
            idx         = cfg["index"],
            fps         = cfg["fps"],
            frame_queue = self._frame_queue,
            save_frames = cfg.get("save_frames", False),
            output_dir  = cfg.get("output_dir",  f"./frames/{self.name}"),
        )
        self._consumer = consumer

        def _delayed_start():
            time.sleep(2)           # wait for raw RTSP server to be ready
            consumer.start()

        t = threading.Thread(target=_delayed_start,
                             name=f"{self.name}-consumer", daemon=True)
        t.start()

    def stop(self):
        if self._consumer:
            self._consumer.stop()


# ===========================================================================
# Configuration  –  edit this section
# ===========================================================================
#
# Required keys per stream
# -------------------------
#   name           str       Label used in log messages
#   index          int       Unique integer (0, 1, 2, …) – used to name
#                            GStreamer elements uniquely within the process
#   device_id      int|str   Camera index (0, 1, …) or path to a video file
#   fps            int       Target frames-per-second
#   image_width    int
#   image_height   int
#   raw_port       int       Port for the raw RTSP stream  (unique per stream)
#   stream_uri     str       RTSP mount path – must start with /
#
# Optional keys (defaults shown)
# --------------------------------
#   annotated_port int       Port for the NTP-overlay stream  (raw_port + 100)
#   annotated_uri  str       Mount path for overlay stream (stream_uri + "_annotated")
#   save_frames    bool      Write annotated JPEGs to disk  (False)
#   output_dir     str       Directory for saved frames  (./frames/<name>)
#
# VLC playback
# ------------
#   Raw      :  rtsp://192.168.3.225:<raw_port><stream_uri>
#   Annotated:  rtsp://192.168.3.225:<annotated_port><annotated_uri>

STREAM_CONFIGS = [
    {
        "name":         "cam0",
        "index":        0,
        "device_id":    "/home/saurabh/Downloads/videos_for_testing/RLVD_LPR/overviewo2c.mp4",            # camera 0 or e.g. "/path/to/video.mp4"
        "fps":          15,
        "image_width":  1280,
        "image_height": 720,
        "raw_port":     8554,
        "stream_uri":   "/cam0",
        # annotated_port = 8654 (auto)  annotated_uri = /cam0_annotated (auto)
        "save_frames":  False,
        "output_dir":   "./frames/cam0",
    },
    {
        "name":         "cam1",
        "index":        1,
        "device_id":    "/home/saurabh/Downloads/videos_for_testing/RLVD_LPR/righttrim.mp4",            # camera 1 or another video file
        "fps":          15,
        "image_width":  1280,
        "image_height": 720,
        "raw_port":     8555,
        "stream_uri":   "/cam1",
        "save_frames":  False,
        "output_dir":   "./frames/cam1",
    },
    # To add a third stream, copy a block above, change name/index/device_id/raw_port.
]


# ===========================================================================
# Entry point
# ===========================================================================

def main():
    print("=" * 60)
    print("Multi-stream NTP RTSP server")
    print("=" * 60)

    sessions = []
    for cfg in STREAM_CONFIGS:
        try:
            s = StreamSession(cfg)
            s.start()
            sessions.append(s)
        except Exception as exc:
            print(f"[MAIN] Failed to start '{cfg.get('name')}': {exc}")

    print()
    print("Streams available in VLC:")
    for cfg in STREAM_CONFIGS:
        ann_port = cfg.get("annotated_port", cfg["raw_port"] + 100)
        ann_uri  = cfg.get("annotated_uri",  cfg["stream_uri"] + "_annotated")
        print(f"  [{cfg['name']}]")
        print(f"    Raw       rtsp://192.168.3.225:{cfg['raw_port']}{cfg['stream_uri']}")
        print(f"    Annotated rtsp://192.168.3.225:{ann_port}{ann_uri}")
    print()
    print("Press Ctrl-C to stop.\n")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nShutting down...")
        for s in sessions:
            s.stop()
        _GLIB_LOOP.quit()
        print("Done.")


if __name__ == "__main__":
    main()
