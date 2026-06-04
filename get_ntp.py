import gi
gi.require_version('Gst', '1.0')
gi.require_version('GstRtp', '1.0')
from gi.repository import GObject, Gst, GstRtp
import numpy as np
import cv2
import datetime 
from collections import deque
GObject.threads_init()
Gst.init(None)
#sajhkjhdjk
class GstreamerVideoCapture:
    def __init__(self, uri):
        self.uri = uri
        
        self.ntp_time = 0  # Initialize NTP time
        self.rtp_time = 0  # Initialize RTP time
        self.tv_sec = 0
        self.tv_usec = 0
        
        self.rtp_mapping = {}
        
        self.live_stream = True if self.uri.startswith("rtsp://") else False
        
        if self.live_stream:
            self.build_pipeline_rtsp()
        # else:
        #     self.build_pipeline_file()
        
        self.timestamp = ""
        self.frame = None
        self.frame_buffer = deque(maxlen=2)
                
    def build_pipeline_rtsp(self):
        """ Step-by-step creation and linking of GStreamer elements """

        # Create the pipeline
        self.pipeline = Gst.Pipeline.new("rtsp_pipeline")
        if not self.pipeline:
            print("Failed to create pipeline")
            return

        # 1. RTSP Source
        self.rtspsrc = Gst.ElementFactory.make("rtspsrc", "rtspsrc")
        if not self.rtspsrc:
            print("Failed to create rtspsrc")
            return
        self.rtspsrc.set_property("location", self.uri)
        self.rtspsrc.set_property("latency", 100)
        self.rtspsrc.set_property("do-rtcp", True)
        self.rtspsrc.set_property("ntp-time-source", 0)
        self.rtspsrc.set_property("buffer-mode", 0)
        
        # Connect RTSP manager callback
        self.rtspsrc.connect("new-manager", self.on_new_manager_callback)
        self.pipeline.add(self.rtspsrc)

        # 2. RTP H264 Depayloader
        self.depay = Gst.ElementFactory.make("rtph264depay", "depay")
        if not self.depay:
            print("Failed to create rtph264depay")
            return
        self.pipeline.add(self.depay)
        # add probe to calculate timestamp
        sinkpad = self.depay.get_static_pad('sink').add_probe(Gst.PadProbeType.BUFFER, self.calculate_timestamp)
        

        # 3. H264 Parser (Ensures proper frame boundaries)
        self.h264parse = Gst.ElementFactory.make("h264parse", "h264parse")
        if not self.h264parse:
            print("Failed to create h264parse")
            return
        self.pipeline.add(self.h264parse)

        # 4. H264 Decoder
        self.decoder = Gst.ElementFactory.make("avdec_h264", "decoder")
        if not self.decoder:
            print("Failed to create avdec_h264")
            return
        self.pipeline.add(self.decoder)

        # 5. Video Converter
        self.videoconvert = Gst.ElementFactory.make("videoconvert", "videoconvert")
        if not self.videoconvert:
            print("Failed to create videoconvert")
            return
        self.pipeline.add(self.videoconvert)
        
        # 6. bgr converter
        self.bgrconvert = Gst.ElementFactory.make("capsfilter", "bgrconvert")
        if not self.bgrconvert:
            print("Failed to create bgrconvert")
            return
        
        self.bgrconvert.set_property("caps", Gst.Caps.from_string("video/x-raw, format=BGR"))
        self.pipeline.add(self.bgrconvert)

        # 6. Appsink for Frame Extraction
        self.appsink = Gst.ElementFactory.make("appsink", "sink")
        if not self.appsink:
            print("Failed to create appsink")
            return
        self.appsink.set_property("emit-signals", True)
        self.appsink.set_property("max-buffers", 1)
        self.appsink.set_property("drop", True)
        self.appsink.connect("new-sample", self.new_sample_callback)
        self.pipeline.add(self.appsink)

        # Link elements
        self.rtspsrc.connect("pad-added", self.on_pad_added)


        # if not Gst.Element.link_many(self.depay, self.h264parse, self.decoder, self.videoconvert, self.bgrconvert, self.appsink):
        #     print("Failed to link elements")
        #     return
        if not self.depay.link(self.h264parse):
            print("Failed to link depay -> h264parse")
            return
        if not self.h264parse.link(self.decoder):
            print("Failed to link h264parse -> decoder")
            return
        if not self.decoder.link(self.videoconvert):
            print("Failed to link decoder -> videoconvert")
            return
        if not self.videoconvert.link(self.bgrconvert):
            print("Failed to link videoconvert -> bgrconvert")
            return
        if not self.bgrconvert.link(self.appsink):
            print("Failed to link bgrconvert -> appsink")
            return

        
        print("Pipeline successfully created!")
    
   
    
    def on_pad_added(self, src, new_pad):
        """ Handles dynamic pad linking for rtspsrc """
        print(f"New pad '{new_pad.get_name()}' created")
        
        sink_pad = self.depay.get_static_pad("sink")
        if not sink_pad.is_linked():
            if new_pad.link(sink_pad) == Gst.PadLinkReturn.OK:
                print("Linked dynamic pad to depayloader")
            else:
                print("Failed to link dynamic pad")
        else:
            print("Sink pad is already linked")
        
    def new_sample_callback(self, sink):
        """ Extract frames from appsink and display using OpenCV """
        sample = sink.emit("pull-sample")
        if sample:
            buffer = sample.get_buffer()
            caps = sample.get_caps()
            width = caps.get_structure(0).get_int("width")[1]
            height = caps.get_structure(0).get_int("height")[1]

            # Extract frame data
            success, map_info = buffer.map(Gst.MapFlags.READ)
            if success:
                print(f"Frame width: {width}, height: {height}, pts_timestamp: {buffer.pts}")
                np_frame = np.ndarray(
                    (height, width, 3),
                    buffer=map_info.data,
                    dtype=np.uint8
                )
                print(np_frame.shape)
                cv2.imwrite(f"/docker/dumps/{self.timestamp}.jpg", np_frame)

        return Gst.FlowReturn.OK
    
    def run (self):
        if self.pipeline:
            self.pipeline.set_state(Gst.State.PLAYING)
            try:
                loop = GObject.MainLoop()
                loop.run()
            except KeyboardInterrupt:
                self.pipeline.set_state(Gst.State.NULL)
        else:
            print("Pipleline is Null...")
            
        return
        

        
    def convert_ntp_to_datetime(self, ntp_timestamp):
        if ntp_timestamp>0:
            ntp_seconds, ntp_fraction = divmod(ntp_timestamp, 2**32)

            # Calculate the seconds and microseconds
            self.tv_sec = ntp_seconds - 2208988800  # Subtract the NTP epoch offset
            self.tv_usec = (ntp_fraction * 1000000) // 2**32
        
    

    def on_new_manager_callback(self, rtspsrc, manager):
        sinkpad = manager.get_request_pad("recv_rtcp_sink_0")
        session = manager.emit("get-internal-session", 0)
        session.connect_after("on-receiving-rtcp", self.on_receiving_rtcp_callback)

    def on_receiving_rtcp_callback(self,session, buffer: Gst.Buffer):
        rtcp_buffer = GstRtp.RTCPBuffer()
        res = GstRtp.RTCPBuffer.map(buffer, Gst.MapFlags.READ, rtcp_buffer)
        rtcp_packet = GstRtp.RTCPPacket()
        new_packet = rtcp_buffer.get_first_packet(rtcp_packet)

        while True:
            if rtcp_packet.get_type() == GstRtp.RTCPType.SR:
                si = rtcp_packet.sr_get_sender_info()
                self.ntp_time = si[1]
                self.rtp_time = si[2]
            if rtcp_packet.move_to_next() == False:
                break

    def calculate_timestamp(self, pad, info):
        res, rtpBuff = GstRtp.RTPBuffer.map(info.get_buffer(), Gst.MapFlags.READ)
        self.convert_ntp_to_datetime(self.ntp_time)
        rtp_diff = float(rtpBuff.get_timestamp() - self.rtp_time) / 90000.0
        timestamp = float(self.tv_sec) + float(self.tv_usec) / 1000000.0 + rtp_diff
        
        
        marker_bit = rtpBuff.get_marker()

        # In case multiple RTP packets arriving with same timestamp for single video frame, for the last frame the marker
        # bit is set to True to indicate complete video frame is recieved
        if marker_bit:
            print(f"timestamp: {datetime.datetime.fromtimestamp(timestamp)}, NTP in SR: {self.ntp_time}, RTP in SR: {self.rtp_time}, time in RTP header: {rtpBuff.get_timestamp()}, marker bit:{marker_bit}") 
            self.timestamp = str(datetime.datetime.fromtimestamp(timestamp).isoformat())
        else:
            print("\n")

        return Gst.PadProbeReturn.OK


rtsp_url = "rtsp://metafusion:meta54321@192.168.3.168:554/onvif/videoStreamId=1"
# rtsp_url = "rtsp://192.168.3.165:554/onvif/videoStreamId=1"
reader = GstreamerVideoCapture(rtsp_url)

reader.run()
