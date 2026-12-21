"""카메라 수신용 PTS 변환, 압축 원본 링버퍼, GStreamer 스트림, 추론 간격 제어."""

import logging
import math
import os
import re
import shutil
import subprocess
import threading
import time
from collections import deque
from pathlib import Path

import cv2
import numpy as np

logger = logging.getLogger("CCTV_SYSTEM")
WATCHDOG_TIMEOUT = 30.0


_SHOWINFO_FILTER = None


# showinfo 한 줄: "n: 12 pts: 21756738558 pts_time:241742 ...". pts_time 글자는 유효숫자 6자리로만 찍혀, 프로그램을 켠 지
# 1만 초(2.8시간)가 넘으면 0.1초, 10만 초(27.8시간)가 넘으면 1초 단위로 뭉개집니다(같은 초의 프레임 시각이 모두 같아져
# 레이더·차량 상자·원본 사진의 시각 맞춤이 어긋남). 그래서 시각은 정수 pts × 시간 단위로 계산합니다.
# 시간 단위는 showinfo가 처음에 한 번 찍는 "config in time_base: 1/90000" 줄에서 읽습니다.
SHOWINFO_TIME_BASE_RE = re.compile(r"Parsed_showinfo.*?config in time_base:\s*(\d+)/(\d+)")


def showinfo_time_base(line):
    """showinfo의 시간 단위 줄이면 그 값(초, 예 1/90000), 아니면 None."""
    m = SHOWINFO_TIME_BASE_RE.search(line)
    return int(m.group(1)) / float(m.group(2)) if m and int(m.group(2)) else None


def showinfo_seconds(pts, pts_time, time_base):
    """showinfo 프레임 줄의 시각(초): 정수 pts × 시간 단위. 시간 단위 줄을 못 읽었으면 pts_time 글자를 그대로 씁니다."""
    return int(pts) * time_base if time_base else float(pts_time)


def showinfo_filter():
    """PTS를 얻는 showinfo 필터. 기본값은 프레임마다 모든 픽셀의 체크섬·평균·표준편차를 계산해
    1080p 10fps에서 ffmpeg 하나에 CPU 17%를 더 씁니다(2026-10-20 146: 39% → 23%). checksum 옵션(FFmpeg 4.4+)이 있으면 끕니다."""
    global _SHOWINFO_FILTER
    if _SHOWINFO_FILTER is None:
        try:
            out = subprocess.run(["ffmpeg", "-hide_banner", "-h", "filter=showinfo"],
                                 capture_output=True, text=True, timeout=10).stdout
            _SHOWINFO_FILTER = "showinfo=checksum=0" if re.search(r"^\s*checksum\b", out, re.M) else "showinfo"
        except Exception:
            _SHOWINFO_FILTER = "showinfo"
        logger.info(f"[DECODE] PTS 필터: {_SHOWINFO_FILTER}")
    return _SHOWINFO_FILTER


class PacketRing:
    """카메라 1대의 원본 H.264/HEVC 세그먼트 링버퍼.
    FFmpeg와 GStreamer 모두 디코딩 전의 압축 영상을 보관하고 수신 프레임과 같은 PTS로 목록을 기록합니다."""
    LIST_NAME = "list.csv"

    def __init__(self, cam_key, cfg):
        self.ring_sec = max(4.0, float(cfg["ring_sec"]))
        # -c copy는 키프레임에서만 잘리므로 세그먼트는 최소 1초(실제로는 GOP 길이)입니다.
        # 개수를 ring_sec+2로 두면 보존 시간이 ring_sec 이상으로 보장됩니다.
        self.wrap = int(math.ceil(self.ring_sec)) + 2
        safe_key = re.sub(r"[^0-9A-Za-z_.-]", "_", str(cam_key))
        self.root = Path(cfg["ring_dir"]) / safe_key
        self.gen = 0

    def new_generation(self):
        """재접속하면 PTS 기준이 달라지므로 연결마다 디렉터리를 새로 씁니다."""
        self.gen += 1
        self.root.mkdir(parents=True, exist_ok=True)
        self._cleanup()
        # 설정 변경으로 같은 카메라의 수신기가 새로 만들어져도 추출을 기다리는 이전 세대를 보존합니다.
        gen_dir = self.root / f"{os.getpid()}_{time.monotonic_ns()}_{self.gen:04d}"
        gen_dir.mkdir()
        return gen_dir

    def _cleanup(self):
        """마지막 기록 후 ring_sec*3이 지난 이전 실행 디렉터리를 지웁니다(추출 대기 중인 요청 보호)."""
        now = time.time()
        for child in self.root.iterdir():
            if not child.is_dir():
                continue
            try:
                last = max([child.stat().st_mtime] + [f.stat().st_mtime for f in child.iterdir()])
            except OSError:
                continue
            if now - last > self.ring_sec * 3:
                shutil.rmtree(child, ignore_errors=True)

    def segment_args(self, gen_dir):
        # list_size를 wrap-1로 두어 지금 덮어쓰는 중인 파일이 목록에 남지 않게 합니다.
        # muxdelay/muxpreload 0: mpegts 기본 지연(1.4초) 없이 라이브 showinfo PTS와 같은 값을 씁니다.
        return ["-map", "0:v:0", "-an", "-c", "copy",
                "-f", "segment", "-segment_time", "1", "-segment_format", "mpegts",
                "-muxdelay", "0", "-muxpreload", "0", "-reset_timestamps", "0",
                "-segment_wrap", str(self.wrap),
                "-segment_list", str(gen_dir / self.LIST_NAME), "-segment_list_type", "csv",
                "-segment_list_size", str(self.wrap - 1),
                str(gen_dir / "seg_%03d.ts")]

    @staticmethod
    def read_list(gen_dir):
        """[(파일명, 시작 PTS, 끝 PTS)] 시작 순. ffmpeg가 목록을 다시 쓰는 중이면 빈 목록일 수 있습니다."""
        try:
            text = (Path(gen_dir) / PacketRing.LIST_NAME).read_text(encoding="utf-8")
        except OSError:
            return []
        entries = []
        for line in text.splitlines():
            parts = line.strip().split(",")
            if len(parts) != 3:
                continue
            try:
                entries.append((parts[0], float(parts[1]), float(parts[2])))
            except ValueError:
                continue
        return sorted(entries, key=lambda e: e[1])

    @staticmethod
    def segments_for(gen_dir, t0, t1):
        return [e for e in PacketRing.read_list(gen_dir) if e[2] > t0 and e[1] <= t1]

    @staticmethod
    def copy_segments(gen_dir, segs, tmp):
        """원본 조각을 이어 쓰고 복사 중 덮어쓴 것으로 의심되는 파일 이름을 돌려줍니다.
        최초 저장과 재현 구간 확장의 교체 조건은 호출자가 각각 결정합니다.
        """
        with open(tmp, "wb") as dst:
            for name, _, _ in segs:
                with open(gen_dir / name, "rb") as src:
                    shutil.copyfileobj(src, dst)
        listed = {(name, start) for name, start, _ in PacketRing.read_list(gen_dir)}
        return [name for name, start, _ in segs if (name, start) not in listed]


MPEGTS_PTS_WRAP_SEC = 2 ** 33 / 90000.0  # mpegts 시각(33비트, 90kHz)이 한 바퀴 도는 시간: 약 95443.7초(26.5시간)


_GST_INIT_LOCK = threading.Lock()
_GST = None


def get_gst():
    """FFmpeg 정상 수신 중에는 GStreamer를 불러오지 않습니다."""
    global _GST
    with _GST_INIT_LOCK:
        if _GST is None:
            # RTSP는 카메라에 직접 접속합니다. 일부 단말기에서 libproxy 자동 탐색 중
            # 네이티브 모듈이 비정상 종료되므로 명시적인 GIO 설정이 없을 때만 끕니다.
            os.environ.setdefault("GIO_USE_PROXY_RESOLVER", "dummy")
            import gi
            gi.require_version("Gst", "1.0")
            from gi.repository import Gst
            Gst.init(None)
            _GST = Gst
    return _GST


def gst_decoder(codec, use_hw):
    """카메라와 원본 파일에 같은 디코더를 씁니다. GPU가 안 되면 독립적인 CPU 디코더부터 찾습니다."""
    Gst = get_gst()
    if codec not in ("h264", "h265"):
        raise ValueError(f"지원하지 않는 영상 코덱: {codec}")
    if use_hw:
        choices = [f"va{codec}dec", f"vaapi{codec}dec"]
    else:
        choices = ["libde265dec" if codec == "h265" else "openh264dec", f"avdec_{codec}"]
    return next((name for name in choices if Gst.ElementFactory.find(name)), None)


class GstPacketStream:
    """RTSP의 영상 트랙 하나를 원본 보관과 추론으로 나눕니다. FFmpeg와 ffprobe를 실행하지 않습니다."""

    def __init__(self, reader, use_hw):
        self.reader = reader
        self.use_hw = use_hw
        self.mode = "gstreamer_vaapi_pipe" if use_hw else "gstreamer_cpu_pipe"
        self.sink = self.parser = self.error = None
        self.codec = self.decoder = None
        self.ring_dir = None
        self.starts = {}
        self.closed = deque(maxlen=reader.packet_ring.wrap - 1 if reader.packet_ring else 1)
        self.last_pts = None

    def _location(self, mux, number, sample):
        # 첫 압축 프레임의 PTS가 디코더와 같은 기준입니다. TS 먹서의 시각 오프셋은 쓰지 않습니다.
        Gst = get_gst()
        path = self.ring_dir / f"gst_{self.codec}_{number:09d}.ts"
        buf = sample.get_buffer()
        if buf.pts == Gst.CLOCK_TIME_NONE:
            self.error = "원본 세그먼트의 시작 PTS가 없습니다."
        else:
            self.starts[path.name] = buf.pts / Gst.SECOND
        return str(path)

    def _closed_segment(self, message):
        Gst = get_gst()
        name = Path(message.get_string("location")).name
        start = self.starts.pop(name)
        end = message.get_value("running-time") / Gst.SECOND
        if self.closed:
            last, prev, _ = self.closed[-1]
            if start <= prev:
                raise ValueError("GStreamer 원본 구간의 PTS가 역행했습니다.")
            self.closed[-1] = (last, prev, start)
        self.closed.append((name, start, max(end, start)))
        tmp = self.ring_dir / ".list.tmp"
        tmp.write_text("".join(f"{n},{t0:.9f},{t1:.9f}\n" for n, t0, t1 in self.closed), encoding="utf-8")
        tmp.replace(self.ring_dir / PacketRing.LIST_NAME)

    def _on_pad(self, src, pad, pipeline):
        """rtspsrc가 알려준 RTP 형식을 사용합니다. 주소는 파이프라인 문자열에 넣지 않습니다."""
        Gst = get_gst()
        try:
            caps = pad.get_current_caps().get_structure(0)
            if self.codec or caps.get_string("media") != "video":
                return
            self.codec = (caps.get_string("encoding-name") or "").lower()
            self.decoder = gst_decoder(self.codec, self.use_hw)
            if not self.decoder:
                raise RuntimeError(f"{self.mode} {self.codec} 디코더가 없습니다.")
            # PTS를 새로 매기는 videorate 대신 표시용 결과에서만 장수를 제한합니다.
            # 원본은 키프레임부터 독립적으로 풀 수 있도록 매 IDR에 파라미터 세트를 넣습니다.
            # H.264는 RTP 송신기가 슬라이스마다 SPS/PPS를 반복해도 한 프레임으로 묶어서 파서에 넘깁니다.
            caps_filter = "video/x-h264,stream-format=avc,alignment=au ! " if self.codec == "h264" else ""
            desc = (f"rtp{self.codec}depay name=depay ! {caps_filter}{self.codec}parse name=parser config-interval=-1 "
                    f"! video/x-{self.codec},stream-format=byte-stream,alignment=au ! tee name=t "
                    f"t. ! queue ! {self.decoder} ! videoscale "
                    f"! video/x-raw,width=(int)[1,{int(self.reader.source_max_width)}],pixel-aspect-ratio=1/1 "
                    "! videoconvert ! video/x-raw,format=BGR "
                    "! appsink name=frames sync=false max-buffers=2 drop=true wait-on-eos=false ")
            if self.ring_dir:
                desc += (f"t. ! queue ! splitmuxsink name=ring muxer=mpegtsmux max-size-time={Gst.SECOND} "
                         f"max-size-bytes=0 max-files={self.reader.packet_ring.wrap} async-finalize=false")
            branch = Gst.parse_bin_from_description(desc, False)
            branch.add_pad(Gst.GhostPad.new("sink", branch.get_by_name("depay").get_static_pad("sink")))
            if self.ring_dir:
                branch.get_by_name("ring").connect("format-location-full", self._location)
            self.parser = branch.get_by_name("parser")
            pipeline.add(branch)
            if pad.link(branch.get_static_pad("sink")) != Gst.PadLinkReturn.OK:
                raise RuntimeError("RTSP 영상 연결 실패")
            if not branch.sync_state_with_parent():
                raise RuntimeError("GStreamer 영상 분기 시작 실패")
            self.sink = branch.get_by_name("frames")
        except Exception as e:
            self.error = str(e)

    def _messages(self, bus, timeout=0):
        Gst = get_gst()
        msg = bus.timed_pop(timeout)
        while msg:
            if msg.type == Gst.MessageType.ERROR:
                raise RuntimeError(msg.parse_error()[0].message)
            if msg.type == Gst.MessageType.EOS:
                return False
            if msg.type == Gst.MessageType.ELEMENT:
                fields = msg.get_structure()
                if fields and fields.get_name() == "splitmuxsink-fragment-closed":
                    self._closed_segment(fields)
            msg = bus.pop()
        return True

    def frames(self):
        Gst = get_gst()
        reader = self.reader
        cfg = reader.decode_cfg
        pipeline = Gst.Pipeline.new(None)
        src = Gst.ElementFactory.make("rtspsrc", None)
        if not src:
            raise RuntimeError("GStreamer rtspsrc 플러그인이 없습니다.")
        src.set_property("location", reader.url)
        Gst.util_set_object_arg(src, "protocols", str(cfg["gstreamer_protocols"] or "tcp"))
        src.set_property("latency", int(cfg["gstreamer_latency_ms"]))
        src.set_property("tcp-timeout", 3000000)
        src.set_property("drop-on-latency", False)
        if reader.packet_ring:
            self.ring_dir = reader.packet_ring.new_generation()
        pipeline.add(src)
        handle = src.connect("pad-added", self._on_pad, pipeline)
        bus = pipeline.get_bus()
        count = 0
        started = time.monotonic()
        deadline = started + 10.0
        last_slot = info = None
        try:
            if pipeline.set_state(Gst.State.PLAYING) == Gst.StateChangeReturn.FAILURE:
                raise RuntimeError("GStreamer 재생 시작 실패")
            while reader.running:
                if self.error:
                    raise RuntimeError(self.error)
                if not self._messages(bus, 0 if self.sink else 50 * Gst.MSECOND):
                    raise RuntimeError("GStreamer 스트림 종료")
                if time.monotonic() > deadline:
                    raise TimeoutError("GStreamer 프레임 수신 시간 초과")
                if not self.sink:
                    continue
                sample = self.sink.emit("try-pull-sample", 200 * Gst.MSECOND)
                if sample is None:
                    continue
                buf = sample.get_buffer()
                if buf.pts == Gst.CLOCK_TIME_NONE:
                    continue
                pts = buf.pts / Gst.SECOND
                if reader.max_fps:
                    slot = int(pts * reader.max_fps)
                    if slot == last_slot:
                        continue
                    last_slot = slot
                if info is None:
                    caps = self.parser.get_static_pad("src").get_current_caps().get_structure(0)
                    info = (caps.get_value("width"), caps.get_value("height"), self.codec)
                    if not info[0] or not info[1]:
                        raise ValueError("원본 영상 해상도를 확인할 수 없습니다.")
                    logger.info(f"[CAM:{reader.ip}] GStreamer 독립 수신 decoder={self.decoder} codec={self.codec}")
                raw = sample.get_caps().get_structure(0)
                w, h = raw.get_value("width"), raw.get_value("height")
                data = buf.extract_dup(0, buf.get_size())
                frame = np.ndarray((h, w, 3), dtype=np.uint8, buffer=data, strides=((w * 3 + 3) & ~3, 3, 1))
                target = reader._scaled_output_shape(*info[:2])
                if (w, h) != target:
                    frame = cv2.resize(frame, target, interpolation=cv2.INTER_AREA)
                self.last_pts = pts
                deadline = time.monotonic() + WATCHDOG_TIMEOUT
                count += 1
                yield frame, pts, None, self.mode, info, self.ring_dir
        finally:
            # 마지막 조각도 닫고 목록에 싣습니다. 고장 난 스트림을 무한정 기다리지는 않습니다.
            try:
                if count and self.ring_dir and pipeline.send_event(Gst.Event.new_eos()):
                    until = time.monotonic() + 1.0
                    while time.monotonic() < until and self._messages(bus, 50 * Gst.MSECOND):
                        pass
            except Exception as e:
                logger.warning(f"[CAM:{reader.ip}] GStreamer 마지막 원본 정리 실패: {reader._short_external_output(e)}")
            src.disconnect(handle)
            pipeline.set_state(Gst.State.NULL)
            logger.info(f"[CAM:{reader.ip}] {self.mode} 종료 {time.monotonic()-started:.1f}초 동안 {count}장 수신")


class FramePacer:
    """AI 처리 간격 맞추기(초당 target_fps번 이하, CameraWorker).

    직전 처리 뒤 1/target_fps초가 안 돼 도착한 프레임을 버리면, 도착 간격이 조금만 흔들려도 10장 중 3~4장이
    버려집니다. 그래서 버리지 않고 처리할 시각까지 기다렸다가 그때의 최신 프레임을 처리합니다.
    늦게 온 만큼은 다음 한 번에서만 당겨 써서 평균은 target_fps를 넘지 않습니다."""

    def __init__(self):
        self.next_due = None

    def delay(self, now):
        """지금 처리하려면 기다려야 할 초(0이면 바로 처리)."""
        return 0.0 if self.next_due is None else max(0.0, self.next_due - now)

    def processed(self, now, interval):
        """처리를 시작했다고 기록합니다. 다음 처리 시각 = max(예정 시각, 지금 - 간격) + 간격."""
        start = now if self.next_due is None else max(self.next_due, now - interval)
        self.next_due = start + interval
