"""FastAPI server for ``/healthz``, ``/metrics`` (Prometheus), ``/stream.mjpeg``, and live dashboard."""

from __future__ import annotations

import logging
import queue
import threading
import time
from collections.abc import Iterator
from typing import Any

import cv2
import uvicorn
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, PlainTextResponse, StreamingResponse

from ..core.types import FramePacket, StreamEvent
from ..ingestion.frame_bus import SENTINEL, FrameBus

log = logging.getLogger(__name__)

_DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>RTSP Ingestor — Live Dashboard</title>
<style>
  :root { color-scheme: dark; font-family: system-ui, -apple-system, sans-serif; }
  body { margin: 0; padding: 20px; background: #0f172a; color: #e2e8f0; }
  h1 { margin: 0 0 12px; font-size: 1.35rem; display: flex; align-items: center; gap: 10px; }
  .badge { padding: 3px 10px; border-radius: 999px; font-size: .78rem; font-weight: 600; }
  .ok { background: #14532d; color: #86efac; }
  .bad { background: #7f1d1d; color: #fca5a5; }
  .grid { display: grid; grid-template-columns: 1.1fr 1fr; gap: 16px; }
  .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 14px; }
  .kpis { display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; margin-bottom: 14px; }
  .kpi { background: #0f172a; border-radius: 8px; padding: 10px; }
  .kpi .lbl { font-size: .72rem; color: #94a3b8; text-transform: uppercase; }
  .kpi .val { font-size: 1.2rem; font-weight: 700; margin-top: 4px; }
  img.feed { width: 100%; border-radius: 8px; background: #020617; display: block; }
  table { width: 100%; border-collapse: collapse; font-size: .85rem; }
  th, td { text-align: left; padding: 6px 8px; border-bottom: 1px solid #334155; }
  th { color: #94a3b8; font-weight: 600; }
  .links { margin-bottom: 14px; font-size: .85rem; }
  .links a { color: #38bdf8; margin-right: 14px; text-decoration: none; }
</style>
</head>
<body>
  <h1>RTSP Video Ingestor <span id="status" class="badge bad">connecting</span></h1>
  <div class="links">
    <a href="/healthz" target="_blank">/healthz</a>
    <a href="/metrics" target="_blank">/metrics (Prometheus)</a>
    <a href="/api/status" target="_blank">/api/status</a>
  </div>
  <div class="kpis">
    <div class="kpi"><div class="lbl">Decoded / Recorded</div><div class="val" id="k-frames">0 / 0</div></div>
    <div class="kpi"><div class="lbl">Dropped</div><div class="val" id="k-dropped">0</div></div>
    <div class="kpi"><div class="lbl">Effective FPS</div><div class="val" id="k-fps">-</div></div>
    <div class="kpi"><div class="lbl">Bitrate (kbps)</div><div class="val" id="k-kbps">-</div></div>
  </div>
  <div class="grid">
    <div class="card">
      <h3 style="margin-top:0">Live TCP Stream Preview</h3>
      <img class="feed" src="/stream.mjpeg" alt="Live MJPEG stream"/>
    </div>
    <div class="card">
      <h3 style="margin-top:0">Latency (ms)</h3>
      <table><thead><tr><th>Metric</th><th>p50</th><th>p95</th><th>max</th></tr></thead><tbody id="lat-body"></tbody></table>
      <h3 style="margin-top:16px">Outages (<span id="outage-cnt">0</span>)</h3>
      <table><thead><tr><th>ID</th><th>Reason</th><th>Attempts</th><th>Downtime</th></tr></thead><tbody id="out-body"></tbody></table>
    </div>
  </div>
<script>
async function refresh() {
  try {
    const r = await fetch('/api/status');
    const d = await r.json();
    const st = document.getElementById('status');
    const up = d.connected;
    st.textContent = up ? 'TCP CONNECTED' : 'DISCONNECTED';
    st.className = 'badge ' + (up ? 'ok' : 'bad');
    const c = d.metrics.counters || {};
    document.getElementById('k-frames').textContent = (c.frames_decoded || 0) + ' / ' + (c.frames_recorded || 0);
    document.getElementById('k-dropped').textContent = d.frames_dropped ?? 0;
    const inp = (d.profile && d.profile.input) || {};
    document.getElementById('k-fps').textContent = (inp.fps && inp.fps.effective_capture) ?? '-';
    document.getElementById('k-kbps').textContent = (inp.bitrate_kbps && inp.bitrate_kbps.current_window) ?? '-';
    const lm = (d.latency && d.latency.metrics) || {};
    document.getElementById('lat-body').innerHTML = Object.entries(lm).map(([k, v]) =>
      `<tr><td>${k}</td><td>${v.p50 ?? '-'}</td><td>${v.p95 ?? '-'}</td><td>${v.max ?? '-'}</td></tr>`
    ).join('');
    const dt = d.downtime || {};
    document.getElementById('outage-cnt').textContent = dt.outages ?? 0;
    document.getElementById('out-body').innerHTML = (dt.details || []).slice(-5).reverse().map(o =>
      `<tr><td>#${o.outage_id}</td><td>${o.reason}</td><td>${o.attempts}</td><td>${o.downtime_s}s</td></tr>`
    ).join('');
  } catch (e) {}
}
refresh();
setInterval(refresh, 2000);
</script>
</body>
</html>
"""


class _PreviewBuffer:
    """Consumes frames from FrameBus (drop_oldest) and keeps only the latest JPEG."""

    def __init__(self, bus: FrameBus) -> None:
        self._sub = bus.subscribe("web_preview", maxsize=2, policy="drop_oldest")
        self._cond = threading.Condition()
        self._latest: bytes | None = None
        self._seq = 0
        self._thread = threading.Thread(target=self._run, name="web-preview", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while True:
            item = self._sub.queue.get()
            if item is SENTINEL:
                with self._cond:
                    self._cond.notify_all()
                break
            if isinstance(item, StreamEvent) or not isinstance(item, FramePacket):
                continue
            # Drain to newest frame if queued
            while True:
                try:
                    nxt = self._sub.queue.get_nowait()
                    if nxt is SENTINEL:
                        with self._cond:
                            self._cond.notify_all()
                        return
                    if isinstance(nxt, FramePacket):
                        item = nxt
                except queue.Empty:
                    break
            ok, buf = cv2.imencode(".jpg", item.image, [int(cv2.IMWRITE_JPEG_QUALITY), 75])
            if ok:
                with self._cond:
                    self._latest = buf.tobytes()
                    self._seq += 1
                    self._cond.notify_all()

    def iter_mjpeg(self, stop_event: threading.Event) -> Iterator[bytes]:
        last_seq = -1
        while not stop_event.is_set():
            with self._cond:
                if self._seq == last_seq:
                    self._cond.wait(timeout=1.0)
                if self._latest is None or self._seq == last_seq:
                    continue
                jpg = self._latest
                last_seq = self._seq
            yield (
                b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: "
                + str(len(jpg)).encode("ascii")
                + b"\r\n\r\n"
                + jpg
                + b"\r\n"
            )


def format_prometheus(pipeline: Any) -> str:
    """Render current pipeline counters and latency quantiles in Prometheus text format."""
    snap = pipeline.metrics.snapshot()
    counters = snap.get("counters", {})
    connected = 1 if pipeline.capture.connected.is_set() else 0
    dt = pipeline.downtime.summary()
    rec = pipeline.recorder.stats() if pipeline.recorder else {}
    lines = [
        "# HELP rtsp_ingestor_connected Whether the RTSP TCP session is currently active.",
        "# TYPE rtsp_ingestor_connected gauge",
        f"rtsp_ingestor_connected {connected}",
        "# HELP rtsp_ingestor_frames_decoded_total Total decoded video frames.",
        "# TYPE rtsp_ingestor_frames_decoded_total counter",
        f"rtsp_ingestor_frames_decoded_total {counters.get('frames_decoded', 0)}",
        "# HELP rtsp_ingestor_frames_recorded_total Total frames written to MP4 segments.",
        "# TYPE rtsp_ingestor_frames_recorded_total counter",
        f"rtsp_ingestor_frames_recorded_total {rec.get('frames_written', 0)}",
        "# HELP rtsp_ingestor_frames_dropped_total Total frames dropped by the recorder.",
        "# TYPE rtsp_ingestor_frames_dropped_total counter",
        f"rtsp_ingestor_frames_dropped_total {rec.get('frames_dropped', 0)}",
        "# HELP rtsp_ingestor_frames_saved_total Total 5 FPS JPEG frames saved.",
        "# TYPE rtsp_ingestor_frames_saved_total counter",
        f"rtsp_ingestor_frames_saved_total {counters.get('frames_saved', 0)}",
        "# HELP rtsp_ingestor_outages_total Total detected RTSP outages.",
        "# TYPE rtsp_ingestor_outages_total counter",
        f"rtsp_ingestor_outages_total {dt.get('outages', 0)}",
        "# HELP rtsp_ingestor_latency_ms Ingestion latency summary in milliseconds.",
        "# TYPE rtsp_ingestor_latency_ms gauge",
    ]
    lat_metrics = pipeline.latency.summary().get("metrics", {})
    for name, stats in lat_metrics.items():
        for q in ("p50", "p95", "max"):
            val = stats.get(q)
            if val is not None:
                lines.append(f'rtsp_ingestor_latency_ms{{metric="{name}",quantile="{q}"}} {val}')
    return "\n".join(lines) + "\n"


def create_app(pipeline: Any, preview: _PreviewBuffer | None = None) -> FastAPI:
    app = FastAPI(title="RTSP Video Ingestor", version="1.0.0")

    @app.get("/", response_class=HTMLResponse)
    def dashboard() -> str:
        return _DASHBOARD_HTML

    @app.get("/healthz")
    def healthz() -> dict[str, Any]:
        connected = pipeline.capture.connected.is_set()
        in_outage = pipeline.downtime.in_outage
        rec = pipeline.recorder.stats() if pipeline.recorder else {}
        return {
            "status": "outage" if in_outage else ("ok" if connected else "starting"),
            "connected": connected,
            "uptime_s": round(time.time() - pipeline._started_ts, 2),
            "frames_decoded": pipeline.metrics.get("frames_decoded"),
            "frames_dropped": rec.get("frames_dropped", 0),
        }

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics() -> PlainTextResponse:
        return PlainTextResponse(format_prometheus(pipeline), media_type="text/plain; version=0.0.4")

    @app.get("/api/status")
    def api_status() -> dict[str, Any]:
        rec = pipeline.recorder.stats() if pipeline.recorder else {}
        return {
            "connected": pipeline.capture.connected.is_set(),
            "frames_dropped": rec.get("frames_dropped", 0),
            "metrics": pipeline.metrics.snapshot(),
            "profile": pipeline.profiler.snapshot(),
            "latency": pipeline.latency.summary(),
            "downtime": pipeline.downtime.summary(),
        }

    @app.get("/stream.mjpeg")
    def mjpeg() -> StreamingResponse:
        if preview is None:
            return StreamingResponse(iter(()), media_type="multipart/x-mixed-replace; boundary=frame")
        return StreamingResponse(
            preview.iter_mjpeg(pipeline.stop_event),
            media_type="multipart/x-mixed-replace; boundary=frame",
        )

    return app


class TelemetryServer:
    """Runs FastAPI/Uvicorn in a background daemon thread alongside the pipeline."""

    def __init__(self, pipeline: Any, host: str = "127.0.0.1", port: int = 8080) -> None:
        self.preview = _PreviewBuffer(pipeline.bus)
        self.app = create_app(pipeline, self.preview)
        self._server = uvicorn.Server(
            uvicorn.Config(self.app, host=host, port=port, log_level="warning", access_log=False)
        )
        self._thread = threading.Thread(target=self._server.run, name="web-server", daemon=True)

    def start(self) -> None:
        log.info("Starting telemetry & preview server on http://%s:%d",
                 self._server.config.host, self._server.config.port)
        self._thread.start()

    def stop(self) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=5.0)
