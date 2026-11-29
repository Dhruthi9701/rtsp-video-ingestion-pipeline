"""Unit tests for FastAPI /healthz, /metrics, /api/status, and dashboard."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from rtsp_ingestor.core.config import load_config
from rtsp_ingestor.main import Pipeline
from rtsp_ingestor.web.server import create_app


def test_web_endpoints_report_health_metrics_and_dashboard(tmp_path: Path) -> None:
    cfg = load_config(
        overrides={"camera": {"name": "webcam"}, "output": {"root_dir": str(tmp_path)}},
        use_env=False,
        dotenv_path=None,
    )
    cfg.ensure_dirs()
    pipe = Pipeline(cfg)
    pipe.metrics.inc("frames_decoded", 42)
    pipe.latency.record("arrival_to_decode_ms", 0.25)

    client = TestClient(create_app(pipe))
    try:
        r_health = client.get("/healthz")
        assert r_health.status_code == 200
        assert r_health.json()["frames_decoded"] == 42

        r_metrics = client.get("/metrics")
        assert r_metrics.status_code == 200
        assert "rtsp_ingestor_frames_decoded_total 42" in r_metrics.text
        assert 'rtsp_ingestor_latency_ms{metric="arrival_to_decode_ms",quantile="p50"} 0.25' in r_metrics.text

        r_status = client.get("/api/status")
        assert r_status.status_code == 200
        assert r_status.json()["connected"] is False

        r_home = client.get("/")
        assert r_home.status_code == 200
        assert "RTSP Video Ingestor" in r_home.text
    finally:
        pipe.shutdown()
