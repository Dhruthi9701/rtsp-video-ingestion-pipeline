"""Unit tests for multi-camera supervisor config and worker command builder."""

from __future__ import annotations

from pathlib import Path

import pytest

from rtsp_ingestor.core.exceptions import ConfigError
from rtsp_ingestor.multi import _worker_env, build_worker_cmd, load_camera_specs


def test_load_camera_specs_and_build_cmd(tmp_path: Path) -> None:
    p = tmp_path / "cams.yaml"
    p.write_text(
        "cameras:\n"
        "  - name: camA\n"
        "    rtsp_url: rtsp://127.0.0.1:8554/a\n"
        "    port: 8081\n",
        encoding="utf-8",
    )
    specs = load_camera_specs(p)
    assert len(specs) == 1
    cmd = build_worker_cmd(specs[0], base_config="config/config.yaml", duration=30.0)
    assert "--set" in cmd
    assert "camera.name=camA" in cmd
    assert "--port" in cmd and "8081" in cmd
    assert "--duration" in cmd and "30.0" in cmd


def test_load_camera_specs_rejects_empty(tmp_path: Path) -> None:
    p = tmp_path / "empty.yaml"
    p.write_text("cameras: []\n", encoding="utf-8")
    with pytest.raises(ConfigError):
        load_camera_specs(p)


def test_worker_env_maps_rtsp_url_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CAM2_URL", "rtsp://user:pass@host/stream")
    env = _worker_env({"name": "cam2", "rtsp_url_env": "CAM2_URL"})
    assert env["RTSP_URL"] == "rtsp://user:pass@host/stream"
