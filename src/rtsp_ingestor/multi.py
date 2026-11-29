"""Multi-camera supervisor: runs one isolated ``rtsp-ingestor`` process per camera."""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import yaml

from .core.exceptions import ConfigError

log = logging.getLogger(__name__)


def load_camera_specs(path: str | Path) -> list[dict[str, Any]]:
    p = Path(path)
    if not p.is_file():
        raise ConfigError(f"multi-camera config not found: {p}")
    data = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
    cams = data.get("cameras")
    if not isinstance(cams, list) or not cams:
        raise ConfigError(f"{p} must define a non-empty 'cameras' list")
    return cams


def build_worker_cmd(cam: dict[str, Any], base_config: str, duration: float | None = None) -> list[str]:
    name = cam.get("name")
    if not name:
        raise ConfigError("every entry in cameras must specify 'name'")
    cmd = [sys.executable, "-m", "rtsp_ingestor.main", "run", "--config", cam.get("config", base_config)]
    cmd.extend(["--set", f"camera.name={name}"])
    if cam.get("rtsp_url"):
        cmd.extend(["--set", f"camera.rtsp_url={cam['rtsp_url']}"])
    if cam.get("output_dir"):
        cmd.extend(["--output", str(cam["output_dir"])])
    else:
        cmd.extend(["--output", f"output/{name}"])
    if cam.get("port"):
        cmd.extend(["--port", str(cam["port"])])
    if duration is not None:
        cmd.extend(["--duration", str(duration)])
    return cmd


def _worker_env(cam: dict[str, Any]) -> dict[str, str]:
    env = os.environ.copy()
    if cam.get("rtsp_url_env") and cam["rtsp_url_env"] in env:
        env["RTSP_URL"] = env[cam["rtsp_url_env"]]
    return env


def run_supervisor(
    cameras_path: str | Path,
    base_config: str = "config/config.yaml",
    duration: float | None = None,
) -> int:
    cams = load_camera_specs(cameras_path)
    procs: dict[str, tuple[dict[str, Any], subprocess.Popen[bytes]]] = {}
    stopping = False

    def _stop(_sig: int, _frame: Any) -> None:
        nonlocal stopping
        stopping = True

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, _stop)
        except (OSError, ValueError):
            pass

    for cam in cams:
        name = cam["name"]
        cmd = build_worker_cmd(cam, base_config, duration)
        log.info("Starting worker %s: %s", name, " ".join(cmd))
        procs[name] = (cam, subprocess.Popen(cmd, env=_worker_env(cam)))

    try:
        while not stopping:
            alive = 0
            for name, (cam, proc) in list(procs.items()):
                rc = proc.poll()
                if rc is None:
                    alive += 1
                elif rc != 0 and not stopping and duration is None:
                    log.warning("Worker %s exited with %d; restarting in 2s", name, rc)
                    time.sleep(2.0)
                    cmd = build_worker_cmd(cam, base_config, duration)
                    procs[name] = (cam, subprocess.Popen(cmd, env=_worker_env(cam)))
                    alive += 1
            if alive == 0:
                break
            time.sleep(0.5)
    finally:
        for name, (_, proc) in procs.items():
            if proc.poll() is None:
                log.info("Stopping worker %s", name)
                proc.terminate()
        for _, (_, proc) in procs.items():
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
    return 0
