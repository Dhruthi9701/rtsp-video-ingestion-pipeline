"""Unit tests for age and disk-quota retention cleanup."""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path

from rtsp_ingestor.core.config import RetentionConfig
from rtsp_ingestor.recording.retention import RetentionManager


def test_retention_prunes_by_age_and_ignores_part_files(tmp_path: Path) -> None:
    seg_dir = tmp_path / "segments"
    seg_dir.mkdir()
    old_mp4 = seg_dir / "old.mp4"
    new_mp4 = seg_dir / "new.mp4"
    part = seg_dir / "active.mp4.part"
    for f in (old_mp4, new_mp4, part):
        f.write_bytes(b"x" * 100)

    now = time.time()
    os.utime(old_mp4, (now - 7200, now - 7200))
    os.utime(part, (now - 7200, now - 7200))  # old mtime, but .part must never be deleted

    mgr = RetentionManager(RetentionConfig(enabled=True, max_age_hours=1.0), [seg_dir], threading.Event())
    res = mgr.run_once(now=now)
    assert res["deleted"] == 1
    assert not old_mp4.exists()
    assert new_mp4.exists()
    assert part.exists()


def test_retention_prunes_oldest_first_when_over_quota(tmp_path: Path) -> None:
    d = tmp_path / "frames"
    d.mkdir()
    files = [d / f"f{i}.jpg" for i in range(4)]
    now = time.time()
    for i, f in enumerate(files):
        f.write_bytes(b"0" * 512)
        os.utime(f, (now - (40 - i * 10), now - (40 - i * 10)))

    # 4 * 512 = 2048 bytes; cap at ~1200 bytes -> deletes oldest 2
    cfg = RetentionConfig(enabled=True, max_total_gb=1200 / (1024 ** 3))
    mgr = RetentionManager(cfg, [d], threading.Event())
    res = mgr.run_once(now=now)
    assert res["deleted"] == 2
    assert not files[0].exists() and not files[1].exists()
    assert files[2].exists() and files[3].exists()
