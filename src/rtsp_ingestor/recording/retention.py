"""Disk quota & age-based retention cleanup for recorded segments and frames.

Never touches in-progress ``*.part`` or ``*.tmp`` files, or manifests/reports.
"""

from __future__ import annotations

import logging
import threading
import time
from pathlib import Path
from typing import Any

from ..core.config import RetentionConfig

log = logging.getLogger(__name__)

_MEDIA_SUFFIXES = {".mp4", ".mkv", ".jpg", ".jpeg"}


class RetentionManager(threading.Thread):
    def __init__(
        self,
        cfg: RetentionConfig,
        dirs: list[Path],
        stop_event: threading.Event,
    ) -> None:
        super().__init__(name="retention", daemon=True)
        self.cfg = cfg
        self.dirs = dirs
        self.stop_event = stop_event
        self.deleted_files = 0
        self.freed_bytes = 0

    def run_once(self, now: float | None = None) -> dict[str, Any]:
        """Scan target directories and prune files exceeding age or size limits."""
        if self.cfg.max_age_hours is None and self.cfg.max_total_gb is None:
            return {"deleted": 0, "freed_bytes": 0, "remaining_bytes": 0}
        now = time.time() if now is None else now
        candidates: list[tuple[float, int, Path]] = []
        for root in self.dirs:
            if not root.exists():
                continue
            for p in root.rglob("*"):
                if not p.is_file() or p.suffix.lower() not in _MEDIA_SUFFIXES:
                    continue
                try:
                    st = p.stat()
                except OSError:
                    continue
                candidates.append((st.st_mtime, st.st_size, p))

        # Oldest first
        candidates.sort(key=lambda item: item[0])
        total_bytes = sum(sz for _, sz, _ in candidates)
        deleted_now = 0
        freed_now = 0

        max_age_s = self.cfg.max_age_hours * 3600.0 if self.cfg.max_age_hours else None
        max_bytes = int(self.cfg.max_total_gb * (1024 ** 3)) if self.cfg.max_total_gb else None

        for mtime, sz, path in candidates:
            too_old = max_age_s is not None and (now - mtime) > max_age_s
            over_quota = max_bytes is not None and total_bytes > max_bytes
            if not (too_old or over_quota):
                break
            try:
                path.unlink()
            except OSError:
                continue
            total_bytes -= sz
            deleted_now += 1
            freed_now += sz

        if deleted_now:
            self.deleted_files += deleted_now
            self.freed_bytes += freed_now
            self._prune_empty_dirs()
            log.info("Retention pruned %d file(s), freed %.2f MB", deleted_now, freed_now / 1e6)

        return {"deleted": deleted_now, "freed_bytes": freed_now, "remaining_bytes": total_bytes}

    def _prune_empty_dirs(self) -> None:
        for root in self.dirs:
            if not root.exists():
                continue
            for d in sorted((p for p in root.rglob("*") if p.is_dir()), reverse=True):
                try:
                    d.rmdir()
                except OSError:
                    pass

    def run(self) -> None:
        while not self.stop_event.wait(self.cfg.check_interval_s):
            try:
                self.run_once()
            except Exception:  # noqa: BLE001
                log.exception("Retention sweep failed")
