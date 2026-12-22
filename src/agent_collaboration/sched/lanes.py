import hashlib
import os
import sys
import time
from contextlib import contextmanager
from enum import Enum
from pathlib import Path

from ..core.storage import atomic_write, locked
from .mcs_queue import MCSQueue
from .probes import PosixResourceProbe


DEFAULT_CAPACITIES = dict(interactive=1, cloud_ro=6, local_heavy=3, local_light=2, gpu_remote=2)


class SchedulerMode(str, Enum):
    LEGACY = "legacy"
    SHADOW = "shadow"
    LANES = "lanes"

    @classmethod
    def from_env(cls):
        return cls(os.environ.get("AGENTLANE_SCHED", "lanes"))


class LaneScheduler:
    def __init__(self, runtime_root, *, probe=None, global_limit=10, per_session_cap=None,
                 mode=None):
        self.root = Path(runtime_root)
        self.probe = probe or PosixResourceProbe(self.root)
        self.global_limit = global_limit
        self.per_session_cap = per_session_cap
        self.mode = SchedulerMode.from_env() if mode is None else SchedulerMode(mode)
        self.backoff = self.root / "lanes" / ".retry_after"

    def report_429(self, retry_after):
        with locked(self.backoff.with_suffix(".lock")):
            until = max(self._retry_time(), time.time() + retry_after)
            atomic_write(self.backoff, str(until).encode())

    def _retry_time(self):
        try:
            return float(self.backoff.read_bytes())
        except FileNotFoundError:
            return 0

    def _local_heavy_ceiling(self):
        raw = os.environ.get("AGENTLANE_LOCAL_HEAVY_CAP")
        if raw is None or not raw.strip():
            return DEFAULT_CAPACITIES["local_heavy"]
        try:
            cap = int(raw.strip())
        except ValueError as exc:
            raise ValueError("Invalid AGENTLANE_LOCAL_HEAVY_CAP") from exc
        if cap < 1:
            raise ValueError("Invalid AGENTLANE_LOCAL_HEAVY_CAP")
        return cap

    def capacity(self, lane):
        if lane not in ("cloud_ro", "local_heavy"):
            return DEFAULT_CAPACITIES[lane]
        stats = self.probe.sample()
        if lane == "cloud_ro":
            if stats.pressure == "critical" or time.time() < self._retry_time():
                return 0
            return DEFAULT_CAPACITIES[lane]
        ceiling = self._local_heavy_ceiling()
        swap = stats.swap_used / (stats.memory or 8 * 1024**3)
        low_disk = stats.disk_free is not None and stats.disk_free < 5 * 1024**3
        if sys.platform == "darwin":
            if stats.pressure == "critical" or low_disk or swap >= 1.5:
                return 1
            if stats.pressure != "normal":
                return min(ceiling, 2)
            return ceiling
        if stats.pressure == "critical" or low_disk or swap >= .25:
            return 1
        if stats.pressure != "normal" or swap >= .08:
            return min(ceiling, 2)
        return ceiling

    def queue(self, lane):
        if lane not in DEFAULT_CAPACITIES:
            raise ValueError(lane)
        return MCSQueue(self.root, lane, capacity=lambda: self.capacity(lane),
                        global_limit=self.global_limit, per_session_cap=self.per_session_cap)

    @contextmanager
    def acquire(self, lane, job_id, session, *, shadow_observer=None, **options):
        queue = self.queue(lane)
        if self.mode is SchedulerMode.SHADOW and shadow_observer:
            shadow_observer(lane, self.capacity(lane), queue.positions())
        if self.mode is not SchedulerMode.LANES:
            queue = MCSQueue(self.root, "legacy", capacity=5)
        with queue.acquire(job_id, session, **options) as slot:
            yield slot


class WarmThenFanOutGroup:
    def __init__(self, runtime_root, cache_key, *, fan_out=6):
        digest = hashlib.sha256(cache_key.encode()).hexdigest()
        self.root = Path(runtime_root) / "warm" / digest
        self.ready = self.root / "ready"
        if fan_out < 1:
            raise ValueError("Invalid fan-out")
        self.queue = MCSQueue(self.root, "review", capacity=fan_out)

    @contextmanager
    def acquire(self, job_id, session="default"):
        # 首单正常退出才标记预热完成，异常或崩溃后由后继重试。
        with locked(self.root / "warm.lock"):
            if not self.ready.exists():
                yield True
                atomic_write(self.ready, b"ready")
                return
        with self.queue.acquire(job_id, session):
            yield False
