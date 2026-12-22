import heapq
import json
import math
import multiprocessing
import os
import signal
import tempfile
import time
import unittest
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from agent_collaboration.sched.lanes import (
    DEFAULT_CAPACITIES, LaneScheduler, SchedulerMode, WarmThenFanOutGroup,
)
from agent_collaboration.sched.leases import ExclusivePathLease, apfs_cow_snapshot
from agent_collaboration.sched.mcs_queue import MCSQueue, aged_key, has_capacity
from agent_collaboration.sched.probes import PosixResourceProbe, Resources


def hold(root, ready):
    with MCSQueue(root, "test").acquire("first"), ExclusivePathLease(root, [root / "src"]):
        ready.set()
        time.sleep(15)


class QueueTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.pool = ThreadPoolExecutor(5)
        self.addCleanup(self.pool.shutdown)

    def queued(self, queue, job):
        end = time.monotonic() + 3
        while time.monotonic() < end:
            if job in queue.positions():
                return
            time.sleep(.005)
        self.fail(job)

    def test_kill_and_fifo(self):
        ctx = multiprocessing.get_context("spawn")
        ready = ctx.Event()
        child = ctx.Process(target=hold, args=(self.root, ready))
        child.start()
        self.addCleanup(child.join, 3)
        self.addCleanup(child.terminate)
        self.assertTrue(ready.wait(5))
        queue = MCSQueue(self.root, "test")
        result = []

        def run(job):
            with queue.acquire(job, timeout=6):
                with ExclusivePathLease(self.root, [self.root / "src/a"], timeout=1):
                    result.append(job)

        futures = []
        for job in ("a", "b", "c"):
            futures.append(self.pool.submit(run, job))
            self.queued(queue, job)
        with self.assertRaises(TimeoutError), ExclusivePathLease(
                self.root, [self.root / "src/a"], timeout=0):
            pass
        self.assertFalse(result)
        os.kill(child.pid, signal.SIGKILL)
        child.join(3)
        self.assertEqual(child.exitcode, -signal.SIGKILL)
        for future in futures:
            future.result(7)
        self.assertEqual(result, ["a", "b", "c"])
        self.assertFalse(queue.positions())

    def test_aging(self):
        queue = MCSQueue(self.root, "age", aging_seconds=.05)
        result = []

        def run(job, priority):
            with queue.acquire(job, priority=priority, timeout=4):
                result.append(job)

        with queue.acquire("head"):
            old = self.pool.submit(run, "old", 0)
            self.queued(queue, "old")
            time.sleep(.12)
            new = self.pool.submit(run, "new", 1)
            self.queued(queue, "new")
            high = self.pool.submit(run, "urgent", 30)
            self.queued(queue, "urgent")
        for future in (old, new, high):
            future.result(5)
        self.assertEqual(result, ["urgent", "old", "new"])

    def test_shrink_cap_and_reservation(self):
        queue = MCSQueue(self.root, "test", capacity=3, per_session_cap=1)
        first = queue.acquire("first", "a")
        first.__enter__()
        try:
            with self.assertRaises(TimeoutError), queue.acquire("second", "a", timeout=.02):
                pass
            high = queue.acquire("third", "b")
            self.assertEqual(high.__enter__(), 1)
        finally:
            first.__exit__(None, None, None)
        try:
            queue.capacity = 1
            with self.assertRaises(TimeoutError), queue.acquire("fourth", "a", timeout=.03):
                pass
        finally:
            high.__exit__(None, None, None)
        scheduler = LaneScheduler(self.root, global_limit=2, mode="lanes")
        with scheduler.acquire("local_light", "a", "a"):
            with self.assertRaises(TimeoutError), scheduler.acquire("gpu_remote", "b", "b", timeout=0):
                pass
            with scheduler.acquire("interactive", "c", "c", timeout=0):
                pass

    def test_paths_and_snapshot(self):
        path = self.root / "src"
        path.mkdir()
        (path / "a").write_text("original")
        alias = self.root / "alias"
        alias.symlink_to(path)

        def attempt(target):
            with ExclusivePathLease(self.root, [target], timeout=.03):
                return True

        with ExclusivePathLease(self.root, [path / "a", alias / "a"]):
            for target in (path, alias / "a", path / "a/b"):
                with self.assertRaises(TimeoutError):
                    self.pool.submit(attempt, target).result(2)
            self.assertTrue(self.pool.submit(attempt, path / "b").result(2))
        copy = apfs_cow_snapshot(path, self.root / "copy")
        (copy / "a").write_text("copy")
        self.assertEqual((path / "a").read_text(), "original")

    def test_probe_policy_and_warm(self):
        self.assertIsInstance(PosixResourceProbe().sample(), Resources)
        info = self.root / "meminfo"
        info.write_text("MemTotal: 100 kB\nMemAvailable: 10 kB\nSwapTotal: 12 kB\nSwapFree: 2 kB")
        scheduler = LaneScheduler(self.root, probe=PosixResourceProbe(self.root, info))
        with patch("sys.platform", "linux"):
            self.assertEqual(scheduler.capacity("cloud_ro"), 6)
            self.assertEqual(scheduler.capacity("local_heavy"), 2)
            scheduler.report_429(10)
            self.assertEqual(scheduler.capacity("cloud_ro"), 0)
        group = WarmThenFanOutGroup(self.root, "cache")
        with self.assertRaises(RuntimeError), group.acquire("failed"):
            raise RuntimeError()
        with group.acquire("first") as warm:
            self.assertTrue(warm)
        with group.acquire("next") as warm:
            self.assertFalse(warm)

    def test_scheduler_modes_and_macos_warning(self):
        def sysctl(name, kind):
            return kind(2) if name == "kern.memorystatus_vm_pressure_level" else kind()

        with patch.dict(os.environ), patch("sys.platform", "darwin"), patch(
                "agent_collaboration.sched.probes._sysctl", side_effect=sysctl):
            os.environ.pop("AGENTLANE_SCHED", None)
            self.assertIs(SchedulerMode.from_env(), SchedulerMode.LANES)
            scheduler = LaneScheduler(self.root)
            self.assertEqual(scheduler.probe.sample().pressure, "warning")
            self.assertEqual(scheduler.capacity("cloud_ro"), 6)
            self.assertEqual(scheduler.capacity("local_heavy"), 2)
            with scheduler.acquire("local_heavy", "build", "a", timeout=0), \
                    scheduler.acquire("cloud_ro", "review", "b", timeout=0) as slot:
                self.assertEqual(slot, 0)
            for mode in SchedulerMode:
                os.environ["AGENTLANE_SCHED"] = mode.value
                self.assertIs(SchedulerMode.from_env(), mode)

    def test_macos_and_linux_local_heavy_capacity_policy(self):
        gb = 1024 ** 3

        class FixedProbe:
            def __init__(self, stats):
                self.stats = stats

            def sample(self):
                return self.stats

        def cap_for(platform, stats, env=None):
            sched = LaneScheduler(self.root, probe=FixedProbe(stats))
            with patch.dict(os.environ, env or {}, clear=False), patch("sys.platform", platform):
                if not env or "AGENTLANE_LOCAL_HEAVY_CAP" not in env:
                    os.environ.pop("AGENTLANE_LOCAL_HEAVY_CAP", None)
                return sched.capacity("local_heavy")

        self.assertEqual(cap_for("darwin", Resources("warning", 10 * gb, 16 * gb, 50 * gb)), 2)
        self.assertEqual(cap_for("darwin", Resources("normal", 10 * gb, 16 * gb, 50 * gb)), 3)
        self.assertEqual(cap_for("darwin", Resources("critical", 2 * gb, 16 * gb, 50 * gb)), 1)
        self.assertEqual(cap_for("darwin", Resources("normal", 2 * gb, 16 * gb, 4 * gb)), 1)
        self.assertEqual(cap_for("darwin", Resources("normal", 24 * gb, 16 * gb, 50 * gb)), 1)
        self.assertEqual(cap_for("linux", Resources("normal", 4 * gb, 16 * gb, 50 * gb)), 1)
        self.assertEqual(cap_for("darwin", Resources("normal", 10 * gb, 16 * gb, 50 * gb),
                                 {"AGENTLANE_LOCAL_HEAVY_CAP": "4"}), 4)
        self.assertEqual(cap_for("darwin", Resources("warning", 10 * gb, 16 * gb, 50 * gb),
                                 {"AGENTLANE_LOCAL_HEAVY_CAP": "4"}), 2)
        self.assertEqual(cap_for("darwin", Resources("critical", 2 * gb, 16 * gb, 50 * gb),
                                 {"AGENTLANE_LOCAL_HEAVY_CAP": "4"}), 1)
        self.assertEqual(cap_for("darwin", Resources("normal", 2 * gb, 16 * gb, 50 * gb),
                                 {"AGENTLANE_LOCAL_HEAVY_CAP": "1"}), 1)
        for bad in ("0", "-2", "abc"):
            with self.assertRaises(ValueError):
                cap_for("darwin", Resources("normal", 2 * gb, 16 * gb, 50 * gb),
                        {"AGENTLANE_LOCAL_HEAVY_CAP": bad})


def trace():
    return "golden", 0, [(i * 60 + j, duration, lane) for i in range(10)
                         for j, (duration, lane) in enumerate(
                             [(42, "local_heavy")] * 3 + [(16, "cloud_ro")] * 7
                             + [(8, "local_light"), (30, "gpu_remote"), (3, "interactive")])]


def simulate(rows, flat):
    events = [(arrival, 1, i) for i, (arrival, _, _) in enumerate(rows)]
    heapq.heapify(events)
    limits = {"flat": 5} if flat else DEFAULT_CAPACITIES
    active = dict.fromkeys(limits, 0)
    queues = {key: [] for key in limits}
    waits = defaultdict(list)
    while events:
        now, arriving, i = heapq.heappop(events)
        group = "flat" if flat else rows[i][2]
        if arriving:
            heapq.heappush(queues[group], (aged_key(int(now * 1e9), 0, 30_000_000_000), i))
        else:
            active[group] -= 1
        while True:
            free = [(q[0], k) for k, q in queues.items() if q and has_capacity(
                k, active[k], limits[k], sum(active.values()), 5 if flat else 10,
                active.get("interactive", 0), reserve=not flat)]
            if not free:
                break
            _, lane = min(free)
            _, index = heapq.heappop(queues[lane])
            arrival, duration, category = rows[index]
            waits[category].append(now - arrival)
            active[lane] += 1
            heapq.heappush(events, (now + duration, 0, index))
    return {k: dict(n=len(w), p90=sorted(w)[math.ceil(.9 * len(w)) - 1], maximum=max(w))
            for k, w in waits.items()}


class SimulationTests(unittest.TestCase):
    def test_waits(self):
        source, missing, rows = trace()
        old, new = simulate(rows, True), simulate(rows, False)
        print(json.dumps(dict(source=source, missing=missing, rows=len(rows), flat=old, lanes=new)))
        self.assertEqual(sum(v["n"] for v in new.values()), len(rows))
        self.assertLessEqual(new["cloud_ro"]["p90"], 20)
        self.assertLessEqual(new["cloud_ro"]["maximum"], 180)
        self.assertLessEqual(new["local_heavy"]["p90"], 1.1 * old["local_heavy"]["p90"])
