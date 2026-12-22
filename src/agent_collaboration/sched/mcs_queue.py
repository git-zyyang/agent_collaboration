import fcntl
import hashlib
import json
import os
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from ..core.storage import component, locked


def aged_key(arrival_ns, priority, aging_ns):
    # 同一时刻的有效分数为 priority + (now - arrival) / aging_ns。
    return arrival_ns - priority * aging_ns


def has_capacity(lane, lane_count, capacity, total, global_limit, interactive_active,
                 reserve=True):
    # 降额后高序号槽位仍计入总数，不能仅检查低序号空洞。
    reserved = reserve and lane != "interactive" and not interactive_active
    return lane_count < capacity and (global_limit is None or total < global_limit - int(reserved))


def _create(path, record):
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        payload = json.dumps(record).encode()
        if os.write(fd, payload) != len(payload):
            raise OSError("Short ticket write")
        return fd
    except BaseException:
        os.close(fd)
        path.unlink(missing_ok=True)
        raise


def _live(paths):
    for path in paths:
        with path.open("rb") as stream:
            try:
                fcntl.flock(stream, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                yield path, json.load(stream)
            else:
                # 被 SIGKILL 的进程可能遗留空票。
                path.unlink(missing_ok=True)


def _wait(path, deadline):
    try:
        stream = path.open("rb")
    except FileNotFoundError:
        return

    def block():
        with stream:
            fcntl.flock(stream, fcntl.LOCK_SH)

    if deadline is None:
        block()
        return
    # 有限时等待只在前驱的独立描述符上阻塞，超时后不保留自己的票锁。
    waiter = threading.Thread(target=block, daemon=True)
    waiter.start()
    waiter.join(max(0, deadline - time.monotonic()))
    if waiter.is_alive():
        raise TimeoutError("Queue deadline reached")


class MCSQueue:
    def __init__(self, runtime_root, lane, *, capacity=1, per_session_cap=None,
                 aging_seconds=30, global_limit=None, reserve_interactive=True):
        self.root = Path(runtime_root) / "lanes"
        self.lane = component(lane)
        self.q = self.root / lane / "q"
        self.q.mkdir(parents=True, exist_ok=True)
        self.guard = self.root / ".admission"
        self.capacity = capacity
        self.global_limit = global_limit
        self.reserve = reserve_interactive
        self.cap = per_session_cap
        self.aging_ns = int(aging_seconds * 1e9)
        if self.aging_ns <= 0 or (self.cap is not None and self.cap < 1):
            raise ValueError("Invalid queue policy")

    def _order(self, active):
        counts = {}
        running = set()
        for _, record in active:
            running.add(record["ticket"])
            session = record["session"]
            counts[session] = counts.get(session, 0) + 1
        ordered = sorted(_live(self.q.glob("*.ticket")),
                         key=lambda item: (item[1]["key"], item[1]["arrival"], item[0]))
        ready, delayed = [], []
        for path, record in ordered:
            if path.name in running:
                continue
            session = record["session"]
            dest = delayed if self.cap and counts.get(session, 0) >= self.cap else ready
            dest.append((path, record))
            counts[session] = counts.get(session, 0) + 1
        return ready, delayed

    def positions(self):
        with locked(self.guard):
            active = list(_live(self.q.parent.glob("*.active")))
            ready, delayed = self._order(active)
            return {r["job_id"]: i for i, (_, r) in enumerate(ready + delayed, 1)}

    def _admit(self, ticket, record):
        all_slots = list(_live(self.root.glob("*/*.active")))
        active = [(p, r) for p, r in all_slots if p.parent == self.q.parent]
        ready, delayed = self._order(active)
        predecessors = [p for p, _ in ready]
        if ticket not in predecessors:
            same = [p for p, r in ready + delayed if r["session"] == record["session"]]
            index = same.index(ticket)
            if index:
                return None, same[index - 1]
            if self.cap == 1:
                return None, next(p for p, r in active if r["session"] == record["session"])
            return None, None
        index = predecessors.index(ticket)
        if index:
            return None, predecessors[index - 1]
        size = self.capacity() if callable(self.capacity) else self.capacity
        interactive = any(p.parent.name == "interactive" for p, _ in all_slots)
        if not has_capacity(self.lane, len(active), size, len(all_slots), self.global_limit,
                            interactive, self.reserve):
            if len(active) == size == 1 and not callable(self.capacity):
                return None, self.q / active[0][1]["ticket"]
            return None, None
        used = {int(p.stem) for p, _ in active}
        slot = next(i for i in range(size) if i not in used)
        path = self.q.parent / f"{slot}.active"
        return (path, _create(path, record)), None

    @contextmanager
    def acquire(self, job_id, session="default", *, priority=0, timeout=None):
        component(job_id)
        digest = hashlib.sha256(session.encode()).hexdigest()[:16]
        deadline = None if timeout is None else time.monotonic() + timeout
        with locked(self.guard):
            arrival = time.monotonic_ns()
            ticket = self.q / f"{arrival}-{digest}-{job_id}.ticket"
            record = dict(job_id=job_id, session=digest, arrival=arrival, ticket=ticket.name,
                          key=aged_key(arrival, priority, self.aging_ns))
            fd = _create(ticket, record)
        held = ticket
        delay = .015
        try:
            while True:
                with locked(self.guard):
                    grant, predecessor = self._admit(ticket, record)
                    if grant:
                        old = fd
                        held, fd = grant
                        # 运行票与槽位共用锁，释放排队阶段的锁使下一张票能利用其余空槽。
                        try:
                            ticket.unlink()
                            os.link(held, ticket)
                        finally:
                            os.close(old)
                        break
                left = float("inf") if deadline is None else deadline - time.monotonic()
                if left <= 0:
                    raise TimeoutError(job_id)
                if predecessor:
                    _wait(predecessor, deadline)
                else:
                    # 多个槽位中任一释放均可唤醒队首，仅队首做有界退避。
                    time.sleep(min(delay, left))
                    delay = min(.4, delay * 2)
                if deadline is not None and time.monotonic() >= deadline:
                    raise TimeoutError(job_id)
            yield int(held.stem)
        finally:
            with locked(self.guard):
                os.close(fd)
                held.unlink(missing_ok=True)
                if held != ticket:
                    ticket.unlink(missing_ok=True)
