import json
import os
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from .storage import component, locked


EVENTS = frozenset("started queued leased step usage artifact finding verify paused done".split())


def project_job_state(events):
    state = dict(status="unknown", billable_tokens=0, blockers={}, artifacts=[], files={})
    for sequence, event in enumerate(events, 1):
        kind = event["type"]
        if kind not in EVENTS:
            raise ValueError(kind)
        for key in ("job_id", "session", "lane", "position", "thread_id", "node",
                    "write_scope", "card", "passed"):
            if key in event:
                state[key] = event[key]
        if kind in {"started", "queued", "leased", "paused", "done"}:
            state["status"] = kind
        if kind == "usage":
            state["billable_tokens"] += event["billable_tokens"]
        if kind == "artifact":
            state["artifacts"].append(event)
        if kind == "verify":
            state["verify"] = event
        state["files"].update(event.get("files", {}))
        for key in event.get("resolves", []):
            state["blockers"].pop(key, None)
        if kind in {"finding", "paused"}:
            key = event.get("id", f"event:{event.get('seq', sequence)}")
            if event.get("resolved"):
                state["blockers"].pop(key, None)
            elif kind == "paused" or event.get("blocking", True):
                state["blockers"][key] = event
        state["seq"] = event.get("seq")
    return state


def _read(stream):
    for line in stream:
        # 崩溃留下的不完整末行尚未提交。
        if line.endswith(b"\n"):
            yield json.loads(line)


class EventJournal:
    def __init__(self, runtime_root, job_id):
        self.root = Path(runtime_root)
        self.job_id = component(job_id)
        self.path = self.root / "jobs" / job_id / "events.jsonl"
        self.guard = self.path.with_suffix(".lock")

    def read(self):
        if not self.path.exists():
            return []
        with locked(self.guard, shared=True), self.path.open("rb") as stream:
            return list(_read(stream))

    def append(self, kind, **fields):
        if kind not in EVENTS:
            raise ValueError(kind)
        index = ControlIndex(self.root)
        with locked(index.guard, shared=True), locked(self.guard):
            with self.path.open("a+b") as stream:
                stream.seek(0)
                events = list(_read(stream))
                event = dict(fields, type=kind, job_id=self.job_id, seq=len(events) + 1, ts=time.time())
                data = json.dumps(event, ensure_ascii=False, allow_nan=False).encode() + b"\n"
                state = project_job_state([*events, event])
                end = stream.tell()
                if end:
                    stream.seek(end - 1)
                    if stream.read(1) != b"\n":
                        stream.seek(0)
                        stream.truncate(stream.read().rfind(b"\n") + 1)
                stream.write(data)
                stream.flush()
                os.fsync(stream)
            index.update(state)
            return event


class ControlIndex:
    def __init__(self, runtime_root):
        self.root = Path(runtime_root)
        self.path = self.root / "control.sqlite3"
        self.guard = self.root / ".journal.lock"

    def _connect(self):
        self.root.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, timeout=30)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE IF NOT EXISTS jobs (id TEXT PRIMARY KEY, state TEXT NOT NULL)")
        return db

    def update(self, state):
        with closing(self._connect()) as db, db:
            db.execute("INSERT OR REPLACE INTO jobs VALUES (?,?)",
                       (state["job_id"], json.dumps(state, ensure_ascii=False)))

    def rebuild(self):
        with locked(self.guard), closing(self._connect()) as db, db:
            db.execute("DELETE FROM jobs")
            for path in sorted(self.root.glob("jobs/*/events.jsonl")):
                events = EventJournal(self.root, path.parent.name).read()
                if events:
                    db.execute("INSERT INTO jobs VALUES (?,?)",
                               (path.parent.name, json.dumps(project_job_state(events))))

    def states(self):
        with closing(self._connect()) as db:
            return [json.loads(row[0]) for row in db.execute("SELECT state FROM jobs ORDER BY id")]
