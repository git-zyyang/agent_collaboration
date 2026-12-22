import json
from collections import Counter
from pathlib import Path

from ..core.journal import EventJournal, project_job_state
from ..core.storage import atomic_write
from ..sched.mcs_queue import MCSQueue
from .blockers import open_blockers


def _encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def render_status_summary(runtime_root, *, blockers_only=False, max_bytes=2800):
    root = Path(runtime_root)
    limit = min(2800, max_bytes)
    blockers, jobs, positions = [], [], {}
    lanes = Counter()
    for path in sorted(root.glob("jobs/*/events.jsonl")):
        job_id = path.parent.name
        state = project_job_state(EventJournal(root, job_id).read())
        blockers.extend(open_blockers(state))
        if blockers_only or state["status"] not in {"queued", "started", "leased"}:
            continue
        lane = state.get("lane", "unknown")
        row = dict(job_id=job_id, lane=lane, status=state["status"],
                   ref=f"jobs/{job_id}/events.jsonl")
        if state["status"] == "queued":
            if lane not in positions:
                directory = root / "lanes" / lane / "q"
                positions[lane] = MCSQueue(root, lane).positions() if directory.is_dir() else {}
            row["position"] = positions[lane].get(job_id, state.get("position"))
        else:
            lanes[lane] += 1
        jobs.append(row)
    summary = {"blockers": blockers, "blocker_count": len(blockers)}
    if not blockers_only:
        summary.update(active=dict(lanes), jobs=jobs)
    encoded = _encode(summary)
    if len(encoded) <= limit:
        return encoded.decode()
    # 超限时保留全部原件引用的可读快照，在短视图中优先展示阻断。
    filename = "blockers.full.json" if blockers_only else "status.full.json"
    atomic_write(root / filename, encoded)
    summary["ref"] = filename
    summary["blockers"] = []
    if not blockers_only:
        summary["jobs"] = []
    remaining = limit - len(_encode(summary))
    for key, records in (("blockers", blockers), ("jobs", jobs)):
        for record in records:
            size = len(_encode(record)) + int(bool(summary[key]))
            if size <= remaining:
                summary[key].append(record)
                remaining -= size
    for view in (summary, {"ref": filename, "blocker_count": summary["blocker_count"]},
                 {"ref": filename}, {}):
        if len(_encode(view)) <= limit:
            return _encode(view).decode()
    return ""
