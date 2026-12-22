import hashlib
from pathlib import Path

from ..core.journal import EventJournal, project_job_state
from ..sched.leases import ExclusivePathLease


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


class ResumePlanner:
    def __init__(self, runtime_root):
        self.root = Path(runtime_root)

    def plan(self, job_id):
        state = project_job_state(EventJournal(self.root, job_id).read())
        result = dict(job_id=job_id, node=state.get("node"), thread_id=state.get("thread_id"),
                      resumable=False)
        if state["status"] in {"unknown", "done"} or state["blockers"]:
            return dict(result, reason="blocked" if state["blockers"] else state["status"])
        try:
            with ExclusivePathLease(self.root, state.get("write_scope", ()), timeout=0):
                for path, expected in state["files"].items():
                    if sha256_file(path) != expected:
                        return dict(result, reason="checksum", path=path)
        except TimeoutError:
            return dict(result, reason="leased")
        except OSError as error:
            return dict(result, reason="unavailable", path=error.filename)
        return dict(result, resumable=True)
