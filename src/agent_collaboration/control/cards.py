import json
from dataclasses import asdict, dataclass
from pathlib import Path

from ..core.storage import component, write_json


@dataclass(frozen=True)
class DecisionCard:
    job_id: str
    reason: str
    findings: tuple[dict, ...]
    evidence: tuple[str, ...]
    options: tuple[str, ...]

    def write(self, runtime_root):
        path = Path(runtime_root) / "jobs" / component(self.job_id) / "decision.json"
        write_json(path, asdict(self))
        return path

    @classmethod
    def read(cls, path):
        data = json.loads(Path(path).read_bytes())
        for key in ("findings", "evidence", "options"):
            data[key] = tuple(data[key])
        return cls(**data)
