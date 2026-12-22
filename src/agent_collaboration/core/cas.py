import hashlib
import json
import re
from pathlib import Path

from .storage import atomic_write, component, locked, write_json


class CASStore:
    def __init__(self, runtime_root):
        root = Path(runtime_root) / "cas"
        self.objects = root / "objects"
        self.refs = root / "refs"
        self.guard = root / ".lock"

    def _path(self, digest):
        if not re.fullmatch("[0-9a-f]{64}", digest):
            raise ValueError("Invalid SHA256")
        return self.objects / digest

    def _pin(self, job_id, digest):
        path = self.refs / component(job_id)
        refs = set(json.loads(path.read_bytes())) if path.exists() else set()
        refs.add(digest)
        write_json(path, sorted(refs))

    def put(self, data: bytes, *, job_id=None):
        digest = hashlib.sha256(data).hexdigest()
        path = self._path(digest)
        with locked(self.guard):
            if not path.exists():
                atomic_write(path, data)
            if job_id is not None:
                self._pin(job_id, digest)
        return digest

    def get(self, digest):
        data = self._path(digest).read_bytes()
        if hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("CAS checksum mismatch")
        return data

    def pin(self, job_id, digest):
        with locked(self.guard):
            if not self._path(digest).is_file():
                raise FileNotFoundError(digest)
            self._pin(job_id, digest)

    def release(self, job_id):
        with locked(self.guard):
            (self.refs / component(job_id)).unlink(missing_ok=True)

    def gc(self):
        removed = []
        with locked(self.guard):
            protected = set()
            for path in self.refs.glob("*"):
                protected.update(json.loads(path.read_bytes()))
            for path in self.objects.glob("*"):
                if path.name not in protected:
                    path.unlink()
                    removed.append(path.name)
        return removed
