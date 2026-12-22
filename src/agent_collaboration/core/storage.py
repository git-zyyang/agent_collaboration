import fcntl
import json
import os
import tempfile
from contextlib import contextmanager
from pathlib import Path


def component(value: str) -> str:
    if not value or value in (".", "..") or Path(value).name != value or "\0" in value:
        raise ValueError("Invalid storage name")
    return value


@contextmanager
def locked(path: Path, *, shared=False):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as stream:
        fcntl.flock(stream, fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
        yield


def atomic_write(path: Path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        tmp = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream)
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def write_json(path: Path, value):
    atomic_write(path, json.dumps(value, ensure_ascii=False, allow_nan=False).encode())
