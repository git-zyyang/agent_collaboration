import fcntl
import hashlib
import os
import shutil
import subprocess
import sys
import time
import unicodedata
from contextlib import ExitStack
from pathlib import Path


def canonical(path):
    path = Path(path).resolve()
    if sys.platform == "darwin":
        return Path(unicodedata.normalize("NFD", str(path)).casefold())
    return path


def overlaps(left, right):
    a, b = canonical(left), canonical(right)
    return a.is_relative_to(b) or b.is_relative_to(a)


class ExclusivePathLease:
    def __init__(self, runtime_root, write_scope, *, timeout=None):
        self.directory = Path(runtime_root) / "leases"
        self.timeout = timeout
        self.scope = {canonical(p) for p in write_scope}
        self._stack = None

    def __enter__(self):
        if self._stack is not None:
            raise RuntimeError("Lease already acquired")
        self.directory.mkdir(parents=True, exist_ok=True)
        # 祖先共享、目标排他，兄弟目录可并发，父子目录必在父节点相斥。
        paths = self.scope.union(*(p.parents for p in self.scope))
        deadline = None if self.timeout is None else time.monotonic() + self.timeout
        with ExitStack() as stack:
            for path in sorted(paths, key=str):
                name = hashlib.sha256(os.fsencode(path)).hexdigest()
                stream = stack.enter_context((self.directory / name).open("a+b"))
                mode = fcntl.LOCK_EX if path in self.scope else fcntl.LOCK_SH
                if deadline is None:
                    fcntl.flock(stream, mode)
                    continue
                while True:
                    try:
                        fcntl.flock(stream, mode | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        left = deadline - time.monotonic()
                        if left <= 0:
                            raise TimeoutError(str(path)) from None
                        time.sleep(min(.025, left))
            self._stack = stack.pop_all()
        return self

    def __exit__(self, *exc):
        self._stack.close()
        self._stack = None


def apfs_cow_snapshot(src, dst):
    src, dst = Path(src), Path(dst)
    if os.path.lexists(dst):
        raise FileExistsError(dst)
    if dst.resolve().is_relative_to(src.resolve()):
        raise ValueError("Snapshot inside source")
    dst.parent.mkdir(parents=True, exist_ok=True)
    if sys.platform == "darwin":
        try:
            subprocess.run(["cp", "-cR", str(src.absolute()), str(dst.absolute())],
                           check=True, stderr=subprocess.PIPE)
            return dst
        except (OSError, subprocess.CalledProcessError):
            if dst.is_symlink() or dst.is_file():
                dst.unlink()
            elif dst.is_dir():
                shutil.rmtree(dst)
    if src.is_dir():
        return shutil.copytree(src, dst, symlinks=True, copy_function=shutil.copy2)
    return shutil.copy2(src, dst)
