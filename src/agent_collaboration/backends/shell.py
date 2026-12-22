import os
from pathlib import Path
import subprocess
import time

from .base import failure, spec

_HEADLESS_OVERRIDE = Path.home() / ".cache/codex-runtimes/codex-primary-runtime/dependencies/bin/override"
_SYSTEM_PREFIXES = ("/opt/homebrew/", "/usr/local/", "/usr/bin", "/bin", "/usr/sbin", "/sbin")


def _headless_shell_env() -> dict[str, str]:
    env = dict(os.environ)
    parts = [p for p in env.get("PATH", "").split(os.pathsep) if p]
    if _HEADLESS_OVERRIDE.is_dir():
        ov = str(_HEADLESS_OVERRIDE)
        parts = [p for p in parts if p != ov]
        idx = next((i for i, p in enumerate(parts) if p.startswith(_SYSTEM_PREFIXES)), len(parts))
        parts.insert(idx, ov)
    env["PATH"] = os.pathsep.join(parts)
    env.setdefault("SAL_USE_VCLPLUGIN", "svp")
    env.setdefault("SAL_DISABLE_OPENCL", "1")
    env.setdefault("NO_AT_BRIDGE", "1")
    env.setdefault("CODEX_WORKER_HEADLESS", "1")
    return env


class ShellBackend:
    family = "shell"
    lane = "local_light"

    def run(self, task):
        task = spec(task)
        cmd = task.get("command") or task.get("verify_cmd") or task.get("prompt")
        if not cmd:
            return failure("empty_command")
        started = time.monotonic()
        try:
            proc = subprocess.run(cmd, shell=isinstance(cmd, str), cwd=task.get("cwd"),
                                  env=_headless_shell_env(),
                                  capture_output=True, text=True, timeout=task.get("timeout", 900))
        except subprocess.TimeoutExpired:
            return failure("timeout")
        return dict(status="passed" if not proc.returncode else "verify_failed",
                    passed=not proc.returncode, exit_code=proc.returncode, response=proc.stdout.strip(),
                    stderr=proc.stderr, lane=self.lane, duration_sec=time.monotonic() - started)
