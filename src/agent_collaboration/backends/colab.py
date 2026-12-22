import subprocess
import uuid
from pathlib import Path

from ..control.resume import sha256_file
from ..core.storage import component
from .base import failure, spec


class ColabBackend:
    family = "remote_gpu"
    lane = "gpu_remote"

    def __init__(self, job_dir=None, *, executable="colab"):
        self.job_dir = job_dir
        self.executable = executable

    def run(self, task):
        task = spec(task)
        if task.get("private_data"):
            return failure("privacy_blocked")
        script = Path(task.get("cwd") or ".") / (task.get("colab_script") or task.get("prompt", ""))
        if not script.is_file():
            return failure("script_missing")
        if not (task.get("job_dir") or self.job_dir):
            return failure("job_dir_required")
        directory = Path(task.get("job_dir") or self.job_dir).resolve()
        directory.mkdir(parents=True, exist_ok=True)
        prefix = [self.executable, "--config", str(directory / "colab.json")]
        session = "run-" + uuid.uuid4().hex[:16]
        expected = task.get("artifacts") or {}
        if isinstance(expected, list):
            expected = dict.fromkeys(expected)
        args = [*prefix, "run", "-s", session]
        if task.get("gpu"):
            args.extend(["--gpu", task["gpu"]])
        if expected:
            args.append("--keep")
        timeout = task.get("timeout", 1800)
        result = dict(passed=True, status="passed", artifacts={})
        try:
            subprocess.run([*args, str(script.resolve())], check=True, capture_output=True, timeout=timeout)
            for remote, digest in expected.items():
                path = directory / "artifacts" / component(Path(remote).name)
                path.parent.mkdir(exist_ok=True)
                if path.exists() or path.is_symlink():
                    result = failure("artifact_conflict")
                    break
                subprocess.run([*prefix, "download", "-s", session, remote, str(path)],
                               check=True, capture_output=True, timeout=timeout)
                if not path.is_file() or not path.stat().st_size:
                    result = failure("artifact_missing")
                    break
                actual = sha256_file(path)
                if digest and actual != digest:
                    result = failure("artifact_checksum")
                    break
                result["artifacts"][str(path)] = actual
        except (subprocess.SubprocessError, OSError):
            result = failure("colab_failed")
        finally:
            # 无下载时 run 默认销毁实例，异常中断或保留下载会话时显式关闭。
            if expected or not result["passed"]:
                try:
                    subprocess.run([*prefix, "stop", "-s", session], capture_output=True, timeout=30, check=True)
                except (subprocess.SubprocessError, OSError):
                    result.update(passed=False, cleanup_failed=True)
                    if result["status"] == "passed":
                        result["status"] = "shutdown_failed"
        return result
