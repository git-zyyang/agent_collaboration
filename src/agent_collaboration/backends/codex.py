import json
import os
import signal
import subprocess
import tempfile
import threading
from pathlib import Path

from .base import failure, response_receipt, spec, usage


class CodexBackend:
    family = "openai"

    def __init__(self, model_roles=None, *, disabled_mcps=(), executable="codex"):
        if isinstance(model_roles, (str, Path)):
            model_roles = json.loads(Path(model_roles).read_bytes())
        self.config = model_roles or {}
        self.disabled_mcps = disabled_mcps
        self.executable = executable

    def command(self, task):
        task = spec(task)
        role = self.config.get("roles", {}).get(task.get("role", "worker_default"), {})
        model = task.get("model") or role.get("model") or self.config.get("model")
        cmd = [self.executable, "exec"]
        thread = task.get("thread_id")
        if thread:
            cmd.append("resume")
        cmd.extend(["--json", "--skip-git-repo-check"])
        if model:
            cmd.extend(["-m", model])
        settings = dict(self.config.get("isolated_context", {}))
        settings.update(approval_policy="never", sandbox_mode=task.get("sandbox", "read-only"),
                        model_reasoning_effort=task.get("effort") or role.get("reasoning_effort"))
        for key in ("model_context_window", "model_auto_compact_token_limit",
                    "model_reasoning_effort", "approval_policy", "sandbox_mode"):
            if settings.get(key) is not None:
                cmd.extend(["-c", f"{key}={json.dumps(settings[key])}"])
        for name in self.disabled_mcps:
            cmd.extend(["-c", f"mcp_servers.{name}.enabled=false"])
        if task.get("output_schema") and not thread:
            cmd.extend(["--output-schema", str(task["output_schema"])])
        if task.get("last_message_path"):
            cmd.extend(["--output-last-message", str(task["last_message_path"])])
        if thread:
            cmd.append(thread)
        return [*cmd, "-"]

    def resume(self, handle, findings):
        prompt = findings if isinstance(findings, str) else json.dumps(findings, ensure_ascii=False)
        return self.run(dict(thread_id=handle, prompt=prompt))

    def run(self, task):
        task = spec(task)
        if task.get("private_data"):
            return failure("privacy_blocked")
        fields = dict(thread_id=task.get("thread_id"), steps=0, usage=usage({}))
        response = reason = None
        budget, limit = task.get("token_budget"), task.get("max_steps")
        timed_out = threading.Event()
        with tempfile.TemporaryFile() as stream, tempfile.TemporaryDirectory() as temp:
            last_message = Path(temp) / "response.txt"
            task["last_message_path"] = last_message
            stream.write(task["prompt"].encode())
            stream.seek(0)
            with subprocess.Popen(self.command(task), cwd=task.get("cwd"), stdin=stream,
                                  stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                  text=True, start_new_session=True) as proc:
                def stop():
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass

                def expire():
                    timed_out.set()
                    stop()

                timer = threading.Timer(task.get("timeout", 900), expire)
                timer.start()
                try:
                    for line in proc.stdout:
                        try:
                            event = json.loads(line)
                        except ValueError:
                            continue
                        if not isinstance(event, dict):
                            continue
                        kind = event.get("type")
                        if kind == "thread.started":
                            fields["thread_id"] = event.get("thread_id")
                        elif kind == "item.completed" and isinstance(event.get("item"), dict):
                            item = event["item"]
                            if item.get("type") == "agent_message":
                                response = item.get("text")
                            elif item.get("type") != "reasoning":
                                fields["steps"] += 1
                        elif kind == "turn.failed":
                            reason = "error:codex"
                        info = (event.get("payload") or {}).get("info") or {}
                        raw = event.get("usage") or info.get("total_token_usage") or info.get("last_token_usage")
                        if raw:
                            fields["usage"] = usage(raw)
                        if budget and fields["usage"]["billable_tokens"] > budget:
                            reason = "budget_exceeded"
                        if limit and fields["steps"] > limit:
                            reason = "step_limit_exceeded"
                        if reason:
                            stop()
                            break
                    fields["exit_code"] = proc.wait()
                finally:
                    timer.cancel()
                    if proc.poll() is None:
                        stop()
            if last_message.is_file():
                response = last_message.read_text(encoding="utf-8").strip() or response
        if timed_out.is_set():
            reason = "timeout"
        if fields["exit_code"] or reason:
            return failure(reason or "error:codex", **fields)
        return response_receipt(task, response, **fields)
