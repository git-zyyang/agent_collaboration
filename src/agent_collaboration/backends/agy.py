import json
import os
import re
import subprocess

from .base import failure, response_receipt, spec, usage


def family_for(model):
    for prefix, family in (("claude-", "anthropic"), ("gemini-", "google")):
        if model and model.lower().startswith(prefix):
            return family
    raise ValueError("Expected a claude-* or gemini-* model")


class AgyBackend:
    def __init__(self, model=None, *, effort=None, quota_guard_pct=25, quota_pct=None, executable="agy"):
        self.model = model
        self.effort = effort
        self.executable = executable
        self.quota_guard_pct = quota_guard_pct
        self.quota_pct = quota_pct

    @property
    def family(self):
        return family_for(self.model)

    def remaining(self, task):
        pct = task.get("quota_pct")
        if pct is None:
            pct = self.quota_pct
        if pct is None:
            pct = os.getenv("AGY_QUOTA_PCT", "100")
        return float(pct)

    def blocked(self, task):
        return self.remaining(task) < self.quota_guard_pct and not task.get("family_anti_affinity")

    def command(self, task):
        task = spec(task)
        model = task.get("model") or self.model
        family_for(model)
        cmd = [self.executable, "--model", model, "--disable-slash-commands", "--output-format", "stream-json"]
        effort = task.get("effort") or self.effort
        if effort and not re.search(r"-(minimal|low|medium|high|xhigh|max|auto|ultra|persistent)$", model, re.I):
            cmd.extend(["--effort", effort])
        if task.get("output_schema"):
            cmd.extend(["--json-schema", str(task["output_schema"])])
        return [*cmd, "-p=" + task["prompt"]]

    def run(self, task):
        task = spec(task)
        if task.get("private_data"):
            return failure("privacy_blocked")
        if self.blocked(task):
            return failure("quota_blocked")
        proc = subprocess.run(self.command(task), cwd=task.get("cwd"), timeout=task.get("timeout", 900),
                              capture_output=True, text=True)
        result = None
        for line in proc.stdout.splitlines():
            try:
                event = json.loads(line)
            except ValueError:
                continue
            if isinstance(event, dict) and event.get("event") == "result":
                result = event.get("result")
        if not isinstance(result, dict):
            return failure("error:agy" if proc.returncode else "empty_response", exit_code=proc.returncode)
        fields = dict(result_status=result.get("status"), error=result.get("error"),
                      finished_reason=result.get("finished_reason"), usage=usage(result.get("usage")),
                      exit_code=proc.returncode, family=family_for(task.get("model") or self.model))
        if (proc.returncode or fields["error"] or
                str(fields["finished_reason"]).lower() in {"error", "failed", "cancelled", "length", "max_tokens"}):
            return failure("error:agy", **fields)
        if str(fields["result_status"]).lower() not in {"ok", "success", "completed", "succeeded"}:
            return failure("error:agy" if fields["result_status"] else "empty_response", **fields)
        return response_receipt(task, result.get("response"), **fields)
