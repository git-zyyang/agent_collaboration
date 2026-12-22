import json
import time
from dataclasses import replace
from pathlib import Path

from ..control.cards import DecisionCard
from ..control.resume import sha256_file
from ..core.gates import structured_failure
from ..core.journal import EventJournal
from ..core.spec import TaskSpec
from ..sched.leases import overlaps
from .policy import redline


class _Pause(Exception):
    pass


class AutonomyLoop:
    def __init__(self, runtime_root, job_id, backend, *, verify, audit, verify_files,
                 threshold_files=(), write_scope=(), max_fixes=3, token_budget=100000,
                 wall_seconds=900, clock=time.monotonic):
        if not 0 <= max_fixes <= 3 or not isinstance(max_fixes, int):
            raise ValueError("Invalid fix limit")
        self.journal = EventJournal(runtime_root, job_id)
        self.backend = backend
        self.verify = verify
        self.audit = audit
        self.files = tuple(Path(p).absolute() for p in (*verify_files, *threshold_files))
        self.scope = tuple(Path(p).absolute() for p in write_scope)
        self.max_fixes = max_fixes
        self.token_budget = token_budget
        self.wall_seconds = wall_seconds
        self.clock = clock

    def _hashes(self):
        try:
            return {str(p): sha256_file(p) for p in self.files}
        except OSError as exc:
            raise _Pause("verify_unavailable") from exc

    def _check(self):
        if self.clock() - self.start >= self.wall_seconds:
            raise _Pause("wall_time")
        if self.tokens >= self.token_budget:
            raise _Pause("billable_tokens")
        if self._hashes() != self.hashes:
            raise _Pause("verify_changed")

    def _gate(self):
        reason = redline(self.findings)
        if reason:
            raise _Pause(reason)

    def _repair_task(self, task):
        if isinstance(task, TaskSpec):
            details = json.dumps(self.findings, ensure_ascii=False)
            return replace(task, prompt=f"{task.prompt}\n请修复以下验证缺陷。\n{details}")
        if isinstance(task, dict):
            return dict(task, findings=self.findings)
        raise _Pause("missing_resume")

    def _step(self, name, callback, *args):
        self._check()
        self.journal.append("step", node=name, round=self.fixes)
        try:
            report = callback(*args)
        except Exception as exc:
            self._check()
            raise _Pause(f"{name}_error") from exc
        if isinstance(report, list):
            report = {"findings": report}
        if not isinstance(report, dict):
            raise _Pause("invalid_report")
        usage = report.get("usage") or {}
        if not isinstance(usage, dict):
            raise _Pause("invalid_usage")
        tokens = report.get("billable_tokens", usage.get("billable_tokens", 0))
        if type(tokens) is not int or tokens < 0:
            raise _Pause("invalid_usage")
        self.tokens += tokens
        thread = report.get("thread_id")
        if name in ("EXEC", "FIX"):
            if thread and self.thread and thread != self.thread and self.reused:
                raise _Pause("thread_changed")
            self.thread = thread or self.thread
            self.handle = report.get("handle") or (self.handle if self.reused else None) or self.thread
        self.journal.append("usage", billable_tokens=tokens, thread_id=self.thread)
        self._check()
        structured = report.get("structured") or {}
        if not isinstance(structured, dict):
            raise _Pause("invalid_report")
        self.findings = report.get("findings", structured.get("findings", []))
        if not isinstance(self.findings, (list, tuple)) or any(
                not isinstance(f, dict) for f in self.findings):
            self.findings = []
            raise _Pause("invalid_findings")
        self.findings = list(self.findings)
        for source in (report, structured):
            if "category" in source or "action" in source:
                self.findings.append(source)
        self._gate()
        if structured_failure("audit" if name == "AUDIT" else "execute", structured):
            raise _Pause(f"{name}_blocked")
        if report.get("passed") is False and not self.findings:
            raise _Pause(f"{name}_failed")
        if (name in ("VERIFY", "AUDIT") and not self.findings and "findings" not in report
                and "findings" not in structured and report.get("passed") is not True):
            raise _Pause("missing_verdict")
        if name == "VERIFY":
            self.journal.append("verify", defects=len(self.findings), round=self.fixes)
        return report

    def _result(self, status, **extra):
        return dict(status=status, fixes=self.fixes, billable_tokens=self.tokens,
                    thread_id=self.thread, **extra)

    def run(self, task, *, findings=()):
        self.fixes = self.tokens = 0
        self.start = self.clock()
        self.handle = self.thread = None
        self.reused = False
        self.findings = list(findings)
        if isinstance(task, dict):
            self.findings.extend(task.get("findings", ()))
            if "category" in task or "action" in task:
                self.findings.append(task)
            allowed = task.get("write_scope", task.get("allowed_paths", ()))
        else:
            allowed = getattr(task, "allowed_paths", ())
        scope = (*self.scope, *(Path(p).absolute() for p in allowed))
        self.journal.append("started", write_scope=list(map(str, scope)))
        try:
            self._gate()
            if any(overlaps(path, target) for path in self.files for target in scope):
                raise _Pause("verify_in_write_scope")
            self.hashes = self._hashes()
            self.journal.append("step", node="EXEC", files=self.hashes)
            self._step("EXEC", self.backend.run, task)
            previous = None
            while True:
                self._step("VERIFY", self.verify)
                count = len(self.findings)
                if previous is not None and count >= previous:
                    raise _Pause("defects_not_decreasing")
                if not count:
                    break
                if self.fixes >= self.max_fixes:
                    raise _Pause("fix_limit")
                previous = count
                self.fixes += 1
                resume = getattr(self.backend, "resume", None)
                self.reused = self.handle is not None and callable(resume)
                if self.reused:
                    self._step("FIX", resume, self.handle, self.findings)
                else:
                    self._step("FIX", self.backend.run, self._repair_task(task))
            self._step("AUDIT", self.audit)
            if self.findings:
                raise _Pause("audit_findings")
            self._check()
            self.journal.append("done", passed=True)
            return self._result("DONE")
        except _Pause as exc:
            reason = str(exc)
            evidence = [str(self.journal.path)]
            for finding in self.findings:
                paths = finding.get("evidence", ())
                evidence.extend([paths] if isinstance(paths, str) else paths)
            if reason.startswith("verify_"):
                evidence.extend(map(str, self.files))
            card = DecisionCard(self.journal.job_id, reason, tuple(self.findings),
                                tuple(dict.fromkeys(evidence)), ("revise", "retry", "cancel"))
            path = str(card.write(self.journal.root))
            self.journal.append("paused", reason=reason, card=path)
            return self._result("PAUSE", reason=reason, card=path)
