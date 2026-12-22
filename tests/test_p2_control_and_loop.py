import io
import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from agent_collaboration.cli import main
from agent_collaboration.control.cards import DecisionCard
from agent_collaboration.control.resume import ResumePlanner, sha256_file
from agent_collaboration.control.status import render_status_summary
from agent_collaboration.core.cas import CASStore
from agent_collaboration.core.journal import ControlIndex, EventJournal, project_job_state
from agent_collaboration.pipeline.dag import PersistentDAG
from agent_collaboration.pipeline.loop import AutonomyLoop
from agent_collaboration.pipeline.policy import AUTO_FIX, PAUSE_HUMAN, Decision, classify
from agent_collaboration.sched.leases import ExclusivePathLease


class RuntimeTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.script = self.root / "verify.py"
        self.script.write_text("assert True")


class ControlTests(RuntimeTest):
    def test_replay_rebuild_and_recovery(self):
        journal = EventJournal(self.root, "alpha")
        journal.append("queued", lane="cloud_ro", session="s", position=2)
        journal.append("leased")
        journal.append("started")
        journal.append("step", node="EXEC")
        journal.append("artifact", path="receipt.full.json")
        journal.append("finding", id="issue", category="build_error")
        journal.append("verify", resolves=["issue"])
        with journal.path.open("ab") as stream:
            stream.write(b'{"type":')
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda _: journal.append("usage", billable_tokens=3), range(10)))
        journal.append("done", passed=True)
        events = journal.read()
        self.assertEqual([e["seq"] for e in events], list(range(1, 19)))
        state = project_job_state(events)
        self.assertEqual(state["billable_tokens"], 30)
        self.assertFalse(state["blockers"])
        self.assertEqual(state["status"], "done")
        index = ControlIndex(self.root)
        self.assertEqual(index.states(), [state])
        db = sqlite3.connect(index.path)
        try:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        finally:
            db.close()
        index.path.unlink()
        index.rebuild()
        self.assertEqual(index.states(), [state])

    def test_summary(self):
        EventJournal(self.root, "running").append("started", session="A", lane="cloud_ro")
        EventJournal(self.root, "waiting").append("queued", session="B", lane="local_light", position=2)
        journal = EventJournal(self.root, "paused")
        journal.append("paused", reason="review", card="jobs/paused/decision.json")
        summary = json.loads(render_status_summary(self.root))
        self.assertEqual(summary["active"], {"cloud_ro": 1})
        self.assertEqual(summary["jobs"][1]["position"], 2)
        self.assertEqual(summary["blockers"][0]["ref"], "jobs/paused/decision.json")
        for i in range(32):
            journal.append("finding", id=str(i), message="冲突" * 60)
        output = io.StringIO()
        with patch.object(Path, "home", return_value=self.root), redirect_stdout(output):
            self.assertEqual(main(["status", "--blockers", "--runtime-root", str(self.root)]), 0)
        data = output.getvalue().encode()
        self.assertLessEqual(len(data), 2800)
        view = json.loads(data)
        self.assertNotIn("jobs", view)
        self.assertEqual(view["blocker_count"], 33)
        full = json.loads((self.root / view["ref"]).read_bytes())
        self.assertEqual(len(full["blockers"]), 33)
        self.assertLessEqual(len(render_status_summary(self.root, max_bytes=150).encode()), 150)

    def test_resume(self):
        journal = EventJournal(self.root, "recover")
        journal.append("started", write_scope=[str(self.root / "src")])
        journal.append("step", node="FIX", thread_id="abc", files={str(self.script): sha256_file(self.script)})
        planner = ResumePlanner(self.root)
        with ExclusivePathLease(self.root, [self.root / "src/x"]):
            self.assertEqual(planner.plan("recover")["reason"], "leased")
        self.assertTrue(planner.plan("recover")["resumable"])
        self.assertEqual(planner.plan("recover")["node"], "FIX")
        self.script.write_text("changed")
        self.assertEqual(planner.plan("recover")["reason"], "checksum")

    def test_cas(self):
        cas = CASStore(self.root)
        data = b"receipt" * 20000
        digest = cas.put(data, job_id="one")
        self.assertEqual(cas.put(data, job_id="two"), digest)
        other = cas.put(b"unused")
        cas.release("one")
        self.assertEqual(cas.gc(), [other])
        self.assertEqual(cas.get(digest), data)
        cas.release("two")
        self.assertEqual(cas.gc(), [digest])
        with self.assertRaises(FileNotFoundError):
            cas.get(digest)


class Backend:
    def __init__(self):
        self.handles = []
        self.writes = 0
        self.change = None

    def run(self, task):
        self.writes += 1
        return dict(thread_id="same", usage={"billable_tokens": 3})

    def resume(self, handle, findings):
        self.handles.append(handle)
        if self.change:
            self.change()
        return dict(thread_id=handle, billable_tokens=2)


class LoopTests(RuntimeTest):
    def loop(self, counts, **kwargs):
        self.backend = Backend()
        reports = iter(counts)
        return AutonomyLoop(self.root, "test", self.backend, verify_files=[self.script],
                            verify=lambda: [{"category": "unit_test_failure"}] * next(reports),
                            audit=lambda: [], **kwargs)

    def test_two_fixes(self):
        result = self.loop([2, 1, 0]).run({})
        self.assertEqual(result["status"], "DONE")
        self.assertEqual(result["fixes"], 2)
        self.assertEqual(self.backend.handles, ["same", "same"])
        self.assertEqual(result["billable_tokens"], 7)
        events = EventJournal(self.root, "test").read()
        self.assertEqual([e["defects"] for e in events if e["type"] == "verify"], [2, 1, 0])
        self.assertEqual(project_job_state(events)["status"], "done")

    def test_breakers(self):
        self.assertEqual(self.loop([2, 2]).run({})["reason"], "defects_not_decreasing")
        self.assertEqual(len(self.backend.handles), 1)
        self.assertEqual(self.loop([4, 3, 2, 1]).run({})["reason"], "fix_limit")
        self.assertEqual(len(self.backend.handles), 3)
        self.assertEqual(self.loop([2], token_budget=5).run({})["reason"], "billable_tokens")
        now = [0]
        loop = self.loop([2], wall_seconds=5, clock=lambda: now[0])
        self.backend.change = lambda: now.__setitem__(0, 5)
        self.assertEqual(loop.run({})["reason"], "wall_time")
        with self.assertRaises(ValueError):
            self.loop([], max_fixes=4)

    def test_verify_lock(self):
        self.assertEqual(self.loop([]).run({"allowed_paths": [self.root]})["reason"],
                         "verify_in_write_scope")
        self.assertEqual(self.backend.writes, 0)
        threshold = self.root / "limit"
        threshold.write_text("0.9")
        for path in (self.script, threshold):
            loop = self.loop([1, 0], threshold_files=[threshold])
            self.backend.change = lambda: path.write_text("weaken")
            self.assertEqual(loop.run({})["reason"], "verify_changed")
            self.assertEqual(len(self.backend.handles), 1)

    def test_policy_and_redlines(self):
        for category in AUTO_FIX:
            self.assertEqual(classify(category), Decision.AUTO_FIX)
        for category in PAUSE_HUMAN:
            pair = [dict(category=category, side=side, evidence=[side]) for side in ("a", "b")]
            result = self.loop([]).run({}, findings=pair)
            self.assertEqual(result["status"], "PAUSE")
            self.assertEqual(self.backend.writes, 0)
            card = DecisionCard.read(result["card"])
            self.assertEqual(card.reason, category)
            self.assertEqual(card.findings, tuple(pair))
            self.assertTrue(card.options)
            self.assertTrue({"a", "b"}.issubset(card.evidence))
        for action in ("git push origin", "publish", "deploy", "delete", "payment"):
            self.assertEqual(self.loop([]).run({"action": action})["reason"], "external_write")
            self.assertEqual(self.backend.writes, 0)
        loop = self.loop([])
        loop.verify = lambda: [{"category": "author_edit_conflict"}]
        self.assertEqual(loop.run({})["reason"], "author_edit_conflict")
        self.assertFalse(self.backend.handles)


class DagTests(RuntimeTest):
    def test_expansion_and_constraints(self):
        profiles = {"write": {"write_scope": ["src"], "family": "one"}}
        first = dict(name="first", profile="write")
        for second in (dict(name="child", write_scope=["src/pkg"]),
                       dict(name="child", family="one", depends_on=["first"], family_anti_affinity=True)):
            with self.assertRaises(ValueError):
                PersistentDAG(self.root, "dag", [first, second], profiles=profiles)
        with self.assertRaises(ValueError):
            PersistentDAG(self.root, "cycle", [dict(name="a", depends_on=["b"]),
                                              dict(name="b", depends_on=["a"])])

    def test_references_and_short_circuit(self):
        nodes = [dict(name="a", profile="build"), dict(name="b", depends_on=["a"]),
                 dict(name="c", depends_on=["b"])]
        dag = PersistentDAG(self.root, "dag", nodes, profiles={"build": {"family": "one"}})
        full = dict(passed=True, structured={"artifacts": ["data" * 20000]})
        calls = []

        def execute(spec, inputs):
            calls.append((spec["name"], inputs))
            if spec["name"] == "a":
                return full
            return dict(passed=True, structured={"status": "blocked"})

        results = dag.run(execute)
        self.assertEqual(calls, [("a", {}), ("b", {"a": full})])
        self.assertEqual(results["c"]["status"], "blocked")
        self.assertEqual(json.loads(dag.cas.get(results["a"]["sha256"])), full)
        self.assertEqual(json.loads(Path(results["a"]["path"]).read_bytes()), full)
        reopened = PersistentDAG(self.root, "dag")
        self.assertEqual(reopened.nodes["a"]["family"], "one")
        self.assertEqual(reopened.run(execute), results)
        self.assertEqual(len(calls), 2)
