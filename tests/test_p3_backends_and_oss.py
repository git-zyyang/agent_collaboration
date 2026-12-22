import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from agent_collaboration.backends.agy import AgyBackend
from agent_collaboration.backends.colab import ColabBackend
from agent_collaboration.backends.router import HeterogeneousRouter
from agent_collaboration.control.cards import DecisionCard
from agent_collaboration.core.journal import EventJournal
from agent_collaboration.core.spec import TaskSpec


PACKAGE = Path(__file__).resolve().parents[1]


def stream(response):
    data = dict(status="success", response=response, error=None,
                usage=dict(input_tokens=12, cached_input_tokens=7, output_tokens=3), finished_reason="stop")
    return json.dumps({"event": "result", "result": data})


class BackendTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    @patch("subprocess.run")
    def test_agy_stream_and_schema(self, run):
        schema = self.root / "schema.json"
        schema.write_text(json.dumps({"type": "object", "required": ["answer"],
                                      "properties": {"answer": {"type": "integer"}}}))
        backend = AgyBackend("claude-example-high", effort="high", quota_pct=25)
        task = TaskSpec("review", "check", output_schema=str(schema))
        run.return_value = subprocess.CompletedProcess([], 0, stream('{"answer":1}'))
        receipt = backend.run(task)
        self.assertTrue(receipt["passed"])
        self.assertEqual(receipt["usage"]["billable_tokens"], 8)
        self.assertEqual(receipt["finished_reason"], "stop")
        args = run.call_args.args[0]
        self.assertNotIn("--effort", args)
        self.assertIn("--json-schema", args)
        self.assertEqual(args[-1], "-p=check")
        self.assertEqual(backend.family, "anthropic")
        bare = AgyBackend("claude-example", effort="high")
        self.assertEqual(bare.command(task).count("--effort"), 1)
        for line, expected in [("", "empty_response"), ('{"event":"message"}', "empty_response"),
                               (stream("  "), "empty_response"), (stream("invalid"), "error:response_format"),
                               (stream({"answer": "1"}), "error:response_format")]:
            with self.subTest(line=line):
                run.return_value = subprocess.CompletedProcess([], 0, line)
                receipt = backend.run(task)
                self.assertFalse(receipt["passed"])
                self.assertEqual(receipt["status"], expected)

    @patch("subprocess.run")
    def test_agy_quota_and_colab_privacy(self, run):
        backend = AgyBackend("gemini-example", quota_pct=24.9)
        self.assertEqual(backend.family, "google")
        self.assertEqual(backend.run(dict(prompt="check"))["status"], "quota_blocked")
        private = TaskSpec("gpu", "job.py", private_data=True)
        self.assertEqual(ColabBackend().run(private)["status"], "privacy_blocked")
        run.assert_not_called()
        run.return_value = subprocess.CompletedProcess([], 0, stream("ok"))
        self.assertTrue(backend.run(dict(prompt="check", family_anti_affinity=["openai"]))["passed"])
        run.assert_called_once()

    @patch("subprocess.run")
    def test_router_cross_family_arbitration(self, run):
        router = HeterogeneousRouter(self.root)
        upstream = {"draft": dict(family="openai", verdict="accept", job_id="draft")}
        review = dict(name="review", backend="codex", prompt="check", family_anti_affinity=True)
        self.assertEqual(router.run(review, upstream)["status"], "family_anti_affinity")
        run.assert_not_called()
        run.return_value = subprocess.CompletedProcess([], 0, stream({"verdict": "revise"}))
        report = router.run(dict(review, name="audit", backend="agy", model="gemini-example"), upstream)
        self.assertFalse(report["passed"])
        self.assertEqual(report["status"], "PAUSE")
        card = DecisionCard.read(report["card"])
        self.assertEqual(card.reason, "heterogeneous_disagreement")
        self.assertEqual({f["verdict"] for f in card.findings}, {"accept", "revise"})
        self.assertEqual(EventJournal(self.root, "audit").read()[-1]["type"], "paused")

    def test_shell_demo(self):
        jobs = json.loads((PACKAGE / "examples/demo_dag.json").read_bytes())["jobs"]
        result = HeterogeneousRouter(self.root).batch("demo", jobs)
        self.assertEqual(len(result), 3)
        for name, ref in result.items():
            self.assertEqual(ref["status"], "passed")
            receipt = json.loads(Path(ref["path"]).read_bytes())
            self.assertEqual(receipt["lane"], "local_light")
            self.assertGreater(receipt["duration_sec"], 0)
            events = EventJournal(self.root, f"demo.{name}").read()
            self.assertEqual([e["type"] for e in events], ["queued", "leased", "started", "verify", "done"])

    def test_isolated_export(self):
        exporter = PACKAGE.parent.parent / "tools/export_oss.py"
        if PACKAGE.parent.name == "packages" and exporter.is_file():
            dest = self.root / "release"
            run = subprocess.run([sys.executable, str(exporter), "--dest", str(dest)],
                                 text=True, capture_output=True)
            self.assertEqual(run.returncode, 0, run.stderr)
            self.assertEqual(json.loads(run.stdout.splitlines()[-1])["hits"], 0)
            self.assertEqual(subprocess.check_output(["git", "remote"], cwd=dest), b"")
            self.assertEqual(subprocess.check_output(["git", "rev-list", "--count", "HEAD"], cwd=dest).strip(), b"1")
        else:
            dest = PACKAGE
        self.assertFalse((dest / "tools").exists())
        for name in ("LICENSE", "README.md", "README_CN.md", ".gitignore", "CHANGELOG.md"):
            self.assertTrue((dest / name).is_file())
