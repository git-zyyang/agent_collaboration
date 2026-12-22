import json
from dataclasses import FrozenInstanceError
from pathlib import Path
import sys
import unittest

from agent_collaboration.core.gates import structured_failure
from agent_collaboration.core.receipt import compact_receipt, encode_receipt
from agent_collaboration.core.spec import ResourceVector, TaskSpec
from agent_collaboration.plugins.registry import PluginRegistry


class CoreTests(unittest.TestCase):
    def test_structured_gates(self):
        for mode, payload, expected in [
            ("execute", {"status": "partial", "blockers": ["x"]}, "worker_partial"),
            ("execute", {"status": "blocked"}, "worker_blocked"),
            ("execute", {"blockers": ["", "  "]}, None),
            ("execute", {"blockers": [{}]}, "worker_blocked"),
            ("audit", {"verification_status": "incomplete"}, "worker_blocked"),
            ("audit", {"verification_status": "complete", "facts": [{}]}, "audit_blockers_found"),
            ("audit", {"verification_status": "complete", "blockers": [{}]}, "audit_blockers_found"),
        ]:
            with self.subTest(payload=payload):
                self.assertEqual(structured_failure(mode, payload), expected)

    def test_immutable_spec_and_registry(self):
        paths = ["src"]
        task = TaskSpec("build", "run", allowed_paths=paths, resources=ResourceVector(cpu=2))
        paths.clear()
        self.assertEqual(task.allowed_paths, ("src",))
        with self.assertRaises(FrozenInstanceError):
            task.resources.cpu = 3
        registry = PluginRegistry()
        registry.register("test", {"profiles": {"build": {}}})
        registry.get("test")["profiles"].clear()
        self.assertIn("build", registry.get("test")["profiles"])
        with self.assertRaises(ValueError):
            registry.register("test", {})
        with self.assertRaises(ValueError):
            registry.register("other", {}, api_version=2)

    def test_projection_preserves_priority_and_marks_truncation(self):
        full = {"job_id": "job", "full_receipt_path": "job/receipt.full.json",
                "diff_stat": "x" * 3000, "changed_files": [{"path": "file"}],
                "verify_summary": "verified", "last_message_excerpt": "",
                "structured": {"blockers": ["important"] * 3, "key_metrics": ["value"] * 4,
                               "artifacts": ["路径" * 1000] * 80}}
        before = encode_receipt(full)
        view = compact_receipt(full)
        self.assertEqual(encode_receipt(full), before)
        self.assertLessEqual(len(encode_receipt(view)), 2800)
        self.assertEqual(view["diff_stat"], "")
        self.assertEqual(view["changed_files_omitted"], 1)
        self.assertEqual(view["verify_summary"], "")
        payload = view["structured"]
        self.assertEqual(payload["blockers"], full["structured"]["blockers"])
        self.assertTrue(payload["artifacts"])
        self.assertEqual(payload["_omitted"]["artifacts"], 80 - len(payload["artifacts"]))


class RuntimeReplayTests(unittest.TestCase):
    def test_read_only_replay(self):
        samples = [
            {
                "job_id": f"synthetic_job_{idx}",
                "status": "worker_blocked" if idx % 2 else "completed",
                "passed": idx % 2 == 0,
                "diff_stat": ("diff --git a/file.py b/file.py\n" + "+" * 120 + "\n") * (idx + 2),
                "changed_files": [{"path": f"src/module_{n}.py", "change": "modified"} for n in range(12 * (idx + 1))],
                "verify_summary": "x" * (400 * (idx + 1)),
                "last_message_excerpt": "summary " * 120,
                "full_receipt_path": f"synthetic_job_{idx}/receipt.full.json",
                "events_log_path": f"synthetic_job_{idx}/events.jsonl",
                "last_message_path": f"synthetic_job_{idx}/last_message.txt",
                "structured": {
                    "status": "blocked" if idx % 2 else "ok",
                    "blockers": [f"blocker_{k}" for k in range(3)] if idx % 2 else [],
                    "key_metrics": [f"metric_{k}=1.{k}" for k in range(4)],
                    "artifacts": [f"docs/report_part_{k}_" + "a" * 40 for k in range(25 * (idx + 1))],
                },
            }
            for idx in range(6)
        ]
        maximum = 0
        for full in samples:
            before = encode_receipt(full)
            view = compact_receipt(full, max_excerpt_chars=600, max_receipt_bytes=2800)
            self.assertEqual(encode_receipt(full), before)
            size = len(encode_receipt(view))
            self.assertLessEqual(size, 2800)
            maximum = max(size, maximum)
            source = full["structured"]
            projected = view["structured"]
            omitted = projected.get("_omitted") or {}
            for key in ("blockers", "key_metrics", "artifacts"):
                if source[key]:
                    self.assertTrue(projected.get(key) or key in omitted, key)
            if len(view.get("changed_files", [])) < len(full["changed_files"]):
                self.assertEqual(view.get("changed_files_omitted"),
                                 len(full["changed_files"]) - len(view.get("changed_files", [])))
        self.assertGreater(maximum, 0)
        self.assertLessEqual(maximum, 2800)
