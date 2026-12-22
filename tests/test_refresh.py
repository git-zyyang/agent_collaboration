import io
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from agent_collaboration import __version__, cli, refresh


class SkillRefreshTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        env = patch.dict(os.environ, HOME=str(self.home), AGENT_COLLAB_NO_AUTO_REFRESH="")
        env.start()
        self.addCleanup(env.stop)
        self.paths = [self.home / folder / "skills/agent-collaboration/SKILL.md"
                      for folder in (".agents", ".codex")]
        self.skill = (Path(__file__).resolve().parents[1] / "examples/SKILL_agent_collaboration.md").read_bytes()

    def test_stale_missing_and_current(self):
        stale, missing = self.paths
        stale.parent.mkdir(parents=True)
        stale.write_bytes(b"old")
        with patch("subprocess.run") as run:
            report = refresh.auto_refresh_skills(home=self.home)
            run.assert_not_called()
        self.assertEqual(report["updated"], [str(stale), str(missing)])
        for path in self.paths:
            self.assertEqual(path.read_bytes(), self.skill)
        with patch.object(refresh, "atomic_write") as write:
            self.assertEqual(refresh.auto_refresh_skills()["updated"], [])
            write.assert_not_called()

    def test_disabled_or_missing_source(self):
        skipped = {"skipped": True, "updated": []}
        for flag in ("1", " True ", "YES"):
            with patch.dict(os.environ, AGENT_COLLAB_NO_AUTO_REFRESH=flag):
                self.assertEqual(refresh.auto_refresh_skills(), skipped)
        with patch.object(refresh, "__file__", str(self.home / "src/pkg/refresh.py")):
            self.assertEqual(refresh.auto_refresh_skills(), skipped)
        self.assertFalse(list(self.home.iterdir()))

    def test_read_only_target(self):
        first, second = self.paths
        write = refresh.atomic_write

        def restricted(path, data):
            if path == first:
                raise PermissionError("read only")
            write(path, data)

        with patch.object(refresh, "atomic_write", side_effect=restricted):
            result = refresh.auto_refresh_skills()
        self.assertFalse(result["skipped"])
        self.assertEqual(result["updated"], [str(second)])
        self.assertEqual(len(result["errors"]), 1)
        self.assertEqual(second.read_bytes(), self.skill)

    def test_cli_dry_run_and_silent_version(self):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(io.StringIO()), redirect_stderr(err):
            self.assertEqual(cli.main(["refresh", "--dry-run"]), 0)
        self.assertFalse(list(self.home.iterdir()))
        with redirect_stdout(out), redirect_stderr(err):
            self.assertEqual(cli.main(["version"]), 0)
        self.assertEqual(out.getvalue(), __version__ + "\n")
        self.assertEqual(err.getvalue(), "")
        for path in self.paths:
            self.assertEqual(path.read_bytes(), self.skill)
