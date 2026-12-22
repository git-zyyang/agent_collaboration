import argparse
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

from . import __version__
from .backends.router import HeterogeneousRouter, lane_for
from .control.resume import ResumePlanner
from .control.status import render_status_summary
from .core.journal import EventJournal
from .core.storage import component, write_json
from .refresh import auto_refresh_skills, refresh
from .sched.lanes import DEFAULT_CAPACITIES, LaneScheduler


def arguments(argv):
    parser = argparse.ArgumentParser(prog="agent-collaboration")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("version", help="Show the package version")
    commands.add_parser("backends", help="List supported backends and model families")
    commands.add_parser("refresh", help="Sync the editable install, command and skills").add_argument(
        "--dry-run", action="store_true")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--runtime-root", default=".agent-collaboration", type=Path)
    for name, help_text in (("run", "Run a job"), ("submit", "Start a detached job")):
        cmd = commands.add_parser(name, help=help_text, parents=[common])
        cmd.add_argument("prompt", nargs="*")
        cmd.add_argument("--spec", type=Path, help="JSON job file")
        cmd.add_argument("--backend", choices=("auto", "shell", "codex", "agy", "colab"))
        cmd.add_argument("--model")
        cmd.add_argument("--effort")
        cmd.add_argument("--model-roles", type=Path)
        cmd.add_argument("--output-schema")
        cmd.add_argument("--private-data", action="store_true", default=None)
        cmd.add_argument("--quota-pct", type=float)
        cmd.add_argument("--token-budget", type=int)
        cmd.add_argument("--max-steps", type=int)
        cmd.add_argument("--timeout", type=int)
    wait = commands.add_parser("wait", help="Wait for submitted jobs", parents=[common])
    wait.add_argument("jobs", nargs="+")
    wait.add_argument("--timeout", type=float, default=900)
    batch = commands.add_parser("batch", help="Run a JSON DAG", parents=[common])
    batch.add_argument("file", type=Path)
    batch.add_argument("--model-roles", type=Path)
    commands.add_parser("status", help="List active jobs and blockers", parents=[common]).add_argument(
        "--blockers", action="store_true")
    commands.add_parser("cards", help="Read decision cards", parents=[common])
    resume = commands.add_parser("resume", help="Recover a job or continue a Codex thread", parents=[common])
    resume.add_argument("job")
    resume.add_argument("prompt", nargs="*")
    commands.add_parser("lanes", help="Show lane capacities and queue positions", parents=[common])
    args = parser.parse_args(argv)
    if not args.command:
        parser.print_help()
    return args


def run_job(root, task, *, submit=False):
    task.setdefault("job_id", uuid.uuid4().hex)
    task.setdefault("name", task["job_id"])
    task.setdefault("cwd", os.getcwd())
    job = component(task["job_id"])
    journal = EventJournal(root, job)
    path = journal.path.with_name("spec.json")
    write_json(path, task)
    if submit:
        router = HeterogeneousRouter(root, model_roles=task.get("model_roles"))
        lane = lane_for(router.select(task), task)
        journal.append("queued", lane=lane)
        with path.with_name("runner.log").open("ab") as log:
            proc = subprocess.Popen([sys.executable, "-m", "agent_collaboration.cli", "run",
                                     "--runtime-root", str(root), "--spec", str(path)],
                                    stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True)
        return dict(job_id=job, status="queued", pid=proc.pid)
    return HeterogeneousRouter(root, model_roles=task.get("model_roles")).run(task)


def dispatch(args):
    if args.command == "refresh":
        return refresh(dry_run=args.dry_run)
    if args.command == "backends":
        return dict(codex="openai", agy=["anthropic", "google"], shell="shell", colab="remote_gpu")
    root = args.runtime_root.resolve()
    if args.command == "lanes":
        scheduler = LaneScheduler(root)
        return dict(mode=scheduler.mode.value, lanes={
            name: dict(capacity=scheduler.capacity(name), queue=scheduler.queue(name).positions())
            for name in DEFAULT_CAPACITIES})
    if args.command == "cards":
        return [json.loads(p.read_bytes()) for p in sorted(root.glob("jobs/*/decision.json"))]
    if args.command == "wait":
        deadline = time.monotonic() + args.timeout
        receipts = []
        for job in args.jobs:
            path = root / "jobs" / component(job) / "receipt.json"
            if not path.parent.is_dir():
                raise FileNotFoundError(job)
            while not path.exists():
                if time.monotonic() >= deadline:
                    return dict(passed=False, status="timeout", job_id=job)
                time.sleep(.1)
            receipts.append(json.loads(path.read_bytes()))
        return dict(passed=all(r["passed"] for r in receipts), receipts=receipts)
    if args.command == "batch":
        data = json.loads(args.file.read_bytes())
        if isinstance(data, list):
            data = dict(jobs=data)
        router = HeterogeneousRouter(root, model_roles=args.model_roles)
        dag_id = data.get("batch_id") or uuid.uuid4().hex
        results = router.batch(dag_id, data.get("nodes") or data.get("jobs", []), data.get("profiles"))
        return dict(batch_id=dag_id, results=results,
                    passed=bool(results) and all(r["status"] == "passed" for r in results.values()))
    if args.command == "resume":
        plan = ResumePlanner(root).plan(args.job)
        if not plan["resumable"] and not (plan.get("reason") == "done" and plan["thread_id"] and args.prompt):
            return dict(plan, passed=False)
        task = json.loads((root / "jobs" / args.job / "spec.json").read_bytes())
        task.pop("job_id", None)
        if plan["thread_id"]:
            task["thread_id"] = plan["thread_id"]
        if args.prompt:
            task["prompt"] = " ".join(args.prompt)
        return run_job(root, task)
    task = json.loads(args.spec.read_bytes()) if args.spec else {}
    for key, value in vars(args).items():
        if key not in {"runtime_root", "command", "spec", "prompt"} and value is not None:
            task[key] = str(value.resolve()) if isinstance(value, Path) else value
    if args.prompt:
        task["prompt"] = " ".join(args.prompt)
    if not any(task.get(k) for k in ("prompt", "command", "colab_script", "verify_cmd")):
        raise ValueError("Supply a prompt or --spec")
    return run_job(root, task, submit=args.command == "submit")


def main(argv=None) -> int:
    args = arguments(argv)
    if not args.command:
        return 0
    if args.command != "refresh":
        auto_refresh_skills()
    if args.command == "version":
        print(__version__)
        return 0
    try:
        if args.command == "status":
            print(render_status_summary(args.runtime_root, blockers_only=args.blockers), end="")
            return 0
        data = dispatch(args)
        print(json.dumps(data, ensure_ascii=False))
        return int(isinstance(data, dict) and data.get("passed") is False)
    except (ValueError, KeyError, OSError, subprocess.SubprocessError) as exc:
        print(str(exc), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
