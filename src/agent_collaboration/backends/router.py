import json
import subprocess
import time
from contextlib import nullcontext
from graphlib import TopologicalSorter
from pathlib import Path

from ..control.cards import DecisionCard
from ..core.journal import EventJournal
from ..core.receipt import compact_receipt, encode_receipt
from ..core.storage import atomic_write, component, write_json
from ..pipeline.dag import PersistentDAG, expand_nodes
from ..sched.lanes import LaneScheduler, WarmThenFanOutGroup
from ..sched.leases import ExclusivePathLease
from .agy import AgyBackend, family_for
from .base import failure, spec
from .codex import CodexBackend
from .colab import ColabBackend
from .shell import ShellBackend


class _Unsuccessful(Exception):
    pass


def lane_for(name, task):
    if name == "shell":
        return "local_light"
    if name == "colab":
        return "gpu_remote"
    return "cloud_ro" if task.get("sandbox", "read-only") == "read-only" else "local_heavy"


def excluded_families(task, peers):
    separate = task.get("family_anti_affinity")
    if not separate:
        return set()
    if separate is True:
        separate = task.get("depends_on") or list(peers)
        if not separate:
            raise ValueError("family_anti_affinity")
    if isinstance(separate, str):
        separate = [separate]
    excluded = set()
    for key in separate:
        family = peers[key].get("family") if key in peers else key
        if not family or key not in peers and family not in {"openai", "google", "anthropic", "remote_gpu", "shell"}:
            raise ValueError("family_anti_affinity")
        excluded.add(family)
    return excluded


class HeterogeneousRouter:
    def __init__(self, runtime_root, backends=None, *, model_roles=None, metrics=None, scheduler=None):
        self.root = Path(runtime_root).resolve()
        self.backends = backends or {"codex": CodexBackend(model_roles), "agy": AgyBackend(),
                                     "shell": ShellBackend(), "colab": ColabBackend()}
        self.metrics = metrics or {}
        self.scheduler = scheduler or LaneScheduler(self.root)

    def family(self, name, task):
        backend = self.backends[name]
        if isinstance(backend, AgyBackend):
            return family_for(task.get("model") or backend.model)
        return backend.family

    def select(self, task, peers=None):
        task = spec(task)
        excluded = excluded_families(task, peers or {})
        requested = task.get("backend", "auto")
        model = task.get("model")
        if requested == "auto":
            if task.get("command") or task.get("verify_cmd") and not task.get("prompt"):
                requested = "shell"
            elif task.get("colab_script"):
                requested = "colab"
            elif model:
                requested = "agy" if model.lower().startswith(("gemini-", "claude-")) else "codex"
        candidates = []
        reason = "no_eligible_backend"
        for name, backend in self.backends.items():
            if requested not in ("auto", name):
                continue
            if requested == "auto" and name in {"shell", "colab"}:
                continue
            if task.get("private_data") and name != "shell":
                reason = "privacy_blocked"
                continue
            if isinstance(backend, AgyBackend) and not (model or backend.model):
                if requested == name:
                    reason = "model_required"
                continue
            family = self.family(name, task)
            if family in excluded or task.get("family") and family != task["family"]:
                reason = "family_anti_affinity"
                continue
            stats = self.metrics.get(name, {})
            quota = stats.get("quota_pct", 100)
            if isinstance(backend, AgyBackend):
                quota = stats.get("quota_pct", backend.remaining(task))
                if min(quota, backend.remaining(task)) < backend.quota_guard_pct and not excluded:
                    reason = "quota_blocked"
                    continue
            queued = stats.get("queue")
            if queued is None:
                queued = len(self.scheduler.queue(lane_for(name, task)).positions())
            score = stats.get("cost", 0) + queued + (100 - quota) / 100
            candidates.append((score, name))
        if not candidates:
            raise ValueError(reason)
        return min(candidates)[1]

    def reconcile(self, job_id, reports):
        votes = []
        for report in reports:
            structured = report.get("structured") or {}
            vote = report.get("verdict", structured.get("verdict"))
            if vote is None:
                vote = report.get("decision", structured.get("decision"))
            if vote is None:
                vote = structured.get("status") or structured.get("verification_status")
            if vote is None and report.get("status") in {"passed", "failed", "verify_failed", None}:
                vote = report.get("response") or report.get("passed")
            if report.get("family") and vote is not None:
                votes.append(dict(family=report["family"], verdict=vote, job_id=report.get("job_id")))
        if not any(a["family"] != b["family"] and a["verdict"] != b["verdict"]
                   for a in votes for b in votes):
            return None
        evidence = tuple(f"jobs/{v['job_id']}/receipt.json" for v in votes if v["job_id"])
        card = DecisionCard(job_id, "heterogeneous_disagreement", tuple(votes), evidence,
                            ("review", "revise", "cancel"))
        path = card.write(self.root)
        EventJournal(self.root, job_id).append("paused", reason=card.reason, card=str(path))
        return card

    def _write_receipt(self, journal, result):
        full_path = journal.path.with_name("receipt.full.json")
        write_json(full_path, result)
        result["full_receipt_path"] = str(full_path)
        compact = compact_receipt(result) if len(encode_receipt(result)) > 2800 else result
        atomic_write(journal.path.with_name("receipt.json"), encode_receipt(compact))

    def run(self, task, peers=None):
        task = spec(task)
        peers = peers or {}
        job = component(task.get("job_id") or task["name"])
        journal = EventJournal(self.root, job)
        task["job_dir"] = str(journal.path.parent)
        started = time.monotonic()
        card = self.reconcile(job, peers.values()) if len(peers) > 1 else None
        if card:
            result = failure("PAUSE", job_id=job, reason=card.reason, card=str(journal.path.with_name("decision.json")))
            self._write_receipt(journal, result)
            return result
        try:
            name = self.select(task, peers)
            lane = lane_for(name, task)
            session = task.get("session", "default")
            journal.append("queued", lane=lane, session=session)
            key = task.get("cache_key")
            warm = WarmThenFanOutGroup(self.root, key).acquire(job, session) if key else nullcontext(False)
            scope = [str((Path(task.get("cwd") or ".") / p).resolve())
                     for p in task.get("write_scope", task.get("allowed_paths", ()))]
            with warm as first, self.scheduler.acquire(lane, job, session) as slot, ExclusivePathLease(self.root, scope):
                journal.append("leased", slot=slot, write_scope=scope)
                journal.append("started", warm=first, backend=name)
                if peers and name not in ("shell", "colab"):
                    task["prompt"] += "\n" + json.dumps(peers, ensure_ascii=False)
                result = self.backends[name].run(task)
                result.update(backend=name, family=self.family(name, task), lane=lane, job_id=job, warm=first)
                if name == "shell":
                    journal.append("verify", passed=result["passed"], exit_code=result.get("exit_code"))
                if result.get("usage") or result.get("thread_id"):
                    journal.append("usage", billable_tokens=(result.get("usage") or {}).get("billable_tokens", 0),
                                   thread_id=result.get("thread_id"))
                if not result["passed"]:
                    raise _Unsuccessful
        except _Unsuccessful:
            pass
        except subprocess.TimeoutExpired:
            result = failure("timeout")
        except (ValueError, OSError, subprocess.SubprocessError) as exc:
            result = failure(str(exc) if isinstance(exc, ValueError) else type(exc).__name__)
        result.update(job_id=job, duration_sec=time.monotonic() - started)
        if peers and (task.get("family_anti_affinity") or task.get("mode") == "audit"):
            card = self.reconcile(job, [*peers.values(), result])
        if card:
            result.update(status="PAUSE", passed=False, reason=card.reason, card=str(journal.path.with_name("decision.json")))
        else:
            if not result["passed"]:
                journal.append("finding", reason=result["status"])
            journal.append("done", passed=result["passed"], duration_sec=result["duration_sec"])
        self._write_receipt(journal, result)
        return result

    def batch(self, dag_id, nodes, profiles=None):
        specs = expand_nodes(nodes, profiles or {})
        graph = {key: item["depends_on"] for key, item in specs.items()}
        for key in TopologicalSorter(graph).static_order():
            if key not in specs:
                raise ValueError("Unknown dependency")
            item = specs[key]
            parents = {k: specs[k] for k in graph[key]}
            if any(p.get("private_data") for p in parents.values()):
                item["private_data"] = True
            name = self.select(item, parents)
            item.update(backend=name, family=self.family(name, item), job_id=f"{dag_id}.{key}")
        dag = PersistentDAG(self.root, dag_id, list(specs.values()))
        results = dag.run(self.run, max_workers=6)
        # 同组并行冷审可能没有汇合节点，仍需保存相互矛盾的裁决。
        reviews = {}
        for key, item in specs.items():
            if item.get("mode") != "audit" or "path" not in results[key]:
                continue
            group = (item.get("cache_key"), tuple(sorted(graph[key])))
            reviews.setdefault(group, []).append(key)
        for index, keys in enumerate(reviews.values()):
            if len(keys) < 2 or any(set(keys).issubset(parents) and "path" in results[k]
                                    for k, parents in graph.items()):
                continue
            job = f"{dag_id}.review.{index}"
            card = self.reconcile(job, dag._inputs(keys).values())
            if card:
                results[job] = dict(status="PAUSE", card=str(self.root / "jobs" / job / "decision.json"))
        return results
