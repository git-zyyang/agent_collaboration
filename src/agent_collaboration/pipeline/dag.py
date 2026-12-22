import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from graphlib import TopologicalSorter
from itertools import combinations
from pathlib import Path

from ..core.cas import CASStore
from ..core.gates import structured_failure
from ..core.receipt import encode_receipt
from ..core.storage import atomic_write, component, locked, write_json
from ..sched.leases import overlaps


def expand_nodes(nodes, profiles):
    expanded = {}
    for node in nodes:
        name = component(node["name"])
        if name in expanded:
            raise ValueError("Duplicate node")
        profile = node.get("profile")
        if profile is not None and profile not in profiles:
            raise ValueError("Unknown profile")
        spec = {**profiles.get(profile, {}), **node}
        spec.pop("profile", None)
        scope = spec.get("write_scope", spec.get("allowed_paths", ()))
        spec["write_scope"] = [str((Path(spec.get("cwd") or ".") / p).resolve()) for p in scope]
        spec["depends_on"] = list(spec.get("depends_on", ()))
        expanded[name] = spec
    return expanded


def validate(nodes):
    graph = {key: spec["depends_on"] for key, spec in nodes.items()}
    if any(parent not in graph for parents in graph.values() for parent in parents):
        raise ValueError("Unknown dependency")
    order = list(TopologicalSorter(graph).static_order())
    ancestors = {}
    for key in order:
        parents = graph[key]
        ancestors[key] = set(parents).union(*(ancestors[p] for p in parents))
        spec = nodes[key]
        separate = spec.get("family_anti_affinity", ())
        if isinstance(separate, bool):
            separate = parents if separate else ()
        if isinstance(separate, str):
            separate = [separate]
        for peer in separate:
            family = spec.get("family")
            other = nodes.get(peer, {}).get("family")
            if not family or not other or family == other:
                raise ValueError("Family anti-affinity violation")
    for a, b in combinations(order, 2):
        if a not in ancestors[b] and any(overlaps(x, y) for x in nodes[a]["write_scope"]
                                         for y in nodes[b]["write_scope"]):
            raise ValueError(f"Write conflict between {a} and {b}")
    return order


class PersistentDAG:
    def __init__(self, runtime_root, dag_id, nodes=None, *, profiles=None):
        self.root = Path(runtime_root)
        self.directory = self.root / "dags" / component(dag_id)
        self.path = self.directory / "dag.json"
        self.guard = self.directory / ".lock"
        self.cas = CASStore(self.root)
        self.reference = "dag-" + hashlib.sha256(dag_id.encode()).hexdigest()
        with locked(self.guard):
            if nodes is not None:
                if self.path.exists():
                    raise FileExistsError(self.path)
                specs = expand_nodes(nodes, profiles or {})
                validate(specs)
                write_json(self.path, {"nodes": specs, "results": {}})
            self._load()

    def _load(self):
        record = json.loads(self.path.read_bytes())
        self.nodes = record["nodes"]
        self.results = record["results"]
        self.order = validate(self.nodes)

    def _save(self, name, status, **fields):
        self.results[name] = dict(status=status, **fields)
        write_json(self.path, dict(nodes=self.nodes, results=self.results))

    def _inputs(self, parents):
        inputs = {}
        for parent in parents:
            ref = self.results[parent]
            try:
                data = Path(ref["path"]).read_bytes()
            except FileNotFoundError:
                data = self.cas.get(ref["sha256"])
            if hashlib.sha256(data).hexdigest() != ref["sha256"]:
                raise ValueError("Receipt checksum mismatch")
            inputs[parent] = json.loads(data)
        return inputs

    def run(self, execute, *, max_workers=1):
        with locked(self.guard), ThreadPoolExecutor(max_workers=max_workers) as pool:
            self._load()
            graph = TopologicalSorter({name: spec["depends_on"] for name, spec in self.nodes.items()})
            graph.prepare()
            while graph.is_active():
                ready = graph.get_ready()
                pending = {}
                for name in ready:
                    if name in self.results:
                        if self.results[name]["status"] == "running":
                            self._save(name, "failed", reason="interrupted")
                        continue
                    spec = self.nodes[name]
                    parents = spec["depends_on"]
                    if any(self.results[p]["status"] != "passed" for p in parents):
                        self._save(name, "blocked", reason="upstream")
                        continue
                    self._save(name, "running")
                    try:
                        pending[name] = pool.submit(execute, dict(spec), self._inputs(parents))
                    except Exception as exc:
                        self._save(name, "failed", reason=type(exc).__name__)
                for name, future in pending.items():
                    try:
                        receipt = future.result()
                        data = encode_receipt(receipt)
                        path = self.directory / name / "receipt.full.json"
                        atomic_write(path, data)
                        digest = self.cas.put(data, job_id=self.reference)
                        passed = (receipt.get("passed") is True and
                                  receipt.get("status") not in {"failed", "blocked", "partial", "PAUSE"} and
                                  not structured_failure(self.nodes[name].get("mode", "execute"), receipt.get("structured")))
                    except Exception as exc:
                        self._save(name, "failed", reason=type(exc).__name__)
                        continue
                    self._save(name, "passed" if passed else "failed", path=str(path.absolute()),
                               sha256=digest)
                graph.done(*ready)
            self.cas.release(self.reference)
            return self.results
