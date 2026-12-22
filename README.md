<p align="center">
  <img src="docs/assets/hero_banner.svg" alt="Agent Collaboration: Multi-Lane Agent Orchestration" width="100%" />
</p>

<p align="center">
  <strong>English</strong> · <a href="README_CN.md">简体中文</a>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-0f766e.svg" alt="MIT License" /></a>
  <img src="https://img.shields.io/badge/python-3.10%2B-1d4ed8.svg" alt="Python 3.10+" />
  <img src="https://img.shields.io/badge/dependencies-zero%20runtime-0369a1.svg" alt="Zero Runtime Dependencies" />
  <img src="https://img.shields.io/badge/platform-macOS%20%7C%20Linux-334155.svg" alt="macOS and Linux" />
</p>

**Agent Collaboration** is a zero-dependency Python orchestration engine for coordinating heterogeneous CLI agents, background workers, and deterministic verification scripts across a single workstation or multi-backend setup.

When an orchestrator delegates real engineering, data analysis, or review work to background CLI agents, ad-hoc scripts fail in four predictable ways:

1. **Flat concurrency queues cause head-of-line blocking.** Fast cloud reviews stall behind heavy local builds, and spinning retry loops waste CPU and memory on laptops.
2. **Oversized outputs corrupt context or get silently truncated.** Dumping full tool logs floods the coordinator window, while naive byte-slicing wipes out structured blockers and file diffs.
3. **Partial results slip past loose completion checks.** Background jobs that exit zero with unresolved blockers or partial status still trigger downstream stages.
4. **Autonomous repair loops drift without hard guardrails.** Unbounded retries can burn token budgets, mutate verification scripts, or execute irreversible external actions.

Agent Collaboration replaces brittle wrapper scripts with a four-layer local control plane built entirely on the Python standard library and POSIX kernel file locks.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Multi-Lane MCS Scheduling & Reproducible Benchmark](#multi-lane-mcs-scheduling--reproducible-benchmark)
- [Tiered Autonomy Loop & Human Decision Cards](#tiered-autonomy-loop--human-decision-cards)
- [Zero-Loss Receipt Bus & Heterogeneous Backends](#zero-loss-receipt-bus--heterogeneous-backends)
- [Quick Start](#quick-start)
- [CLI Reference](#cli-reference)
- [Scheduling Modes & Environment Variables](#scheduling-modes--environment-variables)
- [Integrating with AI Coding Agents & Global Auto-Refresh](#integrating-with-ai-coding-agents--global-auto-refresh)
- [Plugin Architecture](#plugin-architecture)
- [Project Layout](#project-layout)
- [Security, Privacy & Verification](#security-privacy--verification)
- [License](#license)

---

## Architecture Overview

<p align="center">
  <img src="docs/assets/architecture.svg" alt="Four-Layer Architecture Overview" width="100%" />
</p>

*Figure 1. Four-layer control plane separating lossless persistence, daemonless multi-lane admission, autonomous repair control, and pluggable heterogeneous backends.*

| Layer | Core Modules | Key Responsibilities |
| :--- | :--- | :--- |
| **Layer 0: Contract & Receipt Bus** | `core/cas.py`, `core/journal.py`, `core/receipt.py`, `core/gates.py`, `core/spec.py` | Content-addressed artifact storage, append-only `events.jsonl`, lossless `receipt.full.json`, `<= 2.8 KB` priority-projected coordinator receipts, and fail-closed completion gates. |
| **Layer 1: Multi-Lane Scheduler & Leases** | `sched/lanes.py`, `sched/mcs_queue.py`, `sched/leases.py`, `sched/probes.py` | Five isolated workload lanes, daemonless MCS-style `flock` ticket queues with anti-starvation aging, macOS and Linux memory-pressure probes, exclusive path leases, and APFS copy-on-write snapshots. |
| **Layer 2: Control Plane & Autonomy** | `control/status.py`, `control/blockers.py`, `control/cards.py`, `control/resume.py`, `pipeline/dag.py`, `pipeline/loop.py`, `pipeline/policy.py` | Multi-session blocker summaries, persistent DAG execution with crash recovery, bounded `EXEC -> VERIFY -> FIX -> AUDIT` loops with SHA-256 verify locks, and structured `DecisionCard` pauses. |
| **Layer 3: Backends & Plugins** | `backends/codex.py`, `backends/agy.py`, `backends/colab.py`, `backends/shell.py`, `backends/router.py`, `plugins/registry.py` | Unified routing across Codex, Agy, Colab, and trusted Shell backends, cross-family anti-affinity for independent review, quota and privacy guards, and clean host-plugin separation. |

---

## Multi-Lane MCS Scheduling & Reproducible Benchmark

Instead of forcing every job through one flat slot pool, Agent Collaboration classifies tasks into five lanes with independent admission budgets, a default global concurrency limit of `10` with one slot reserved for `interactive`, and POSIX `flock` ticket chains. Because locks bind to kernel file descriptors, any worker terminated by `SIGKILL` releases its lock immediately, and leftover ticket files are automatically pruned on the next admission scan with zero background daemon overhead.

| Lane | Default Capacity | Typical Workloads | Dynamic Adaptation |
| :--- | :---: | :--- | :--- |
| `interactive` | `1` | High-priority interactive steps | Dedicated fast lane isolated from batch backlogs |
| `cloud_ro` | `6` | Read-only remote code review, audits, document QA | Drops to `0` only on critical memory pressure or after a caller reports HTTP 429 via `LaneScheduler.report_429()` |
| `local_heavy` | `1–3` | Local builds, regressions, data pipelines, heavy edits | On macOS, scales primarily by kernel memory pressure (`normal` `3`, `warning` `2`, `critical` or `< 5 GiB` free disk or `>= 1.5x` RAM swap `1`); on Linux, throttles conservatively at `>= 8%` and `>= 25%` swap |
| `local_light` | `2` | Fast local scripts, linters, lightweight checks | Keeps quick verifications moving alongside heavy local jobs |
| `gpu_remote` | `2` | Remote GPU workloads via Colab CLI | Decoupled from local CPU and RAM contention |

<p align="center">
  <img src="docs/assets/lanes_benchmark.svg" alt="Flat vs Five-Lane MCS Scheduling Benchmark" width="100%" />
</p>

*Figure 2. Reproducible 130-job golden discrete-event simulation bundled in `tests/test_p1_mcs_sim.py` comparing a flat 5-slot pool against five-lane MCS scheduling.*

| Lane | Jobs | Flat P90 Wait | Lanes P90 Wait | Flat Max Wait | Lanes Max Wait | P90 Reduction |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `interactive` | 10 | `40 s` | **`0 s`** | `40 s` | **`0 s`** | **-100.0%** |
| `cloud_ro` | 70 | `34 s` | **`10 s`** | `34 s` | **`10 s`** | **-70.6%** |
| `local_light` | 10 | `34 s` | **`10 s`** | `34 s` | **`10 s`** | **-70.6%** |
| `gpu_remote` | 10 | `40 s` | **`10 s`** | `40 s` | **`10 s`** | **-75.0%** |
| `local_heavy` | 30 | `0 s` | **`0 s`** | `0 s` | **`0 s`** | **Unchanged** |

Reproduce these exact figures locally from the repository root:

```sh
python3 -m unittest tests/test_p1_mcs_sim.py -v
```

For cache-sensitive parallel sweeps such as multi-section audits sharing the same prompt prefix, `WarmThenFanOutGroup` serializes the first probe job to warm the prompt cache and fans out the remaining jobs only after the warm run exits cleanly. Before parallel write jobs start, `ExclusivePathLease` resolves real paths and blocks until overlapping ancestor or descendant write scopes release, or fails immediately when `timeout=0` is requested.

---

## Tiered Autonomy Loop & Human Decision Cards

`AutonomyLoop` in `src/agent_collaboration/pipeline/loop.py` separates mechanical fixes that can safely run unattended from high-stakes decisions that require human approval. Callers supply the `verify` callback, `audit` callback, and write scope while the loop enforces hard stopping and escalation rules.

<p align="center">
  <img src="docs/assets/autonomy_loop.svg" alt="Tiered Autonomy State Machine and DecisionCard Escalation" width="100%" />
</p>

*Figure 3. Bounded `EXEC -> VERIFY -> FIX -> AUDIT` execution loop with SHA-256 verification script pinning and immediate `DecisionCard` escalation on policy redlines.*

Hard guardrails enforced in code:

- **Maximum 3 repair rounds:** `max_fixes` is hard-capped to `0..3` at construction time.
- **Strict defect reduction:** Every `FIX` round must strictly reduce the verified defect count; flat or rising counts trigger immediate pause.
- **Verification script tamper detection:** `verify_files` and `threshold_files` are SHA-256 hashed before `EXEC` and re-verified before and after every step. Any detected modification triggers `verify_changed` and halts the loop immediately.
- **Budget and wall-clock circuit breakers:** Exceeding `token_budget` or `wall_seconds` halts execution cleanly and preserves resumable thread state.
- **Redline and conflict escalation:** Whenever callbacks or structured reports flag substantive conflicts, author-edit collisions, external write requests, privacy violations, or conflicting verdicts across heterogeneous reviewers, the loop pauses immediately and emits a structured `DecisionCard` under `<runtime_root>/jobs/<job_id>/decision.json`.

---

## Zero-Loss Receipt Bus & Heterogeneous Backends

<p align="center">
  <img src="docs/assets/receipt_and_backends.svg" alt="Zero-Loss Receipt Projection and Heterogeneous Backend Router" width="100%" />
</p>

*Figure 4. Left: lossless `receipt.full.json` paired with a `<= 2.8 KB` coordinator projection that preserves blockers and marks omitted slices explicitly. Right: multi-backend routing with cross-family anti-affinity and privacy enforcement.*

### Lossless Receipts with Bounded Coordinator Context

Every routed job writes its full record to `receipt.full.json` and projects compact JSON via `compact_receipt()` to `receipt.json` targeting `<= 2,800` UTF-8 bytes whenever the full payload exceeds that budget, raising `ValueError` if even required references cannot fit:

1. **Priority preservation:** `blockers`, `key_metrics`, `artifacts`, `status`, and `passed` stay intact first; verbose `diff_stat`, long `changed_files` lists, and oversized raw excerpts or unstructured `response` bodies compact down to fit the `2,800`-byte cap while remaining lossless in `receipt.full.json`.
2. **Explicit omission metadata:** Whenever `changed_files` or `structured` entries are shortened, the projected receipt records `changed_files_omitted` or `_omitted: {..., "ref": "receipt.full.json"}` so downstream agents never mistake compacted arrays for empty results.
3. **Fail-closed gates:** For structured receipts in `execute` mode, `status == "partial"`, `status == "blocked"`, `verification_status` of `incomplete` or `failed`, or non-empty meaningful `blockers` evaluate to `passed: false`, blocking downstream DAG nodes automatically; `ShellBackend` evaluates pass or fail directly from its process exit code.

### Four Pluggable Backends

| Backend | Provider Family | Intended Role | Built-In Guards |
| :--- | :--- | :--- | :--- |
| `codex` | `openai` | Heavy multi-file builds, refactors, regressions, structured audits | Explicit model resolution, JSON schema validation, thread resume, router-enforced `private_data` block |
| `agy` | `anthropic`, `google` | Independent cross-family audits and secondary reasoning | Stream-JSON result status check, anti-vacuous exit-0 guard, effort-flag deduplication, `AGY_QUOTA_PCT` 25% reserve guard, router-enforced `private_data` block |
| `colab` | `remote_gpu` | Remote GPU scripts via Colab CLI | Hard rejection when `private_data: true` |
| `shell` | `shell` | Deterministic local verification commands and build checks | Runs strictly on local machine with caller permissions |

Setting `family_anti_affinity` on an audit node excludes the upstream node's model family so the router picks an eligible alternative family when available, or rejects dispatch if no other family matches, preventing single-family self-review.

---

## Quick Start

### 1. Install

Requires **Python 3.10+** on **macOS** or **Linux**. Zero external runtime packages are needed.

```sh
git clone https://github.com/git-zyyang/agent_collaboration.git
cd agent_collaboration
python3 -m pip install --no-build-isolation --no-deps -e .
```

### 2. Inspect Lanes and Backends

```sh
agent-collaboration version
agent-collaboration lanes
agent-collaboration backends
```

### 3. Run the Bundled 3-Node Local DAG

The bundled `examples/demo_dag.json` executes `prepare -> verify -> report` locally using `shell` and requires no cloud credentials. Review the commands in `examples/demo_dag.json` before running:

```sh
agent-collaboration batch examples/demo_dag.json
agent-collaboration status --blockers
agent-collaboration cards
```

### 4. Submit Detached Work and Wait

```sh
agent-collaboration submit --backend shell "python3 -m unittest discover -s tests"
agent-collaboration wait <JOB_ID>
```

### 5. Run the Full Test Suite

```sh
python3 -m unittest discover -s tests -v
```

---

## CLI Reference

Every stateful command except `version`, `backends`, and `refresh` accepts `--runtime-root <dir>` with default `.agent-collaboration`. Keep the same working directory or pass the same `--runtime-root` across `submit`, `wait`, `status`, `cards`, and `resume`.

| Command | Purpose | Key Options |
| :--- | :--- | :--- |
| `agent-collaboration version` | Print installed package version | None |
| `agent-collaboration backends` | Show available backends and provider families | None |
| `agent-collaboration lanes` | Show current scheduler mode, dynamic lane capacities, and queues | `--runtime-root` |
| `agent-collaboration run [PROMPT]` | Execute a single job synchronously and print its JSON receipt | `--runtime-root`, `--spec`, `--backend`, `--model`, `--effort`, `--model-roles`, `--output-schema`, `--private-data`, `--quota-pct`, `--token-budget`, `--max-steps`, `--timeout` |
| `agent-collaboration submit [PROMPT]` | Start a detached background job and return `job_id` plus `pid` | Same options as `run` |
| `agent-collaboration wait JOB [JOB ...]` | Block until one or more submitted jobs emit receipts | `--runtime-root`, `--timeout` |
| `agent-collaboration batch FILE.json` | Execute a persistent DAG defined in JSON | `--model-roles`, `--runtime-root` |
| `agent-collaboration status` | Render compact summary of active jobs and failures | `--blockers`, `--runtime-root` |
| `agent-collaboration cards` | Output pending `DecisionCard` payloads as JSON | `--runtime-root` |
| `agent-collaboration resume JOB [PROMPT]` | Re-run a recoverable job or continue a completed Codex thread with a follow-up prompt | `--runtime-root` |
| `agent-collaboration refresh` | Sync editable install, `~/.local/bin/agent-collaboration`, and skills | `--dry-run` |

### JSON DAG Schema Example

```json
{
  "batch_id": "cross_family_review",
  "jobs": [
    {
      "name": "primary_audit",
      "backend": "codex",
      "mode": "audit",
      "prompt": "Audit the changed modules for contract regressions."
    },
    {
      "name": "secondary_audit",
      "backend": "agy",
      "model": "claude-example",
      "mode": "audit",
      "depends_on": ["primary_audit"],
      "family_anti_affinity": ["primary_audit"],
      "prompt": "Independently verify the primary audit findings and edge cases."
    }
  ]
}
```

---

## Scheduling Modes & Environment Variables

| Variable | Default | Behavior |
| :--- | :--- | :--- |
| `AGENTLANE_SCHED` | `lanes` | `lanes` enables five-lane MCS admission; `legacy` falls back to a flat 5-slot pool; `shadow` keeps legacy admission and invokes an optional `shadow_observer` callback on `LaneScheduler.acquire()` to record lane telemetry. |
| `AGENTLANE_LOCAL_HEAVY_CAP` | `3` | Positive integer overriding the `local_heavy` ceiling under `normal` pressure; `warning` caps at `min(cap, 2)`, `critical` or `< 5 GiB` disk or extreme swap always throttles to `1`, and invalid values raise `ValueError`. |
| `AGENT_COLLAB_NO_AUTO_REFRESH` | unset | Set to `1`, `true`, or `yes` to disable silent startup skill sync. |
| `AGY_QUOTA_PCT` | `100` | Remaining quota percentage checked by `AgyBackend` against its `25%` reserve guard; nodes declaring `family_anti_affinity` remain eligible below `25%` for cross-family audits. |

---

## Integrating with AI Coding Agents & Global Auto-Refresh

Agent Collaboration ships ready-to-use integration templates under `examples/`:

- **`examples/agents_md_snippet.md`:** Drop-in rule snippet for Antigravity, Gemini CLI, Codex `AGENTS.md`, or Claude Code `CLAUDE.md`.
- **`examples/SKILL_agent_collaboration.md`:** Reusable Agent Skill definition synced to `~/.agents/skills/agent-collaboration/SKILL.md` and `~/.codex/skills/agent-collaboration/SKILL.md`.
- **`examples/model-roles.example.json`:** Template for mapping worker roles and context window limits.

### Global Sync & Silent Auto-Refresh

1. **Preview without modifying files:**
   ```sh
   agent-collaboration refresh --dry-run
   ```
2. **Apply full global sync** including editable installation, `~/.local/bin/agent-collaboration` symlink, and both skill directories:
   ```sh
   agent-collaboration refresh
   ```
3. **Zero-friction ongoing updates:** After editable installation, source changes take effect globally right away. On every CLI command other than `refresh`, `auto_refresh_skills()` silently checks whether either installed `SKILL.md` copy is missing or outdated and atomically updates it without spawning subprocesses or polluting `stdout`. Read-only sandboxes degrade silently without error.

---

## Plugin Architecture

Host-specific workflows, custom verification presets, and private profiles stay cleanly outside the open-source core via `PluginRegistry` in `src/agent_collaboration/plugins/registry.py`.

```python
from agent_collaboration.plugins.registry import PluginRegistry

registry = PluginRegistry()
registry.register(
    "workflow",
    {
        "verify_presets": ("unit", "lint"),
        "redlines": ("external_write", "private_data_export"),
    },
    api_version=1,
)
```

This core-versus-plugin boundary keeps your internal presets, paths, and domain rules isolated in your private workspace while the orchestration engine remains reusable and safe to share.

---

## Project Layout

```text
agent_collaboration/
├── README.md
├── README_CN.md
├── CHANGELOG.md
├── LICENSE
├── pyproject.toml
├── docs/
│   └── assets/        # English (*.svg) and Chinese (*_zh.svg) architecture & benchmark diagrams
├── examples/
│   ├── SKILL_agent_collaboration.md
│   ├── agents_md_snippet.md
│   ├── demo_dag.json
│   └── model-roles.example.json
├── src/agent_collaboration/
│   ├── cli.py
│   ├── refresh.py
│   ├── core/          # cas.py, gates.py, journal.py, receipt.py, spec.py, storage.py
│   ├── sched/         # lanes.py, leases.py, mcs_queue.py, probes.py
│   ├── control/       # blockers.py, cards.py, resume.py, status.py
│   ├── pipeline/      # dag.py, loop.py, policy.py
│   ├── backends/      # agy.py, base.py, codex.py, colab.py, router.py, shell.py
│   └── plugins/       # registry.py
└── tests/
    ├── test_p0_core.py
    ├── test_p1_mcs_sim.py
    ├── test_p2_control_and_loop.py
    ├── test_p3_backends_and_oss.py
    └── test_refresh.py
```

---

## Security, Privacy & Verification

- **Local execution boundary:** `ShellBackend` inherits the caller's local permissions. Always review JSON DAGs and scripts from untrusted sources before running `run`, `submit`, or `batch`.
- **Private data guard:** Tasks marked `private_data: true` are blocked from routing to remote backends such as `codex`, `agy`, or `colab` and stay strictly local.
- **No bundled credentials:** Third-party CLIs such as `codex`, `agy`, and `colab` must be installed and authenticated separately by the user.
- **Local receipt schema checks:** Built-in JSON schema validation enforces `type`, `enum`, `properties`, `required`, `additionalProperties`, `items`, `maxLength`, and `minimum`. Unsupported schema constraints fail closed.

---

## License

Released under the [MIT License](LICENSE).
