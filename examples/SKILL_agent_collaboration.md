---
name: agent-collaboration
description: Run local verification jobs, schedule a dependency graph, and inspect review decisions.
---

Use a dedicated runtime directory for each project. Run `agent-collaboration backends`
and `agent-collaboration lanes` to inspect available choices. Select a model explicitly
for remote review. Set `AGY_QUOTA_PCT` to the remaining quota percentage.

1. For trusted local checks, run `agent-collaboration run --backend shell 'python3 -V'`.
2. For a graph, declare unique node names, dependencies and write paths in JSON.
   Run `agent-collaboration batch examples/demo_dag.json` from the checkout.
3. Use `submit` and `wait JOB_ID` for detached work. Read `status --blockers` and
   `cards` before resuming. Ask the owner to resolve conflicting reviews.

Keep sensitive inputs local. Shell commands inherit the caller's permissions.
Review scripts before running them. Only deploy or publish with explicit permission.

Scheduling defaults to `AGENTLANE_SCHED=lanes`. Use `AGENTLANE_SCHED=legacy` for
rollback or `AGENTLANE_SCHED=shadow` to observe lanes under legacy admission.

CLI commands other than `refresh` and the worker wrapper silently sync missing
or stale skills at startup when the example file is present. Set
`AGENT_COLLAB_NO_AUTO_REFRESH=1` to opt out. Preview changes without writing
with `agent-collaboration refresh --dry-run`. Run `agent-collaboration refresh`
to sync the editable installation, command link and both skill copies.
