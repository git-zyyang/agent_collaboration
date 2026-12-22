## Agent collaboration

Add these instructions to your Antigravity or Gemini CLI project instructions,
or to CLAUDE.md for Claude Code. Install from the checkout with
`python3 -m pip install -e .` and add the Python scripts directory to PATH.

Use `agent-collaboration submit --backend shell 'python3 -m unittest'` for a trusted
local check, then `agent-collaboration wait JOB_ID`. Use the same working directory
or pass the same `--runtime-root` to every command. Inspect `status --blockers` and
`cards` before continuing. Keep private data on local commands. Require an explicit
model for remote reviews and set `family_anti_affinity` to the upstream node names.
Review the two verdicts when a decision card appears.
