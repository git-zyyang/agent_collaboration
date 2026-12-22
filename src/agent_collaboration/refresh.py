import hashlib
import json
import os
import subprocess
import sys
import sysconfig
from pathlib import Path

from .core.storage import atomic_write, write_json


def _skill_paths(home):
    return [home / folder / "skills/agent-collaboration/SKILL.md" for folder in (".agents", ".codex")]


def auto_refresh_skills(*, home: Path | None = None) -> dict:
    if os.environ.get("AGENT_COLLAB_NO_AUTO_REFRESH", "").strip().lower() in {"1", "true", "yes"}:
        return {"skipped": True, "updated": []}
    try:
        package = Path(__file__).resolve().parents[2]
        skill_src = package / "examples/SKILL_agent_collaboration.md"
        skill = skill_src.read_bytes()
        targets = _skill_paths(home if home is not None else Path.home())
    except FileNotFoundError:
        return {"skipped": True, "updated": []}
    except (OSError, RuntimeError) as exc:
        return {"skipped": False, "updated": [], "errors": [str(exc)]}

    report = {"skipped": False, "updated": [], "errors": []}
    for path in targets:
        try:
            if path.is_file() and path.read_bytes() == skill:
                continue
            atomic_write(path, skill)
            report["updated"].append(str(path))
        except OSError as exc:
            report["errors"].append(str(exc))
    return report


def source_hash(package):
    digest = hashlib.sha256()
    paths = [package / "pyproject.toml", package / "examples/SKILL_agent_collaboration.md",
             *sorted((package / "src/agent_collaboration").rglob("*.py"))]
    for path in paths:
        digest.update(str(path.relative_to(package)).encode() + b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def refresh(*, dry_run=False, install=False):
    package = Path(__file__).resolve().parents[2]
    home = Path.home()
    command = "agent-collaboration"
    link = home / ".local/bin" / command
    state = home / ".local/share" / command / "refresh.json"
    previous = json.loads(state.read_bytes()) if state.is_file() else {}
    digest = source_hash(package)
    skill = (package / "examples/SKILL_agent_collaboration.md").read_bytes()
    copies = _skill_paths(home)
    stale = [p for p in copies if not p.is_file() or p.read_bytes() != skill]
    managed = sys.prefix == sys.base_prefix and (Path(sysconfig.get_path("stdlib")) / "EXTERNALLY-MANAGED").exists()
    scripts = state.parent / "venv/bin" if managed else Path(sysconfig.get_path("scripts"))
    target = scripts / command
    python = str(scripts / "python3") if managed else sys.executable
    pip = [python, "-m", "pip", "install", "--no-build-isolation", "--no-deps", "-e", str(package)]
    identity = {"package": str(package), "python": python}
    needs_install = (install or any(previous.get(k) != v for k, v in identity.items())
                     or not os.access(target, os.X_OK) or target.is_symlink())
    relink = link != target and (not link.is_symlink() or link.resolve() != target.resolve())
    report = dict(dry_run=dry_run, source_hash=digest, changed=previous.get("hash") != digest,
                  entry=str(link), target=str(target), relink=relink, skills=[str(p) for p in stale],
                  install=pip if needs_install else [])
    if dry_run:
        return report
    if needs_install:
        if managed and not Path(python).is_file():
            subprocess.run([sys.executable, "-m", "venv", "--system-site-packages", "--without-pip",
                            str(scripts.parent)], check=True)
        subprocess.run(pip, check=True, stdout=sys.stderr)
    if not os.access(target, os.X_OK):
        raise FileNotFoundError(target)
    if relink:
        link.parent.mkdir(parents=True, exist_ok=True)
        tmp = link.with_name(f".{command}.{os.getpid()}")
        tmp.symlink_to(target)
        os.replace(tmp, link)
    for path in stale:
        atomic_write(path, skill)
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    subprocess.run([str(link), "version"], cwd=home, env=env, check=True, stdout=subprocess.PIPE)
    write_json(state, dict(identity, hash=digest))
    return report
