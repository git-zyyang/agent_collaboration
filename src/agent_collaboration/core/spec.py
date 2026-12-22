from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ResourceVector:
    cpu: int = 1
    memory_mb: int = 0
    gpu: int = 0


@dataclass(frozen=True, slots=True)
class TaskSpec:
    name: str
    prompt: str
    mode: str = "execute"
    sandbox: str = "read-only"
    worktree: bool = False
    allowed_paths: tuple[str, ...] = ()
    depends_on: tuple[str, ...] = ()
    resources: ResourceVector = ResourceVector()
    backend: str = "auto"
    model: str | None = None
    effort: str | None = None
    private_data: bool = False
    family_anti_affinity: tuple[str, ...] | bool = ()
    cache_key: str | None = None
    output_schema: str | None = None
    token_budget: int | None = None
    max_steps: int | None = None
    timeout: int = 900
    cwd: str | None = None
    command: tuple[str, ...] | str | None = None
    colab_script: str | None = None
    quota_pct: float | None = None

    def __post_init__(self) -> None:
        for key in ("allowed_paths", "depends_on"):
            object.__setattr__(self, key, tuple(getattr(self, key)))
        for key in ("family_anti_affinity", "command"):
            if isinstance(getattr(self, key), list):
                object.__setattr__(self, key, tuple(getattr(self, key)))
