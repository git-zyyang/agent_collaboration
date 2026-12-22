from copy import deepcopy


class PluginRegistry:
    api_version = 1

    def __init__(self) -> None:
        self._entries: dict[str, dict] = {}

    def register(self, name: str, metadata: dict, *, api_version: int = 1) -> None:
        if api_version != self.api_version:
            raise ValueError(f"Unsupported plugin API version {api_version}")
        if name in self._entries:
            raise ValueError(f"Duplicate plugin {name}")
        self._entries[name] = deepcopy(metadata)

    def get(self, name: str) -> dict:
        return deepcopy(self._entries[name])
