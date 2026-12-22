import ctypes
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol


@dataclass(frozen=True)
class Resources:
    pressure: str = "normal"
    swap_used: int = 0
    memory: int = 0
    disk_free: int | None = None


class ResourceProbe(Protocol):
    def sample(self) -> Resources: ...


class _Swap(ctypes.Structure):
    _fields_ = [("total", ctypes.c_uint64), ("available", ctypes.c_uint64),
                ("used", ctypes.c_uint64), ("page_size", ctypes.c_uint32),
                ("encrypted", ctypes.c_int)]


def _sysctl(name, kind):
    value = kind()
    size = ctypes.c_size_t(ctypes.sizeof(value))
    call = ctypes.CDLL(None).sysctlbyname
    if call(name.encode(), ctypes.byref(value), ctypes.byref(size), None, 0):
        return kind()
    return value


class PosixResourceProbe:
    def __init__(self, disk_path=".", meminfo="/proc/meminfo"):
        self.disk_path = disk_path
        self.meminfo = Path(meminfo)

    def sample(self):
        try:
            disk = shutil.disk_usage(self.disk_path).free
        except OSError:
            disk = None
        try:
            if sys.platform == "darwin":
                level = _sysctl("kern.memorystatus_vm_pressure_level", ctypes.c_int).value
                swap = _sysctl("vm.swapusage", _Swap).used
                memory = _sysctl("hw.memsize", ctypes.c_uint64).value
                pressure = {1: "normal", 2: "warning", 4: "critical"}.get(level, "unknown")
                return Resources(pressure, swap, memory, disk)
            fields = {}
            for line in self.meminfo.read_text().splitlines():
                key, _, value = line.partition(":")
                if key in {"MemTotal", "MemAvailable", "MemFree", "SwapTotal", "SwapFree"}:
                    fields[key] = int(value.split()[0]) * 1024
            total = fields["MemTotal"]
            available = fields.get("MemAvailable", fields.get("MemFree"))
            ratio = available / total
            pressure = "critical" if ratio < .05 else "warning" if ratio < .15 else "normal"
            swap = max(0, fields.get("SwapTotal", 0) - fields.get("SwapFree", 0))
            return Resources(pressure, swap, total, disk)
        except (OSError, AttributeError, IndexError, KeyError, ValueError, TypeError, ZeroDivisionError):
            return Resources("unknown", disk_free=disk)
