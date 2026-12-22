import json
from pathlib import PurePath


def encode_receipt(receipt: dict) -> bytes:
    return json.dumps(receipt, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _preview(value, width: int, count: int):
    if isinstance(value, str) and len(value) > width:
        return value[:width - 1] + "…"
    if isinstance(value, list):
        return [_preview(item, width, count) for item in value[:count]]
    if isinstance(value, dict):
        return {k: _preview(v, width, count) for k, v in value.items()}
    return value


def _structured_view(source: dict, width: int, count: int, *, shrink_blockers: bool) -> dict:
    result = {}
    omitted = {}
    for key, original in source.items():
        if key == "blockers" and not shrink_blockers:
            result[key] = original
            continue
        value = _preview(original, width, count)
        result[key] = value
        if value != original:
            dropped = len(original) - len(value) if isinstance(original, list) else 0
            omitted[key] = dropped or "truncated"
    if omitted:
        result["_omitted"] = {**omitted, "ref": "receipt.full.json"}
    return result


def compact_receipt(full: dict, *, max_excerpt_chars: int = 600, max_receipt_bytes: int = 2800) -> dict:
    view = dict(full)
    source = full.get("structured")
    excerpt = (full.get("last_message_excerpt") or "").strip()
    view["last_message_excerpt"] = "" if source else excerpt[:max_excerpt_chars]

    def fits() -> bool:
        return len(encode_receipt(view)) <= max_receipt_bytes

    if fits():
        return view
    view["diff_stat"] = ""
    if fits():
        return view
    changes = full.get("changed_files") or []
    if changes:
        # 二分寻找能放入剩余预算的最长前缀。
        lo, hi = 0, len(changes)
        while lo < hi:
            mid = (lo + hi + 1) // 2
            view["changed_files"] = changes[:mid]
            view["changed_files_omitted"] = len(changes) - mid
            if fits():
                lo = mid
            else:
                hi = mid - 1
        view["changed_files"] = changes[:lo]
        view["changed_files_omitted"] = len(changes) - lo
        if fits():
            return view
    view["verify_summary"] = ""
    if fits():
        return view
    while view["last_message_excerpt"]:
        size = len(view["last_message_excerpt"]) // 2
        view["last_message_excerpt"] = excerpt[:size - 1] + "…" if size else ""
        if fits():
            return view

    # 相对路径以运行目录为基准，只在同一任务目录下缩写。
    for key in ("full_receipt_path", "events_log_path", "last_message_path"):
        if view.get(key):
            path = PurePath(view[key])
            if path.parent.name == view.get("job_id"):
                view[key] = str(PurePath(path.parent.name, path.name))
                if fits():
                    return view
    if isinstance(source, dict):
        for shrink in (False, True):
            for width, count in ((180, 16), (120, 10), (80, 8), (48, 4), (24, 4), (12, 4), (12, 1)):
                view["structured"] = _structured_view(source, width, count, shrink_blockers=shrink)
                if fits():
                    return view

    # 超长路径、范围违规清单或自定义结构可能单独超过预算。
    keep = ("job_id", "status", "passed", "last_message_path", "events_log_path", "changed_files",
            "full_receipt_path", "audit_findings_path", "changed_files_omitted", "structured")
    view = {key: view[key] for key in keep if key in view}
    if fits():
        return view
    for key in ("last_message_path", "events_log_path", "full_receipt_path", "audit_findings_path"):
        if view.get(key):
            view[key] = str(PurePath(*PurePath(view[key]).parts[-2:]))
    if fits():
        return view
    if isinstance(source, dict):
        brief = {"_omitted": {"ref": "receipt.full.json", "fields": "truncated"}}
        for key in ("status", "verification_status", "blockers", "key_metrics", "artifacts"):
            if key in source:
                value = source[key]
                if isinstance(value, list) and value:
                    brief[key] = ["…"]
                    brief["_omitted"][key] = len(value)
                else:
                    brief[key] = _preview(value, 24, 1)
        view["structured"] = brief
    if not fits():
        raise ValueError("Receipt budget too small for required references")
    return view
