def structured_failure(mode: str, structured: object) -> str | None:
    if not isinstance(structured, dict):
        return None
    status = structured.get("status")
    verification = structured.get("verification_status")
    if status == "blocked" or verification in {"incomplete", "failed"}:
        return "worker_blocked"
    if status == "partial":
        return "worker_partial"
    blockers = structured.get("blockers")
    if mode == "execute" and isinstance(blockers, list):
        if any(not isinstance(item, str) or item.strip() for item in blockers):
            return "worker_blocked"
    if mode == "audit" and verification == "complete" and (blockers or structured.get("facts")):
        return "audit_blockers_found"
    return None
