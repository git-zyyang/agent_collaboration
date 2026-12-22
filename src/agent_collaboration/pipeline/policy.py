from enum import Enum


class Decision(str, Enum):
    AUTO_FIX = "AUTO_FIX"
    PAUSE_HUMAN = "PAUSE_HUMAN"


AUTO_FIX = frozenset({"unit_test_failure", "build_error", "script_crash", "format_violation",
                      "citation_format", "numeric_mismatch", "layout_overflow"})
PAUSE_HUMAN = frozenset({"substantive_argument", "author_edit_conflict",
                         "heterogeneous_disagreement", "external_write"})


def classify(category):
    return Decision.AUTO_FIX if category in AUTO_FIX else Decision.PAUSE_HUMAN


def redline(findings):
    for finding in findings:
        action = str(finding.get("action", "")).lower().split()
        if (action[:2] == ["git", "push"] or
                action[:1] in (["publish"], ["deploy"], ["delete"], ["payment"])):
            return "external_write"
        category = finding.get("category", "unknown")
        if classify(category) == Decision.PAUSE_HUMAN:
            return category or "unknown"
    return None
