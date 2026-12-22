import json
from dataclasses import asdict
from pathlib import Path
from typing import Protocol

from ..core.spec import TaskSpec
from ..core.gates import structured_failure


class Backend(Protocol):
    family: str
    def run(self, task: TaskSpec | dict) -> dict: ...


def spec(task):
    return asdict(task) if isinstance(task, TaskSpec) else dict(task)


def failure(status, **fields):
    return dict(status=status, passed=False, **fields)


def usage(raw):
    data = dict(raw) if isinstance(raw, dict) else {}
    net = max(0, int(data.get("input_tokens") or 0) - int(data.get("cached_input_tokens") or 0))
    data.setdefault("billable_tokens", net + int(data.get("output_tokens") or 0)
                    if "input_tokens" in data or "output_tokens" in data else int(data.get("total_tokens") or 0))
    return data


def _matches_output(value, schema):
    # 仅接受工人回执所用的约束，未知约束不能静默跳过。
    if isinstance(schema, bool):
        return schema
    if not isinstance(schema, dict) or schema.keys() - {
        "$schema", "title", "description", "type", "enum", "required", "properties",
        "additionalProperties", "items", "maxLength", "minimum",
    }:
        return False
    kinds = {str: "string", bool: "boolean", type(None): "null", list: "array",
             dict: "object", int: "integer", float: "number"}
    kind = kinds[type(value)]
    expected = schema.get("type", kind)
    allowed = expected if isinstance(expected, list) else [expected]
    numeric = kind in ("integer", "number")
    matches = kind in allowed or (numeric and "number" in allowed)
    if not matches and not (kind == "number" and value.is_integer() and "integer" in allowed):
        return False
    if "enum" in schema and not any(value == item and isinstance(value, bool) == isinstance(item, bool)
                                    for item in schema["enum"]):
        return False
    if kind == "object":
        properties = schema.get("properties", {})
        if not isinstance(properties, dict) or not set(schema.get("required", ())) <= value.keys():
            return False
        extra = schema.get("additionalProperties", True)
        return all(_matches_output(item, properties.get(key, extra)) for key, item in value.items())
    if kind == "array" and "items" in schema:
        return all(_matches_output(item, schema["items"]) for item in value)
    if kind == "string" and "maxLength" in schema:
        return len(value) <= schema["maxLength"]
    return not numeric or "minimum" not in schema or value >= schema["minimum"]


def response_receipt(task, response, **fields):
    if (response is None or isinstance(response, str) and not response.strip()
            or isinstance(response, (list, dict)) and not response):
        return failure("empty_response", **fields)
    schema = task.get("output_schema")
    value = response
    if isinstance(response, str):
        try:
            value = json.loads(response)
        except ValueError:
            if schema:
                return failure("error:response_format", **fields)
    if schema:
        path = Path(task.get("cwd") or ".") / schema
        try:
            if not _matches_output(value, json.loads(path.read_bytes())):
                return failure("error:response_format", **fields)
        except (ValueError, TypeError, KeyError):
            return failure("error:response_format", **fields)
    reason = structured_failure(task.get("mode", "execute"), value)
    return dict(status=reason or "passed", passed=not reason, response=response,
                structured=value if isinstance(value, dict) else None, **fields)
