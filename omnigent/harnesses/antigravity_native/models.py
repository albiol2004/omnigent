"""Discover and resolve Antigravity's model and effort catalog."""

from __future__ import annotations

import logging
import re
import subprocess
import threading
import time
from typing import Any

_logger = logging.getLogger(__name__)

_CACHE: tuple[float, list[dict[str, Any]]] | None = None
_LOCK = threading.Lock()
_SUFFIX = re.compile(r"-(low|medium|high|xhigh)$")
_EFFORT_LABEL = re.compile(r"^(.*?)\s*\((low|medium|high|xhigh)\)$", re.IGNORECASE)


def parse_agy_models(output: str) -> list[dict[str, Any]]:
    rows: dict[str, dict[str, Any]] = {}
    for line in output.splitlines():
        parts = line.strip().split("\t", 1)
        if len(parts) != 2:
            continue
        model, label = (part.strip() for part in parts)
        if not model or model.lower().startswith("claude-"):
            continue
        match = _SUFFIX.search(model)
        family = model[: match.start()] if match else model
        if family not in rows:
            rows[family] = {
                "id": family,
                "displayName": re.sub(r"\s*\([^()]*\)$", "", label) if match else label,
                "isDefault": False,
                "supportedReasoningEfforts": [],
            }
        if match:
            effort = match.group(1)
            efforts = rows[family]["supportedReasoningEfforts"]
            if not any(item["reasoningEffort"] == effort for item in efforts):
                efforts.append({"reasoningEffort": effort})
    if not rows:
        raise ValueError("agy models returned no available models; check that agy is signed in")
    next(iter(rows.values()))["isDefault"] = True
    for row in rows.values():
        efforts = [item["reasoningEffort"] for item in row["supportedReasoningEfforts"]]
        if efforts:
            row["defaultReasoningEffort"] = "medium" if "medium" in efforts else efforts[0]
    return list(rows.values())


def list_agy_cli_model_options() -> list[dict[str, Any]]:
    global _CACHE
    with _LOCK:
        if _CACHE is not None and time.monotonic() - _CACHE[0] < 60:
            return _CACHE[1]
        from omnigent.harnesses.antigravity_native.launch import agy_binary_path

        result = subprocess.run(
            [agy_binary_path(), "models"], capture_output=True, text=True, timeout=30, check=False
        )
        if result.returncode:
            raise RuntimeError(
                result.stderr.strip() or "agy models failed; check that agy is signed in"
            )
        rows = parse_agy_models(result.stdout)
        _CACHE = (time.monotonic(), rows)
        return rows


def _match_agy_model(
    model: str, rows: list[dict[str, Any]]
) -> tuple[dict[str, Any], str | None] | None:
    """Match a CLI family id, displayName, or ``'Family (Effort)'`` label."""
    row = next((item for item in rows if item["id"] == model), None)
    if row is not None:
        return row, None
    key = model.strip().lower()
    row = next((item for item in rows if item["displayName"].strip().lower() == key), None)
    if row is not None:
        return row, None
    label_match = _EFFORT_LABEL.match(model.strip())
    if label_match:
        label_family = label_match.group(1).strip().lower()
        label_effort = label_match.group(2).lower()
        row = next(
            (item for item in rows if item["displayName"].strip().lower() == label_family),
            None,
        )
        if row is not None:
            return row, label_effort
    return None


def resolve_agy_launch_model(
    model: str | None, effort: str | None
) -> tuple[str | None, str | None]:
    """Resolve a picker family, display label, and effort for agy's launch flags."""
    if not model and not effort:
        return None, None
    suffix = _SUFFIX.search(model) if model else None
    if suffix and not effort:
        return model, None
    family = model[: suffix.start()] if model and suffix else model
    try:
        rows = list_agy_cli_model_options()
    except Exception as exc:
        _logger.warning("agy model discovery unavailable; using requested model: %s", exc)
        return family, effort
    if family:
        matched = _match_agy_model(family, rows)
        row, label_effort = matched if matched is not None else (None, None)
    else:
        row = next((item for item in rows if item["isDefault"]), None)
        label_effort = None
    if row is None:
        raise ValueError(f"Unknown agy model: {model}")
    resolved_effort = effort or label_effort
    efforts = [item["reasoningEffort"] for item in row["supportedReasoningEfforts"]]
    if resolved_effort and resolved_effort not in efforts:
        raise ValueError(f"Unsupported agy effort {resolved_effort!r} for model {row['id']!r}")
    return row["id"], resolved_effort
