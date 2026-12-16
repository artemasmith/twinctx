"""Resolve complete memory histories at one UTC instant, without sending document text."""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import shutil
import subprocess
from collections.abc import Iterable

from .contracts import Atom, Store

_TIME = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?:T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9]))?"
)


def instant(value: str) -> dt.datetime:
    if not isinstance(value, str) or not _TIME.fullmatch(value):
        raise ValueError("expected YYYY-MM-DD or RFC3339 with timezone")
    point = dt.datetime.fromisoformat(value)
    if point.tzinfo is None:
        return point.replace(tzinfo=dt.timezone.utc)
    try:
        return point.astimezone(dt.timezone.utc)
    except OverflowError as exc:
        raise ValueError("instant outside UTC date range") from exc


def _standalone(family: list[Atom], at: dt.datetime) -> tuple[set[str], str]:
    windows = {}
    # As in Go, malformed intervals outrank graph ambiguity.
    for node in family:
        try:
            start = instant(node.valid_from) if node.valid_from else None
            end = instant(node.valid_to) if node.valid_to else None
        except ValueError:
            return set(), "degraded"
        if not node.id or (start and end and start >= end):
            return set(), "degraded"
        windows[node.id] = start, end
    children = {a.supersedes or "": a for a in family}
    if len(children) != len(family) or len(windows) != len(family):
        return set(), "ambiguous"
    key = ""
    active = set()
    for _ in family:
        if key not in children:
            return set(), "ambiguous"
        node = children[key]
        key = node.id
        start, end = windows[key]
        if not start or start <= at:
            # Even an expired replacement closes every predecessor.
            active = {node.id} if not end or at < end else set()
    if key in children:
        return set(), "ambiguous"
    return active, "verified" if active else "not_found"


def _resolve(binary: str, atoms: Iterable[Atom], as_of: str) -> tuple[set[str], str]:
    # Atom IDs are unique primary keys in both adapters. Within this snapshot
    # they also identify the sole row for a given ID, without hashing text.
    rows = [
        dict(
            id=a.id,
            hash=a.id,
            valid_from=a.valid_from or "",
            valid_to=a.valid_to or "",
            supersedes=a.supersedes or "",
        )
        for a in atoms
    ]
    proc = subprocess.run(
        [binary],
        input=json.dumps({"records": rows, "as_of": as_of}),
        capture_output=True,
        text=True,
        check=True,
        timeout=2,
    )
    result = json.loads(proc.stdout)
    if (
        not isinstance(result, dict)
        or result.get("status")
        not in ("verified", "not_found", "ambiguous", "degraded")
        or not isinstance(result.get("active"), list)
        or not all(isinstance(key, str) for key in result["active"])
    ):
        raise ValueError("invalid memory policy response")
    return set(result["active"]), result["status"]


def versions(
    store: Store, seeds: Iterable[str], as_of: str, issues: list[str]
) -> dict[str, Atom]:
    """Map each candidate ID to the effective member of its own history."""
    at = instant(as_of)
    families = []
    atoms: dict[str, Atom] = {}
    for seed in dict.fromkeys(seeds):
        if seed in atoms:
            continue
        family = store.memory_family(seed)
        if len(family) > 256:
            issues.append("memory_policy_degraded")
            continue
        if family:
            families.append(family)
            atoms.update({a.id: a for a in family})
    if not atoms:
        return {}
    binary = os.environ.get("TWINCTX_POLICY_BIN")
    if binary is None:
        binary = shutil.which("twinctx-policy")
    active: set[str] = set()
    if binary:
        try:
            active, status = _resolve(binary, atoms.values(), as_of)
            if not active.issubset(atoms):
                raise ValueError("unexpected memory ID")
            if status in ("ambiguous", "degraded"):
                issues.append("memory_policy_" + status)
        except (ValueError, OSError, subprocess.SubprocessError):
            issues.append("memory_policy_degraded")
            return {}
    else:
        for family in families:
            ids, status = _standalone(family, at)
            active.update(ids)
            if status in ("ambiguous", "degraded"):
                issues.append("memory_policy_" + status)
    selected = {}
    for family in families:
        current = [a for a in family if a.id in active]
        if len(current) == 1:
            selected.update({a.id: current[0] for a in family})
    return selected


def active_ids(
    store: Store, atoms: Iterable[Atom], as_of: str, issues: list[str] | None = None
) -> set[str]:
    failures: list[str] = [] if issues is None else issues
    selected = versions(
        store, (a.id for a in atoms if a.kind == "memory"), as_of, failures
    )
    if issues is None and failures:
        raise ValueError(failures[0])
    return {atom.id for atom in selected.values()}
