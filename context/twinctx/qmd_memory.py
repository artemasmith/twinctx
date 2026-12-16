"""Semantic candidates come from QMD. Decision identity, text and validity come from the live store."""

import hashlib
import math
import os
from dataclasses import replace
from http.client import HTTPException

from .contracts import Atom
from .time_policy import instant, versions


def document(atom: Atom) -> bytes:
    return f"# {atom.title or 'Решение'}\n\n{atom.source}\n\n{atom.text}\n".encode()


def filename(atom_id: str) -> str:
    return hashlib.sha256(atom_id.encode()).hexdigest() + ".md"


def candidates(store, req, as_of, degraded):
    if (
        os.environ.get("TWINCTX_QMD_ENABLED") != "1"
        or not req.include_memory
        or req.corpora
        and not any("memory".startswith(c) for c in req.corpora)
        or req.allowed_sources is not None
        and not any(s.startswith("memory/") for s in req.allowed_sources)
        or not req.query.strip()
        or len(req.query) > 500
    ):
        return []
    from .qmd_client import hits

    at = instant(as_of)
    threshold = float(os.environ.get("TWINCTX_QMD_MEMORY_MIN_SCORE", "0.30"))
    if not 0 <= threshold <= 1:
        raise ValueError("TWINCTX_QMD_MEMORY_MIN_SCORE must be between 0 and 1")
    found = {}
    try:
        qualified = {}
        for hit in hits("/memory", {"q": req.query}, 3):
            score, atom_id = hit["score"], hit["id"]
            if (
                not isinstance(atom_id, str)
                or not isinstance(score, (int, float))
                or not math.isfinite(score)
            ):
                raise ValueError("invalid memory candidate")
            if not threshold <= score <= 1.000001:
                continue
            qualified.setdefault(atom_id, hit)
        seeds = store.get(list(qualified)) if qualified else {}
        current = versions(store, qualified, as_of, degraded)
        for atom_id, hit in qualified.items():
            score = hit["score"]
            seed = seeds.get(atom_id)
            if (
                seed is None
                or (seed.valid_from and instant(seed.valid_from) > at)
                or seed.trust < req.min_trust
                or req.allowed_sources is not None
                and seed.source not in req.allowed_sources
                or hashlib.sha256(document(seed)).hexdigest() != hit["sha256"]
            ):
                continue
            active = current.get(atom_id)
            if (
                active is None
                or active.trust < req.min_trust
                or req.allowed_sources is not None
                and active.source not in req.allowed_sources
            ):
                continue
            found.setdefault(
                active.id,
                replace(
                    active,
                    via="qmd_memory",
                    extra={
                        "qmd_similarity": round(score, 4),
                        "matched_memory_id": seed.id,
                    },
                ),
            )
    except (OSError, HTTPException, TypeError, KeyError, ValueError):
        degraded.append("qmd_memory_unavailable")
    return list(found.values())
