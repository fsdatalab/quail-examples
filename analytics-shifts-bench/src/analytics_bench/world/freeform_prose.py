"""Deterministic cached generator for 100%-freeform, non-templated domain prose.

Why this exists:
Any finite bank of 5-20 Python f-string templates can be reverse-engineered by a strong
agent running 20-35 SQL `ILIKE` / `~*` queries without ever invoking a semantic engine
(`subagent` or Quail AI-SQL). Mixing genuinely human-authored corpora (e.g. `Tobi-Bueck`,
`ESCIReranking`, `lmarena`) with individually authored freeform LLM documents cached
deterministically on disk eliminates template-enumeration shortcuts while keeping database
seeding instant (<10ms) and 100% reproducible.
"""

from __future__ import annotations

import json
import os
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

CACHE_DIR = Path("/var/tmp/asbench_public_cache")


def _call_llm_json_batch(
    *,
    system_prompt: str,
    user_prompt: str,
    model: str = "gemini-3.1-flash-lite",
) -> list[dict[str, Any]]:
    from google import genai
    from google.genai import types

    api_key = os.environ.get("GEMINI_API_KEY")
    if not api_key:
        raise RuntimeError("GEMINI_API_KEY is required to generate freeform corpora")
    client = genai.Client(api_key=api_key, http_options=types.HttpOptions(timeout=90_000))
    resp = client.models.generate_content(
        model=model,
        contents=user_prompt,
        config=types.GenerateContentConfig(
            system_instruction=system_prompt,
            temperature=0.95,
            response_mime_type="application/json",
        ),
    )
    txt = (resp.text or "").strip()
    m = re.search(r"\[[\s\S]*\]", txt)
    if not m:
        raise ValueError(f"LLM did not return a JSON array: {txt[:300]}")
    data = json.loads(m.group(0))
    if not isinstance(data, list):
        raise ValueError("Expected JSON list")
    return [x for x in data if isinstance(x, dict)]


def ensure_freeform_corpus(
    cache_name: str,
    *,
    target_count: int,
    batch_size: int,
    system_prompt: str,
    batch_prompt_fn: Any,
    required_keys: tuple[str, ...],
    model: str = "gemini-3.1-flash-lite",
    max_workers: int = 12,
) -> list[dict[str, Any]]:
    """Return `target_count` 100%-unique freeform items, generating & caching once if missing."""
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cache_path = CACHE_DIR / f"freeform_{cache_name}.json"
    if cache_path.exists():
        cached = json.loads(cache_path.read_text(encoding="utf-8"))
        if isinstance(cached, list) and len(cached) >= target_count:
            return cached[:target_count]

    existing: list[dict[str, Any]] = []
    if cache_path.exists():
        try:
            loaded = json.loads(cache_path.read_text(encoding="utf-8"))
            if isinstance(loaded, list):
                existing = loaded
        except Exception:
            existing = []

    seen_primary: set[str] = {str(x.get(required_keys[-1], "")).strip().lower() for x in existing}
    needed = target_count - len(existing)
    # Over-request slightly to cover dedup / parse retries
    n_batches = max(1, (needed + batch_size - 1) // batch_size + 2)

    def _run_batch(b_idx: int) -> list[dict[str, Any]]:
        prompt = batch_prompt_fn(b_idx, batch_size)
        for _ in range(3):
            try:
                rows = _call_llm_json_batch(system_prompt=system_prompt, user_prompt=prompt, model=model)
                good = [
                    r for r in rows
                    if all(k in r and str(r[k]).strip() for k in required_keys)
                ]
                if good:
                    return good
            except Exception:
                continue
        return []

    collected = list(existing)
    batch_cursor = 0
    while len(collected) < target_count and batch_cursor < n_batches * 3:
        rem = target_count - len(collected)
        wave = max(1, min(max_workers, (rem + batch_size - 1) // batch_size + 1))
        idxs = [batch_cursor + i for i in range(wave)]
        batch_cursor += wave
        with ThreadPoolExecutor(max_workers=min(max_workers, wave)) as ex:
            futs = [ex.submit(_run_batch, bi) for bi in idxs]
            for fut in as_completed(futs):
                for row in fut.result():
                    sig = str(row[required_keys[-1]]).strip().lower()
                    if sig not in seen_primary and len(sig) >= 25:
                        seen_primary.add(sig)
                        collected.append({k: str(row[k]).strip() for k in required_keys})

    if len(collected) < target_count:
        raise RuntimeError(
            f"Freeform corpus {cache_name}: only generated {len(collected)}/{target_count} unique rows"
        )
    out = collected[:target_count]
    tmp = cache_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(out, indent=1, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, cache_path)
    return out
