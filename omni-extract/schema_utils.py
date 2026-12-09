"""JSON Schema decomposition, SQL prompt generation, and typed JSON assembly.

Decomposes any JSON Schema (resolving `$defs`, `$ref`, and nullable unions) into:
1. Scalar leaf fields (top-level and inside nested objects) for `AI.EXTRACT` +
   `AI.EXTRACT_SPAN` (verbatim string/number/integer values + exact character
   spans) and `AI.CLASSIFY` (enum and boolean fields).
2. Array fields (repeating tables and lists) for routed, batched `AI.MAP` over
   page chunks.

Assembles extracted values back into the exact nested JSON structure expected by
the OmniExtractBench scorer, alongside per-field citations (page number, character
span, and quoted source text).
"""

from __future__ import annotations

import copy
import dataclasses
import json
import re
from typing import Any

from omni_extract_bench.scorers.field_matching.documents import is_open_map, resolve_refs


@dataclasses.dataclass(frozen=True)
class ScalarFieldSpec:
    """One flattened non-array leaf field in a JSON Schema."""

    sql_key: str
    path: tuple[str, ...]
    json_type: str  # "string", "number", "integer", "boolean", "enum"
    nullable: bool
    description: str
    enum_values: tuple[str, ...] = ()
    positive_magnitude: bool = False

    @property
    def dotted_path(self) -> str:
        return ".".join(self.path)


@dataclasses.dataclass(frozen=True)
class ArrayColumnSpec:
    """One leaf column inside a flat array-of-objects item schema."""

    path: tuple[str, ...]
    json_type: str
    nullable: bool
    description: str
    positive_magnitude: bool = False

    @property
    def label(self) -> str:
        return ".".join(self.path)


@dataclasses.dataclass(frozen=True)
class ArrayFieldSpec:
    """One array field (table or list) in a JSON Schema."""

    key: str
    path: tuple[str, ...]
    description: str
    item_schema: dict[str, Any]
    is_scalar_array: bool
    scalar_item_type: str | None
    flat_columns: tuple[ArrayColumnSpec, ...] | None

    @property
    def dotted_path(self) -> str:
        return ".".join(self.path)


@dataclasses.dataclass(frozen=True)
class DecomposedSchema:
    """All scalar and array fields of one JSON Schema."""

    title: str
    description: str
    scalar_fields: tuple[ScalarFieldSpec, ...]
    array_fields: tuple[ArrayFieldSpec, ...]


def _unwrap_nullable(node: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    """Unwrap nullable type lists or anyOf/oneOf unions, preserving outer description."""
    if not isinstance(node, dict):
        return {}, True
    nullable = False
    merged = dict(node)

    for branch_key in ("anyOf", "oneOf"):
        branches = merged.get(branch_key)
        if isinstance(branches, list) and branches:
            non_null = [b for b in branches if isinstance(b, dict) and b.get("type") != "null"]
            if len(non_null) < len(branches):
                nullable = True
            if non_null:
                chosen = copy.deepcopy(non_null[0])
                for k, v in merged.items():
                    if k not in (branch_key,) and k not in chosen:
                        chosen[k] = v
                if merged.get("description") and not chosen.get("description"):
                    chosen["description"] = merged["description"]
                merged = chosen

    t = merged.get("type")
    if isinstance(t, list):
        non_null_types = [x for x in t if x != "null"]
        if len(non_null_types) < len(t):
            nullable = True
        merged["type"] = non_null_types[0] if non_null_types else "string"

    return merged, nullable


def _infer_type(node: dict[str, Any]) -> str:
    t = node.get("type")
    if isinstance(t, str):
        return t
    if "properties" in node:
        return "object"
    if "items" in node:
        return "array"
    if "enum" in node:
        return "string"
    return "string"


def _flatten_item_columns(
    node: dict[str, Any],
    prefix: tuple[str, ...] = (),
) -> list[ArrayColumnSpec] | None:
    """Flatten an array item object into scalar columns when it contains no nested arrays."""
    node, _ = _unwrap_nullable(node)
    if is_open_map(node):
        return None
    t = _infer_type(node)
    if t == "array" or "items" in node:
        return None
    if t == "object" or "properties" in node:
        props = node.get("properties") or {}
        if not props:
            return None
        cols: list[ArrayColumnSpec] = []
        for prop_name, prop_schema in props.items():
            sub = _flatten_item_columns(prop_schema, prefix + (prop_name,))
            if sub is None:
                return None
            cols.extend(sub)
        return cols
    desc = str(node.get("description") or "").strip()
    pos_mag = "Report the magnitude as a positive number" in desc
    return [
        ArrayColumnSpec(
            path=prefix,
            json_type=t,
            nullable=True,
            description=desc,
            positive_magnitude=pos_mag,
        )
    ]


def decompose_schema(schema: dict[str, Any]) -> DecomposedSchema:
    """Decompose a JSON Schema into scalar fields and array fields."""
    resolved = resolve_refs(schema)
    title = str(resolved.get("title") or "").strip()
    root_desc = str(resolved.get("description") or "").strip()

    scalar_fields: list[ScalarFieldSpec] = []
    array_fields: list[ArrayFieldSpec] = []
    used_sql_keys: set[str] = set()

    def _make_sql_key(path: tuple[str, ...]) -> str:
        raw = "__".join(path)
        cleaned = re.sub(r"[^A-Za-z0-9_]", "_", raw)
        if not cleaned or cleaned[0].isdigit():
            cleaned = f"f_{cleaned}"
        candidate = cleaned
        suffix = 1
        while candidate in used_sql_keys:
            candidate = f"{cleaned}_{suffix}"
            suffix += 1
        used_sql_keys.add(candidate)
        return candidate

    def _walk(node: dict[str, Any], path: tuple[str, ...], parent_desc: str = "") -> None:
        node, nullable = _unwrap_nullable(node)
        if is_open_map(node):
            return
        t = _infer_type(node)
        desc = str(node.get("description") or "").strip()

        if t == "array" or "items" in node:
            item_schema = node.get("items") or {}
            item_unwrapped, _ = _unwrap_nullable(item_schema)
            item_type = _infer_type(item_unwrapped)
            if item_type != "object" and "properties" not in item_unwrapped:
                array_fields.append(
                    ArrayFieldSpec(
                        key=".".join(path),
                        path=path,
                        description=desc,
                        item_schema=item_unwrapped,
                        is_scalar_array=True,
                        scalar_item_type=item_type,
                        flat_columns=None,
                    )
                )
            else:
                flat_cols = _flatten_item_columns(item_unwrapped)
                array_fields.append(
                    ArrayFieldSpec(
                        key=".".join(path),
                        path=path,
                        description=desc,
                        item_schema=item_unwrapped,
                        is_scalar_array=False,
                        scalar_item_type=None,
                        flat_columns=tuple(flat_cols) if flat_cols else None,
                    )
                )
            return

        if t == "object" or "properties" in node:
            props = node.get("properties") or {}
            for prop_name, prop_schema in props.items():
                if isinstance(prop_schema, dict):
                    _walk(prop_schema, path + (prop_name,), parent_desc=desc or parent_desc)
            return

        if not path:
            return

        full_desc = desc
        if parent_desc and len(path) > 1 and parent_desc not in full_desc:
            full_desc = f"{parent_desc} — {full_desc}" if full_desc else parent_desc

        enum_vals = node.get("enum")
        if isinstance(enum_vals, list) and len(enum_vals) >= 2 and all(
            isinstance(v, str) for v in enum_vals
        ):
            field_type = "enum"
            enum_tuple = tuple(enum_vals)
        else:
            field_type = t if t in ("string", "number", "integer", "boolean") else "string"
            enum_tuple = ()

        pos_mag = "Report the magnitude as a positive number" in full_desc
        scalar_fields.append(
            ScalarFieldSpec(
                sql_key=_make_sql_key(path),
                path=path,
                json_type=field_type,
                nullable=nullable,
                description=full_desc,
                enum_values=enum_tuple,
                positive_magnitude=pos_mag,
            )
        )

    _walk(resolved, ())
    return DecomposedSchema(
        title=title,
        description=root_desc,
        scalar_fields=tuple(scalar_fields),
        array_fields=tuple(array_fields),
    )


def format_extract_question(field: ScalarFieldSpec) -> str:
    """Build a direct natural question for Quail `AI.EXTRACT`."""
    label = " > ".join(p.replace("_", " ") for p in field.path)
    desc = " ".join(field.description.split())
    if len(desc) > 260:
        desc = desc[:257].rstrip() + "..."
    if desc:
        return f"What is {label}? {desc}"
    return f"What is {label}?"


def sql_escape(text: str) -> str:
    """Escape a string literal for Snowflake/DataFusion SQL."""
    return text.replace("'", "''").replace("\r", " ").replace("\n", " ")


def build_extract_only_sql(
    table_name: str,
    fields: list[ScalarFieldSpec],
    *,
    doc_col: str = "doc_text",
    id_col: str = "row_id",
    include_spans: bool = True,
) -> str:
    """Generate one Quail SQL query using `AI.EXTRACT` + `AI.EXTRACT_SPAN` only.

    Keeping `AI.EXTRACT` separate from `AI.CLASSIFY` prevents mixed-operator
    pipeline interactions and lets consecutive schemas reuse warm CUDA graphs.
    """
    entries = ",\n        ".join(
        f"'{sql_escape(f.sql_key)}': '{sql_escape(format_extract_question(f))}'"
        for f in fields
    )
    struct_sql = "{\n        " + entries + "\n    }"
    select_parts = [
        f"d.{id_col} AS {id_col}",
        f"AI.EXTRACT(d.{doc_col}, {struct_sql}) AS extracted",
    ]
    if include_spans:
        select_parts.append(f"AI.EXTRACT_SPAN(d.{doc_col}, {struct_sql}) AS spans")
    return "SELECT\n    " + ",\n    ".join(select_parts) + f"\nFROM {table_name} d"


def build_classify_only_sql(
    table_name: str,
    fields: list[ScalarFieldSpec],
    *,
    doc_col: str = "doc_text",
    id_col: str = "row_id",
) -> str:
    """Generate one Quail SQL query using `AI.CLASSIFY` for boolean and enum fields."""
    select_parts = [f"d.{id_col} AS {id_col}"]
    for f in fields:
        q = sql_escape(format_extract_question(f))
        if f.json_type == "boolean":
            select_parts.append(
                f"AI.CLASSIFY(d.{doc_col}, ['true', 'false', 'null'], "
                f"{{'task_description': '{q} Answer true if checked or affirmed, "
                f"false if unchecked or negated, or null if not present.'}}) AS {f.sql_key}"
            )
        elif f.json_type == "enum":
            seen_lower: set[str] = set()
            labels: list[str] = []
            for val in f.enum_values:
                if val.lower() not in seen_lower:
                    seen_lower.add(val.lower())
                    labels.append(val)
            if "__null__" not in seen_lower:
                labels.append("__NULL__")
            if len(labels) >= 2:
                labels_sql = ", ".join(f"'{sql_escape(lbl)}'" for lbl in labels)
                select_parts.append(
                    f"AI.CLASSIFY(d.{doc_col}, [{labels_sql}], "
                    f"{{'task_description': '{q} Choose __NULL__ if not stated.'}}) AS {f.sql_key}"
                )
    return "SELECT\n    " + ",\n    ".join(select_parts) + f"\nFROM {table_name} d"


def _strip_code_fences(text: str) -> str:
    s = text.strip()
    if s.startswith("```"):
        s = re.sub(r"^```[A-Za-z0-9_-]*\s*", "", s)
        s = re.sub(r"\s*```$", "", s)
    return s.strip()


def parse_json_lenient(text: str) -> Any:
    """Parse JSON from an LLM `AI.MAP` reply, tolerating fences or minor truncation."""
    if not text:
        return None
    cleaned = _strip_code_fences(text)
    if not cleaned:
        return None
    try:
        return json.loads(cleaned)
    except json.JSONDecodeError:
        pass

    for open_ch, close_ch in (("[", "]"), ("{", "}")):
        start = cleaned.find(open_ch)
        if start == -1:
            continue
        end = cleaned.rfind(close_ch)
        if end > start:
            try:
                return json.loads(cleaned[start : end + 1])
            except json.JSONDecodeError:
                pass
        if open_ch == "[":
            fragment = cleaned[start:]
            for sep in ("},", "],"):
                cut = fragment.rfind(sep)
                if cut > 0:
                    try:
                        return json.loads(fragment[: cut + 1] + "]")
                    except json.JSONDecodeError:
                        pass
        elif open_ch == "{" and '"rows"' in cleaned[start:]:
            fragment = cleaned[start:]
            for sep in ("],", "},"):
                cut = fragment.rfind(sep)
                if cut > 0:
                    try:
                        return json.loads(fragment[: cut + 1] + "]}")
                    except json.JSONDecodeError:
                        pass
    return None


def _normalize_numeric_string(token: str) -> str:
    """Normalize US (`1,234.56`) and European (`4.127,58` or `42,50`) numeric formats."""
    s = re.sub(r"[^0-9.,\-+]", "", token)
    if not s:
        return s
    has_dot = "." in s
    has_comma = "," in s
    if has_dot and has_comma:
        if s.rfind(",") > s.rfind("."):
            # European format: 4.127,58 -> 4127.58
            s = s.replace(".", "").replace(",", ".")
        else:
            # US format: 1,234.56 -> 1234.56
            s = s.replace(",", "")
    elif has_comma:
        parts = s.split(",")
        # Single comma followed by 1 or 2 digits (e.g. 42,50) is a European decimal;
        # comma followed by 3 digits (e.g. 1,234) is a thousands separator.
        if len(parts) == 2 and 1 <= len(parts[1]) <= 2:
            s = f"{parts[0]}.{parts[1]}"
        else:
            s = s.replace(",", "")
    elif has_dot:
        parts = s.split(".")
        # Multiple dots (e.g. 1.234.567) are European thousands separators.
        if len(parts) > 2 and all(len(p) == 3 for p in parts[1:]):
            s = s.replace(".", "")
    return s


def coerce_scalar(raw: Any, json_type: str, *, positive_magnitude: bool = False) -> Any:
    """Coerce an extracted scalar value to the target JSON Schema type."""
    if raw is None:
        return None
    if isinstance(raw, str):
        s = raw.strip()
        if not s or s.lower() in ("null", "none", "n/a", "__null__"):
            return None
    else:
        s = str(raw).strip()

    if json_type == "boolean":
        if isinstance(raw, bool):
            return raw
        low = s.lower()
        if low in ("true", "yes", "1", "checked", "x", "[x]"):
            return True
        if low in ("false", "no", "0", "unchecked", "[ ]"):
            return False
        return None

    if json_type in ("number", "integer"):
        if isinstance(raw, bool):
            return None
        if isinstance(raw, (int, float)):
            val = abs(raw) if positive_magnitude else raw
            return int(round(val)) if json_type == "integer" else float(val)
        m = re.search(r"(\(?[-+]?\d[\d.,]*\)?)", s)
        if not m:
            return raw
        token = m.group(1)
        is_paren_neg = token.startswith("(") and token.endswith(")")
        num_str = _normalize_numeric_string(token)
        try:
            num = float(num_str)
        except ValueError:
            return raw
        if is_paren_neg and not positive_magnitude and num > 0:
            num = -num
        if positive_magnitude:
            num = abs(num)
        if json_type == "integer":
            return int(round(num))
        return int(num) if num.is_integer() and "." not in num_str else num

    return s


def _set_nested(root: dict[str, Any], path: tuple[str, ...], value: Any) -> None:
    cur = root
    for part in path[:-1]:
        nxt = cur.get(part)
        if not isinstance(nxt, dict):
            nxt = {}
            cur[part] = nxt
        cur = nxt
    cur[path[-1]] = value


def build_route_arrays_prompt(
    array_fields: tuple[ArrayFieldSpec, ...],
    doc_header: str,
    prev_heading: str,
    excerpt: str,
) -> str:
    """Build a compact routing prompt listing all candidate array fields for a document."""
    lines = [f"DOCUMENT EXCERPT:\n{excerpt[:6500]}"]
    if prev_heading:
        lines.append(f"\nPREVIOUS PAGE HEADING:\n{prev_heading[:140]}")
    if doc_header:
        lines.append(f"\nDOCUMENT HEADER (Page 1):\n{doc_header[:450]}")
    lines.append("\nTARGET ARRAYS:")
    for idx, arr in enumerate(array_fields):
        desc = " ".join(arr.description.split())
        if len(desc) > 90:
            desc = desc[:87].rstrip() + "..."
        col_hint = ""
        if arr.flat_columns:
            col_hint = " | cols: " + ", ".join(c.label for c in arr.flat_columns[:5])
        lines.append(f"  [{idx}] {arr.dotted_path}: {desc}{col_hint}")
    return "\n".join(lines)


def decode_routed_indices(raw_text: str, num_arrays: int) -> list[int]:
    """Parse integer target-array indices returned by `route_arrays.sql`."""
    parsed = parse_json_lenient(raw_text)
    if isinstance(parsed, list):
        out = []
        for x in parsed:
            if isinstance(x, int) and 0 <= x < num_arrays and x not in out:
                out.append(x)
            elif isinstance(x, str) and x.isdigit():
                iv = int(x)
                if 0 <= iv < num_arrays and iv not in out:
                    out.append(iv)
        return out
    return []


def build_array_prompt_spec(array_field: ArrayFieldSpec) -> str:
    """Build a compact schema specification string for `AI.MAP` array extraction.

    For flat-object tables, uses self-describing columnar JSON
    `{"columns": [...], "rows": [[...], ...]}` so the model declares columns once
    (preventing positional column swaps) while cutting output tokens ~2.5x vs
    repeating every key name on every row.
    """
    lines = [f"TARGET ARRAY: {array_field.dotted_path}"]
    if array_field.description:
        lines.append(f"DESCRIPTION: {' '.join(array_field.description.split())[:450]}")

    if array_field.is_scalar_array:
        lines.append(
            f"OUTPUT FORMAT: Compact JSON array of {array_field.scalar_item_type or 'string'} values, "
            f'e.g. ["val1","val2"]. Return [] if none appear.'
        )
        return "\n".join(lines)

    if array_field.flat_columns:
        col_names = [c.label for c in array_field.flat_columns]
        lines.append(
            'OUTPUT FORMAT: Compact JSON object {"columns":[...],"rows":[[...],[...]]} '
            "listing the column names once in the table's natural order (using ONLY keys from "
            f"{json.dumps(col_names)}), followed by one list of cell values per row."
        )
        lines.append("ALLOWED KEYS:")
        for col in array_field.flat_columns:
            desc = " ".join(col.description.split())
            if len(desc) > 180:
                desc = desc[:177].rstrip() + "..."
            lines.append(f"  - {col.label} ({col.json_type}): {desc}")
        lines.append(
            "RULES: Output compact JSON with no extra whitespace. Use JSON null for blank cells, "
            "JSON numbers for number/integer keys, JSON true/false for boolean keys, and YYYY-MM-DD "
            "for dates when the year appears in the Document Header. Extract every matching row "
            'in this excerpt without skipping. Return {"columns":[],"rows":[]} if none appear.'
        )
        return "\n".join(lines)

    compact = _compact_schema(array_field.item_schema)
    lines.append("OUTPUT FORMAT: Compact JSON array of objects matching this item schema:")
    lines.append(json.dumps(compact, separators=(",", ":")))
    lines.append(
        "RULES: Output compact JSON with no extra whitespace. Omit null optional fields. "
        "Extract every matching item in this excerpt without skipping. Return [] if none appear."
    )
    return "\n".join(lines)


def _compact_schema(node: Any, depth: int = 0) -> Any:
    if depth > 6 or not isinstance(node, dict):
        return node
    out: dict[str, Any] = {}
    for k in ("type", "description", "enum"):
        if k in node:
            v = node[k]
            if k == "description" and isinstance(v, str):
                v = " ".join(v.split())
                if len(v) > 180:
                    v = v[:177].rstrip() + "..."
            out[k] = v
    if "properties" in node and isinstance(node["properties"], dict):
        out["properties"] = {
            pk: _compact_schema(pv, depth + 1)
            for pk, pv in node["properties"].items()
            if isinstance(pv, dict) and not is_open_map(pv)
        }
    if "items" in node and isinstance(node["items"], dict):
        out["items"] = _compact_schema(node["items"], depth + 1)
    return out


def build_scalar_gapfill_prompt(
    fields: list[ScalarFieldSpec],
    doc_text: str,
    *,
    max_doc_chars: int = 24_000,
) -> str:
    """Build a compact prompt for `gapfill_scalars.sql` over fields missed by `AI.EXTRACT`."""
    lines = ["MISSING FIELDS TO EXTRACT:"]
    for f in fields:
        desc = " ".join(f.description.split())
        if len(desc) > 220:
            desc = desc[:217].rstrip() + "..."
        lines.append(f"  - {f.sql_key} ({f.json_type}): {desc}")
    excerpt = doc_text[:max_doc_chars]
    if len(doc_text) > max_doc_chars:
        # Keep the start and end of long documents (where summary/closing balances appear).
        head_n = int(max_doc_chars * 0.7)
        tail_n = max_doc_chars - head_n
        excerpt = doc_text[:head_n] + "\n...[middle omitted]...\n" + doc_text[-tail_n:]
    lines.append(f"\nDOCUMENT TEXT:\n{excerpt}")
    return "\n".join(lines)


def decode_array_chunk(raw_text: str, array_field: ArrayFieldSpec) -> list[Any]:
    """Decode one `AI.MAP` JSON reply into typed Python items matching `array_field`.

    Supports self-describing columnar JSON `{"columns": [...], "rows": [[...]]}`,
    lists of JSON objects `[{...}]`, and positional lists-of-lists `[[...]]`.
    """
    parsed = parse_json_lenient(raw_text)
    if parsed is None:
        return []

    declared_cols: list[str] | None = None
    if isinstance(parsed, dict):
        if isinstance(parsed.get("columns"), list) and isinstance(parsed.get("rows"), list):
            declared_cols = [str(c).strip() for c in parsed["columns"]]
            parsed = parsed["rows"]
        else:
            for candidate_key in (array_field.path[-1], array_field.key, "rows", "items", "data"):
                if isinstance(parsed.get(candidate_key), list):
                    parsed = parsed[candidate_key]
                    break
            else:
                list_vals = [v for v in parsed.values() if isinstance(v, list)]
                parsed = list_vals[0] if len(list_vals) == 1 else []
    if not isinstance(parsed, list):
        return []

    if array_field.is_scalar_array:
        item_type = array_field.scalar_item_type or "string"
        out = []
        for elem in parsed:
            val = coerce_scalar(elem, item_type)
            if val is not None:
                out.append(val)
        return out

    if array_field.flat_columns:
        cols = array_field.flat_columns
        col_by_label = {c.label: c for c in cols}
        col_by_leaf: dict[str, ArrayColumnSpec] = {}
        for c in cols:
            leaf = c.path[-1]
            if leaf not in col_by_leaf:
                col_by_leaf[leaf] = c

        mapped_cols: list[ArrayColumnSpec | None] | None = None
        if declared_cols is not None:
            mapped_cols = [
                col_by_label.get(name) or col_by_leaf.get(name) for name in declared_cols
            ]

        items: list[dict[str, Any]] = []
        for elem in parsed:
            obj: dict[str, Any] = {}
            if isinstance(elem, dict):
                for col in cols:
                    raw_val = elem.get(col.label)
                    if raw_val is None:
                        raw_val = _get_nested(elem, col.path)
                    if raw_val is None and len(col.path) > 1:
                        raw_val = elem.get(col.path[-1])
                    val = coerce_scalar(
                        raw_val, col.json_type, positive_magnitude=col.positive_magnitude
                    )
                    if val is not None:
                        _set_nested(obj, col.path, val)
            elif isinstance(elem, list):
                active_cols = mapped_cols if mapped_cols is not None else list(cols)
                for idx, col in enumerate(active_cols):
                    if col is None:
                        continue
                    raw_val = elem[idx] if idx < len(elem) else None
                    val = coerce_scalar(
                        raw_val, col.json_type, positive_magnitude=col.positive_magnitude
                    )
                    if val is not None:
                        _set_nested(obj, col.path, val)
            if obj:
                items.append(obj)
        return items

    return [elem for elem in parsed if isinstance(elem, dict) and elem]


def _get_nested(obj: dict[str, Any], path: tuple[str, ...]) -> Any:
    cur: Any = obj
    for part in path:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(part)
    return cur


def assemble_document_json(
    decomposed: DecomposedSchema,
    scalar_values: dict[str, Any],
    array_values: dict[str, list[Any]],
) -> dict[str, Any]:
    """Assemble extracted scalar values and array items into the final JSON object."""
    result: dict[str, Any] = {}
    for field in decomposed.scalar_fields:
        raw = scalar_values.get(field.sql_key)
        val = coerce_scalar(
            raw, field.json_type, positive_magnitude=field.positive_magnitude
        )
        if val is not None:
            _set_nested(result, field.path, val)

    for arr in decomposed.array_fields:
        items = array_values.get(arr.key)
        if items:
            _set_nested(result, arr.path, items)

    return result
