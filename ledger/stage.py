"""Read one landing file into a staging table where every field is TEXT.

Both formats end in the same table, ``stg_fields``, so one set of rules decides what is
valid (``stg`` in pipeline.py). Nothing here puts a file name or a column name into SQL:
NDJSON is read by Python, Parquet by pyarrow, and the result is handed to DuckDB as data.

Why everything becomes text first: the money rules are about the exact digits that were
sent. A Parquet DOUBLE 1000.0, a BOOLEAN true, or a JSON 1E3 must be refused the same way
as the text "12.5", not quietly turned into a whole number.
"""
from __future__ import annotations

import gzip
import zlib
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

MAX_LINE_CHARS = 1 << 20  # a longer line is quarantined, not allowed to stop the file
FIELDS = ["event_id", "txn_id", "kind", "merchant_id", "amt", "amount_paise", "ts", "event_time"]
SUFFIXES = {".ndjson": "ndjson", ".ndjson.gz": "ndjson", ".jsonl": "ndjson", ".jsonl.gz": "ndjson",
            ".parquet": "parquet"}

JSON_SHAPE = "{" + ",".join(f'"{f}":"VARCHAR"' for f in FIELDS) + "}"


class Unreadable(Exception):
    """The file as a whole cannot be read (not gzip, not Parquet, ...)."""


def file_format(path: Path) -> str | None:
    name = path.name.lower()
    for suffix, fmt in sorted(SUFFIXES.items(), key=lambda kv: -len(kv[0])):
        if name.endswith(suffix):
            return fmt
    return None


# ------------------------------------------------------------------------------ NDJSON
def _ndjson_lines(path: Path) -> pa.Table:
    """(line_no, raw, problem). A line that cannot be decoded is kept, with a problem."""
    try:
        if path.name.lower().endswith(".gz"):
            with gzip.open(path, "rb") as f:
                data = f.read()
        else:
            data = path.read_bytes()
    except (OSError, EOFError, zlib.error) as e:
        raise Unreadable(f"{type(e).__name__}: {e}") from e
    if data.startswith(b"\xef\xbb\xbf"):
        data = data[3:]
    try:
        lines = data.decode("utf-8").split("\n")
        raws: list = lines
        problems: list = [None] * len(lines)
        slow = False
    except UnicodeDecodeError:
        slow = True
    if slow:  # only files with a bad byte take the line-by-line path
        raws, problems = [], []
        for b in data.split(b"\n"):
            try:
                raws.append(b.decode("utf-8"))
                problems.append(None)
            except UnicodeDecodeError:
                raws.append(b.decode("utf-8", "backslashreplace"))
                problems.append("bad_encoding")
    if raws and raws[-1] == "":
        raws.pop()
        problems.pop()
    for i, r in enumerate(raws):
        if r.endswith("\r"):
            r = raws[i] = r[:-1]
        if len(r) > MAX_LINE_CHARS:
            raws[i] = r[:1000]
            problems[i] = "line_too_long"
    return pa.table({"line_no": np.arange(1, len(raws) + 1, dtype=np.int64),
                     "raw": pa.array(raws, pa.string()), "problem": pa.array(problems, pa.string())})


def stage_ndjson(con, path: Path) -> None:
    con.register("lines_src", _ndjson_lines(path))
    # Each step is a separate table, so a JSON function never sees a line the previous
    # step rejected. (Inside one CASE, DuckDB may evaluate a branch for rows the WHEN
    # rejected; a guard must sit inside the function's argument, never around the call.)
    con.execute("""CREATE OR REPLACE TEMP TABLE l1 AS
        SELECT line_no, raw, problem,
               problem IS NULL AND raw IS NOT NULL AND json_valid(raw) AS valid
        FROM lines_src""")
    con.unregister("lines_src")
    con.execute("""CREATE OR REPLACE TEMP TABLE l2 AS
        SELECT line_no, raw, problem,
               coalesce(json_type(CASE WHEN valid THEN raw END) = 'OBJECT', false) AS obj
        FROM l1""")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE l3 AS
        SELECT line_no, raw, problem, obj,
               len(json_keys(CASE WHEN obj THEN raw END))
                 <> len(list_distinct(json_keys(CASE WHEN obj THEN raw END))) AS dup_key,
               json_transform(CASE WHEN obj THEN raw END, '{JSON_SHAPE}') AS j
        FROM l2""")
    cols = ", ".join(f"j.{f} AS {f}" for f in FIELDS)
    con.execute(f"""CREATE OR REPLACE TEMP TABLE stg_fields AS
        SELECT line_no, raw,
               CASE WHEN problem IS NOT NULL THEN problem
                    WHEN NOT obj THEN 'bad_json'
                    WHEN dup_key THEN 'duplicate_key' END AS reason0,
               {cols}, NULL::BIGINT AS event_us
        FROM l3""")
    con.execute("DROP TABLE l1; DROP TABLE l2; DROP TABLE l3")


# ----------------------------------------------------------------------------- Parquet
def _as_text(col: pa.ChunkedArray) -> pa.ChunkedArray:
    """Exact text for integer and string columns. Anything else (float, bool, decimal
    with a fraction, date, ...) becomes a marker that no rule accepts."""
    t = col.type
    if pa.types.is_dictionary(t):
        col, t = col.cast(t.value_type), t.value_type
    if pa.types.is_integer(t) or pa.types.is_string(t) or pa.types.is_large_string(t):
        return col.cast(pa.string())
    if pa.types.is_decimal(t) and t.scale == 0:
        return col.cast(pa.string())
    return pc.if_else(pc.is_null(col), pa.scalar(None, pa.string()), pa.scalar(f"!{t}", pa.string()))


def stage_parquet(con, path: Path) -> None:
    try:
        src = pq.read_table(path)
    except (OSError, pa.ArrowException) as e:
        raise Unreadable(f"{type(e).__name__}: {e}") from e
    n = src.num_rows
    names = src.column_names
    out = {"line_no": pa.array(np.arange(1, n + 1, dtype=np.int64))}
    nulls = pa.nulls(n, pa.string())
    event_us = pa.nulls(n, pa.int64())
    for f in FIELDS:
        if names.count(f) != 1:  # missing, or ambiguous because it appears twice
            out[f] = nulls
            continue
        col = src.column(names.index(f))
        if f == "event_time" and pa.types.is_timestamp(col.type):
            if col.type.tz is None:  # a time without a zone is refused, as in NDJSON
                out[f] = pc.if_else(pc.is_null(col), pa.scalar(None, pa.string()),
                                    pa.scalar("!timestamp-without-zone", pa.string()))
            else:  # round DOWN to the millisecond later, so a time never crosses midnight
                event_us = col.cast(pa.timestamp("us", "UTC"), safe=False).cast(pa.int64())
                out[f] = nulls
            continue
        out[f] = _as_text(col)
    out["event_us"] = event_us
    con.register("pq_fields", pa.table(out))
    con.register("pq_src", src)
    cols = ", ".join(f"f.{f}" for f in FIELDS)
    con.execute(f"""CREATE OR REPLACE TEMP TABLE stg_fields AS
        SELECT f.line_no, to_json(o)::VARCHAR AS raw, NULL::VARCHAR AS reason0, {cols}, f.event_us
        FROM pq_fields f POSITIONAL JOIN pq_src o""")
    con.unregister("pq_fields")
    con.unregister("pq_src")


def stage(con, path: Path) -> None:
    if file_format(path) == "parquet":
        stage_parquet(con, path)
    else:
        stage_ndjson(con, path)
