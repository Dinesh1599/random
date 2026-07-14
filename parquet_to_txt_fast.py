"""Fast parquet/DuckDB -> txt converter.

Drop-in replacement for parquet_to_txt.py with the same CLI. Instead of pulling
batches into pandas and formatting rows in Python, it builds a single SQL
statement and lets DuckDB's COPY engine do all formatting and writing in
vectorized C++. Output is byte-compatible with the original script (see
--help notes on nullable integer columns).
"""

import argparse
import logging
import shutil
from pathlib import Path

import duckdb

log = logging.getLogger("parquet_to_txt_fast")


# ---------------------------------------------------------------- CLI parsing


def _split_arg(value: str | None) -> list[str] | None:
    if not value:
        return None
    return [item.strip() for item in value.split(",") if item.strip()]


def _parse_widths(value: str | None) -> list[int] | None:
    if not value:
        return None
    widths = [int(item.strip()) for item in value.split(",") if item.strip()]
    if any(width <= 0 for width in widths):
        raise ValueError("all widths must be positive integers")
    return widths


def _parse_alignments(value: str | None, count: int) -> list[str]:
    if not value:
        return ["left"] * count
    alignments = [item.strip().lower() for item in value.split(",") if item.strip()]
    if len(alignments) != count:
        raise ValueError("alignment count must match column count")
    invalid = sorted(set(alignments) - {"left", "right"})
    if invalid:
        raise ValueError(f"invalid alignments: {', '.join(invalid)}")
    return alignments


# ------------------------------------------------------------- SQL utilities


def _qident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _sqlstr(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _relation_sql(source: str, duckdb_path: Path | None, source_is_query: bool) -> str:
    if duckdb_path is not None:
        if source_is_query:
            return f"({source}) AS source_query"
        return source  # table name, passed through like the original script
    return f"read_parquet({_sqlstr(source)})"


def _connect(duckdb_path: Path | None, threads: int | None, memory_limit: str | None,
             preserve_order: bool) -> duckdb.DuckDBPyConnection:
    if duckdb_path is not None:
        con = duckdb.connect(str(duckdb_path), read_only=True)
    else:
        con = duckdb.connect()
    if threads:
        con.execute(f"SET threads = {int(threads)}")
    if memory_limit:
        con.execute(f"SET memory_limit = {_sqlstr(memory_limit)}")
    if not preserve_order:
        con.execute("SET preserve_insertion_order = false")
    return con


def _schema(con: duckdb.DuckDBPyConnection, rel_sql: str,
            columns: list[str] | None) -> list[tuple[str, str]]:
    rows = con.execute(f"DESCRIBE SELECT * FROM {rel_sql}").fetchall()
    types = {row[0]: row[1] for row in rows}
    names = columns if columns else [row[0] for row in rows]
    missing = [name for name in names if name not in types]
    if missing:
        raise ValueError(f"columns not found in source: {', '.join(missing)}")
    return [(name, types[name]) for name in names]


def _is_float(dtype: str) -> bool:
    return dtype.upper() in ("FLOAT", "DOUBLE", "REAL")


def _is_timestamp(dtype: str) -> bool:
    return dtype.upper().startswith("TIMESTAMP")


# Matches str(value) / str(pd.Timestamp) semantics used by the original
# per-row formatter in fixed-width mode.
def _text_expr(name: str, dtype: str) -> str:
    q = _qident(name)
    d = dtype.upper()
    if d == "BOOLEAN":
        return f"CASE WHEN {q} THEN 'True' WHEN NOT {q} THEN 'False' END"
    if _is_float(dtype):
        # NaN -> NULL (original treats NaN as missing); integral floats -> "5"
        return (
            f"CASE WHEN isnan({q}) THEN NULL "
            f"WHEN isfinite({q}) AND {q} = trunc({q}) AND abs({q}) < 1.7e38 "
            f"THEN CAST(CAST({q} AS HUGEINT) AS VARCHAR) "
            f"ELSE CAST({q} AS VARCHAR) END"
        )
    if _is_timestamp(dtype):
        return (
            f"CASE WHEN {q} = date_trunc('second', {q}) "
            f"THEN strftime({q}, '%Y-%m-%d %H:%M:%S') "
            f"ELSE strftime({q}, '%Y-%m-%d %H:%M:%S.%f') END"
        )
    return f"CAST({q} AS VARCHAR)"


# --------------------------------------------------------------- delimited


def _timestamp_formats(con: duckdb.DuckDBPyConnection, rel_sql: str,
                       schema: list[tuple[str, str]]) -> dict[str, str]:
    """pandas.to_csv picks ONE format per datetime column:
    date-only if all midnight, seconds if all second-aligned, else microseconds.
    One aggregate scan over just the timestamp columns decides each format."""
    ts_cols = [name for name, dtype in schema if _is_timestamp(dtype)]
    if not ts_cols:
        return {}
    aggs = []
    for name in ts_cols:
        q = _qident(name)
        aggs.append(f"max(CASE WHEN {q} != date_trunc('second', {q}) THEN 2 "
                    f"WHEN {q} != date_trunc('day', {q}) THEN 1 ELSE 0 END)")
    row = con.execute(f"SELECT {', '.join(aggs)} FROM {rel_sql}").fetchone()
    fmt = {0: "%Y-%m-%d", 1: "%Y-%m-%d %H:%M:%S", 2: "%Y-%m-%d %H:%M:%S.%f"}
    return {name: fmt[level if level is not None else 0]
            for name, level in zip(ts_cols, row)}


def _delimited_select(schema: list[tuple[str, str]], ts_formats: dict[str, str]) -> str:
    parts = []
    for name, dtype in schema:
        q = _qident(name)
        if dtype.upper() == "BOOLEAN":
            parts.append(f"CASE WHEN {q} THEN 'True' WHEN NOT {q} THEN 'False' END AS {q}")
        elif _is_float(dtype):
            parts.append(f"CASE WHEN isnan({q}) THEN NULL ELSE {q} END AS {q}")
        elif _is_timestamp(dtype):
            parts.append(f"strftime({q}, {_sqlstr(ts_formats[name])}) AS {q}")
        else:
            parts.append(q)
    return ", ".join(parts)


def write_delimited_txt(
    con: duckdb.DuckDBPyConnection,
    rel_sql: str,
    dest: Path,
    *,
    schema: list[tuple[str, str]],
    delimiter: str,
    include_header: bool,
    na_value: str,
) -> int:
    ts_formats = _timestamp_formats(con, rel_sql, schema)
    select_list = _delimited_select(schema, ts_formats)
    sql = (
        f"COPY (SELECT {select_list} FROM {rel_sql}) TO {_sqlstr(str(dest))} "
        f"(FORMAT CSV, DELIMITER {_sqlstr(delimiter)}, "
        f"HEADER {str(include_header).lower()}, NULL {_sqlstr(na_value)})"
    )
    log.info("running COPY (delimited)")
    return con.execute(sql).fetchone()[0]


# ------------------------------------------------------------- fixed width


def _pad_py(text: str, width: int, alignment: str) -> str:
    text = text[:width]
    return text.rjust(width) if alignment == "right" else text.ljust(width)


def write_fixed_width_txt(
    con: duckdb.DuckDBPyConnection,
    rel_sql: str,
    dest: Path,
    *,
    schema: list[tuple[str, str]],
    widths: list[int],
    alignments: list[str],
    include_header: bool,
    na_value: str,
    truncate: bool,
) -> int:
    if len(schema) != len(widths):
        raise ValueError("width count must match column count")

    parts = []
    for (name, dtype), width, alignment in zip(schema, widths, alignments):
        base = f"COALESCE({_text_expr(name, dtype)}, {_sqlstr(na_value)})"
        if truncate:
            txt = f"substr({base}, 1, {width})"
        else:
            txt = (
                f"CASE WHEN length({base}) > {width} "
                f"THEN error(concat('value exceeds fixed width {width}: ', {base})) "
                f"ELSE {base} END"
            )
        pad_fn = "lpad" if alignment == "right" else "rpad"
        parts.append(f"{pad_fn}({txt}, {width}, ' ')")

    line_expr = " || ".join(parts)

    if include_header:
        # Trick: the padded header line becomes the column alias, and
        # HEADER true writes it as the first line. QUOTE '' disables quoting
        # so both header and data are written raw.
        header_text = "".join(
            _pad_py(name, width, alignment)
            for (name, _), width, alignment in zip(schema, widths, alignments)
        )
        alias = _qident(header_text)
    else:
        alias = _qident("line")

    sql = (
        f"COPY (SELECT {line_expr} AS {alias} FROM {rel_sql}) "
        f"TO {_sqlstr(str(dest))} "
        f"(FORMAT CSV, HEADER {str(include_header).lower()}, QUOTE '', DELIMITER ',')"
    )
    log.info("running COPY (fixed width)")
    return con.execute(sql).fetchone()[0]


# ---------------------------------------------------------------- encoding


def _transcode(dest: Path, encoding: str) -> None:
    """DuckDB writes UTF-8; re-encode in a streaming pass if another encoding
    was requested. No-op for utf-8."""
    if encoding.lower().replace("-", "") == "utf8":
        return
    tmp = dest.with_suffix(dest.suffix + ".utf8tmp")
    dest.rename(tmp)
    log.info("re-encoding to %s", encoding)
    with tmp.open("r", encoding="utf-8", newline="") as src, \
            dest.open("w", encoding=encoding, newline="") as out:
        shutil.copyfileobj(src, out, 1024 * 1024)
    tmp.unlink()


# -------------------------------------------------------------------- main


def main() -> int:
    logging.basicConfig(
        level="INFO",
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    parser = argparse.ArgumentParser(
        description="Convert a parquet file or DuckDB table/query to a text file "
                    "(fast DuckDB COPY implementation).",
    )
    parser.add_argument(
        "source",
        help="Input parquet path (globs like chunks/*.parquet allowed), or "
             "DuckDB table/query when --duckdb-path is used.",
    )
    parser.add_argument("dest", type=Path, help="Output text path.")
    parser.add_argument(
        "--duckdb-path",
        type=Path,
        help="DuckDB database path (opened read-only). When set, source is a "
             "table name unless --query is also set.",
    )
    parser.add_argument(
        "--query",
        action="store_true",
        help="Treat source as a SQL query instead of a DuckDB table name.",
    )
    parser.add_argument("--columns", help="Comma-separated columns to export.")
    parser.add_argument(
        "--mode",
        choices=["delimited", "fixed"],
        default="delimited",
        help="Text output mode.",
    )
    parser.add_argument(
        "--delimiter",
        default="\t",
        help="Delimiter for delimited mode. Default is tab.",
    )
    parser.add_argument("--widths", help="Comma-separated field widths for fixed mode.")
    parser.add_argument("--align", help="Comma-separated fixed-width alignments: left or right.")
    parser.add_argument(
        "--truncate",
        action="store_true",
        help="Truncate fixed-width values that exceed their width.",
    )
    parser.add_argument("--no-header", action="store_true", help="Do not write a header row.")
    parser.add_argument("--na-value", default="", help="Value to write for nulls.")
    parser.add_argument(
        "--batch-size",
        type=int,
        default=100_000,
        help="Ignored; kept for CLI compatibility with parquet_to_txt.py.",
    )
    parser.add_argument("--encoding", default="utf-8")
    parser.add_argument("--threads", type=int, help="DuckDB thread count (default: all cores).")
    parser.add_argument("--memory-limit", help="DuckDB memory limit, e.g. 16GB.")
    parser.add_argument(
        "--no-preserve-order",
        action="store_true",
        help="Allow DuckDB to reorder rows; lowers memory use when order does not matter.",
    )

    args = parser.parse_args()

    if args.duckdb_path is None:
        source_path = Path(args.source)
        if not source_path.exists() and "*" not in args.source:
            raise FileNotFoundError(f"parquet file not found: {args.source}")
    elif not args.duckdb_path.exists():
        raise FileNotFoundError(f"DuckDB database not found: {args.duckdb_path}")

    args.dest.parent.mkdir(parents=True, exist_ok=True)

    columns = _split_arg(args.columns)
    rel_sql = _relation_sql(args.source, args.duckdb_path, args.query)

    con = _connect(args.duckdb_path, args.threads, args.memory_limit,
                   preserve_order=not args.no_preserve_order)
    try:
        schema = _schema(con, rel_sql, columns)

        if args.mode == "fixed":
            if columns is None:
                raise ValueError("--columns is required for fixed mode")
            widths = _parse_widths(args.widths)
            if widths is None:
                raise ValueError("--widths is required for fixed mode")
            rows = write_fixed_width_txt(
                con,
                rel_sql,
                args.dest,
                schema=schema,
                widths=widths,
                alignments=_parse_alignments(args.align, len(columns)),
                include_header=not args.no_header,
                na_value=args.na_value,
                truncate=args.truncate,
            )
        else:
            rows = write_delimited_txt(
                con,
                rel_sql,
                args.dest,
                schema=schema,
                delimiter=args.delimiter,
                include_header=not args.no_header,
                na_value=args.na_value,
            )
    finally:
        con.close()

    _transcode(args.dest, args.encoding)

    log.info("finished %s -> %s (%d rows)", args.source, args.dest, rows)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
