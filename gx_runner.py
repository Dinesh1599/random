"""Shared Great Expectations runner for all delivery pipelines.

One engine, many pipelines. Everything unique to a pipeline lives in a small
YAML contract file (see contracts/*.yml). The engine supports two checkpoints:

  gx1  validates the raw extract parquet schema(s) before dbt runs
  gx2  validates the final delivery table in DuckDB after dbt runs

Usage:
  python gx_runner.py --contract contracts/carfax_vhr_adas.yml --checkpoint gx1
  python gx_runner.py --contract contracts/carfax_vhr_adas.yml --checkpoint gx2 \
      --duckdb-path path/to/warehouse.duckdb --result-json results/gx2.json
"""

import argparse
import ast
import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import great_expectations as gx
import pandas as pd
import pyarrow.parquet as pq
import yaml
from great_expectations import ExpectationSuite
from great_expectations.core.batch import Batch
from great_expectations.core.expectation_validation_result import ExpectationValidationResult
from great_expectations.execution_engine import PandasExecutionEngine
from great_expectations.validator.validator import Validator

log = logging.getLogger("gx_runner")


# ---------------------------------------------------------------------------
# small SQL helpers
# ---------------------------------------------------------------------------

def _quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _safe_relation(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*", name):
        raise ValueError(f"unsafe DuckDB relation name: {name!r}")
    return ".".join(_quote_identifier(part) for part in name.split("."))


def _trimmed(column: str) -> str:
    return f"trim(cast({_quote_identifier(column)} as varchar))"


def _nonblank(column: str) -> str:
    return f"nullif({_trimmed(column)}, '') is not null"


def _csv_values(values) -> str:
    return ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)


def _count_failures(con: duckdb.DuckDBPyConnection, relation: str, predicate: str) -> int:
    sql = f"select count(*) from {relation} where {predicate}"
    return int(con.execute(sql).fetchone()[0])


# ---------------------------------------------------------------------------
# GX plumbing (identical to the original per-pipeline scripts)
# ---------------------------------------------------------------------------

def _build_validator(df: pd.DataFrame, suite_name: str) -> Validator:
    context = gx.get_context(mode="ephemeral")
    suite = ExpectationSuite(name=suite_name)
    return Validator(
        execution_engine=PandasExecutionEngine(),
        batches=[Batch(data=df)],
        expectation_suite=suite,
        data_context=context,
    )


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_jsonable(v) for v in value]
    if hasattr(value, "item"):
        return value.item()
    return value


def _add_result(results: list, name: str, success: bool, observed: object, details: str) -> None:
    results.append(
        {
            "expectation": name,
            "success": bool(success),
            "observed": _jsonable(observed),
            "details": details,
        }
    )


def _add_gx_result(
    results: list,
    name: str,
    gx_result: ExpectationValidationResult,
    details: str,
    observed_override: object | None = None,
) -> None:
    observed = observed_override
    if observed is None:
        observed = dict(gx_result.result).get("observed_value", gx_result.result)
    _add_result(results, name, bool(gx_result.success), observed, details)


def _expect_failure_count_zero(
    validator: Validator,
    results: list,
    column: str,
    observed: int,
    name: str,
    details: str,
) -> None:
    gx_result = validator.expect_column_values_to_be_between(
        column,
        min_value=0,
        max_value=0,
        result_format="SUMMARY",
    )
    _add_gx_result(results, name, gx_result, details, observed_override=observed)


# ---------------------------------------------------------------------------
# contract loading
# ---------------------------------------------------------------------------

class Contract:
    """A parsed pipeline contract (YAML plus optional dbt-macro field list)."""

    def __init__(self, data: dict, contract_dir: Path, contract_sql_override: Path | None = None):
        self.data = data
        self.pipeline: str = data["pipeline"]
        self.final_table: str = data["final_table"]
        self.contract_dir = contract_dir
        self.contract_sql_path: Path | None = None

        if "fields" in data:
            self.fields = [dict(f) for f in data["fields"]]
        elif "fields_from_contract" in data:
            spec = data["fields_from_contract"]
            if contract_sql_override is not None:
                path = contract_sql_override.resolve()
            else:
                path = Path(spec["path"])
                if not path.is_absolute():
                    path = (contract_dir / path).resolve()
            self.contract_sql_path = path
            self.fields = _load_fields_from_dbt_contract(path, spec.get("style", "set_fields"), spec.get("macro"))
        else:
            raise ValueError("contract must define 'fields' or 'fields_from_contract'")

        # merge extra checks declared by column name (used when fields come
        # from a dbt macro file but a pipeline still needs custom column rules)
        extra = data.get("column_checks", {})
        for field in self.fields:
            merged = list(field.get("checks", []))
            merged.extend(extra.get(str(field["name"]), []))
            field["checks"] = merged

        self.final_columns = tuple(str(f["name"]) for f in self.fields)
        self.field_widths = {str(f["name"]): int(f["width"]) for f in self.fields if "width" in f}
        self.field_alignments = {str(f["name"]): f.get("alignment") for f in self.fields if f.get("alignment")}
        self.required_columns = tuple(str(f["name"]) for f in self.fields if f.get("required"))
        self.fixed_width_order = tuple(data.get("fixed_width_order", ()))
        self.unique_key = data.get("unique_key")
        self.custom_checks = data.get("custom_checks", [])
        self.order_check = bool(data.get("final_column_order_check", True))
        self.extracts = data.get("extracts", [])


def _load_fields_from_dbt_contract(path: Path, style: str, macro: str | None) -> list[dict]:
    """Read a field list out of a dbt macro .sql file.

    style 'set_fields'  : {% set fields = [ {...}, ... ] %}
    style 'macro_return': {% macro <name>() %} ... return([ {...}, ... ]) ... {% endmacro %}
    """
    text = path.read_text(encoding="utf-8")

    if style == "set_fields":
        match = re.search(r"{%\s*set\s+fields\s*=\s*(\[.*?\])\s*%}", text, re.S)
        if match is None:
            raise ValueError(f"Could not find 'set fields = [...]' in {path}")
        literal = match.group(1)
    elif style == "macro_return":
        pattern = (
            r"{%\s*macro\s+" + re.escape(macro or "") + r"\(\)\s*%}.*?return\(\[(.*?)\]\).*?{%\s*endmacro\s*%}"
        )
        match = re.search(pattern, text, flags=re.S)
        if match is None:
            raise ValueError(f"Could not find macro {macro} in {path}")
        literal = "[" + match.group(1) + "]"
    else:
        raise ValueError(f"unknown fields_from_contract style: {style!r}")

    literal = re.sub(r"\btrue\b", "True", literal)
    literal = re.sub(r"\bfalse\b", "False", literal)
    fields = ast.literal_eval(literal)

    for field in fields:
        missing = {"name", "width"} - set(field)
        if missing:
            raise ValueError(f"delivery field missing keys {sorted(missing)}: {field!r}")
    return [dict(f) for f in fields]


# ---------------------------------------------------------------------------
# field rule registry
#
# Each rule builds one (or two) QC checks:
#   key       -> entry in the counts dict (also in the JSON payload)
#   name      -> the expectation name shown in logs/results
#   details   -> human explanation
#   predicate -> DuckDB WHERE clause counting FAILING rows
# YAML can override name/details on any check.
# ---------------------------------------------------------------------------

_DECIMAL_WORDS = {2: "two", 3: "three", 4: "four", 5: "five", 6: "six"}


def _rule_checks(column: str, check: dict) -> list[dict]:
    rule = check["rule"]
    quoted = _quote_identifier(column)
    trimmed = _trimmed(column)
    nonblank = _nonblank(column)
    lower = column.lower()
    out: list[dict] = []

    if rule == "integer":
        out.append({
            "key": f"{lower}_numeric_failures",
            "name": f"{column}_is_numeric",
            "details": f"{column} must be numeric when populated.",
            "predicate": f"{nonblank} and try_cast({quoted} as decimal(38, 0)) is null",
        })
    elif rule == "unsigned_integer":
        out.append({
            "key": f"{lower}_format_failures",
            "name": f"{column}_has_valid_format",
            "details": f"{column} must be a whole non-negative number.",
            "predicate": (
                f"{nonblank} and (try_cast({quoted} as decimal(38, 0)) is null "
                f"or not regexp_matches({trimmed}, '^[0-9]+$'))"
            ),
        })
    elif rule == "numeric":
        out.append({
            "key": f"{lower}_format_failures",
            "name": f"{column}_is_numeric",
            "details": f"{column} must be numeric when populated.",
            "predicate": f"{nonblank} and try_cast({quoted} as double) is null",
        })
    elif rule == "decimal":
        places = int(check["places"])
        word = _DECIMAL_WORDS.get(places, str(places))
        out.append({
            "key": f"{lower}_numeric_failures",
            "name": f"{column}_is_numeric",
            "details": f"{column} must be numeric when populated.",
            "predicate": f"{nonblank} and try_cast({quoted} as double) is null",
        })
        out.append({
            "key": f"{lower}_format_failures",
            "name": f"{column}_has_{word}_decimal_places",
            "details": f"{column} must be formatted with exactly {word} decimal places when populated.",
            "predicate": (
                f"{nonblank} and (try_cast({quoted} as double) is null "
                f"or not regexp_matches({trimmed}, '^-?[0-9]+[.][0-9]{{{places}}}$'))"
            ),
        })
    elif rule == "date":
        out.append({
            "key": f"{lower}_date_format_failures",
            "name": f"{column}_is_yyyy_mm_dd",
            "details": f"{column} must be formatted as YYYY-MM-DD when populated.",
            "predicate": (
                f"{nonblank} and (not regexp_matches({trimmed}, '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$') "
                f"or try_cast({trimmed} as date) is null)"
            ),
        })
    elif rule == "date_strptime":
        fmt = str(check["format"])
        length = check.get("length")
        length_clause = f"length({trimmed}) <> {int(length)} or " if length else ""
        out.append({
            "key": f"{lower}_date_format_failures",
            "name": f"{column}_matches_date_format",
            "details": f"{column} must parse with the date format {fmt}.",
            "predicate": (
                f"{nonblank} and ({length_clause}"
                f"try_strptime(cast({quoted} as varchar), '{fmt}') is null)"
            ),
        })
    elif rule == "compact_date":
        out.append({
            "key": f"{lower}_compact_date_failures",
            "name": f"{column}_is_yyyymmdd",
            "details": f"{column} must be formatted as YYYYMMDD when populated.",
            "predicate": (
                f"{nonblank} and (not regexp_matches({trimmed}, '^[0-9]{{8}}$') "
                f"or try_strptime(cast({quoted} as varchar), '%Y%m%d') is null)"
            ),
        })
    elif rule == "yyyymm":
        out.append({
            "key": f"{lower}_format_failures",
            "name": f"{column}_has_valid_format",
            "details": f"{column} must be a six digit YYYYMM value.",
            "predicate": f"{nonblank} and not regexp_matches({trimmed}, '^[0-9]{{6}}$')",
        })
        out.append({
            "key": f"{lower}_domain_failures",
            "name": f"{column}_has_valid_month",
            "details": f"{column} must contain a valid month from 01 through 12.",
            "predicate": (
                f"{nonblank} and regexp_matches({trimmed}, '^[0-9]{{6}}$') "
                f"and (substr({trimmed}, 5, 2) < '01' or substr({trimmed}, 5, 2) > '12')"
            ),
        })
    elif rule == "state_code":
        out.append({
            "key": f"{lower}_format_failures",
            "name": f"{column}_has_valid_format",
            "details": f"{column} must be a two letter state code.",
            "predicate": f"{nonblank} and not regexp_matches({trimmed}, '^[A-Z]{{2}}$')",
        })
    elif rule == "zipcode5":
        out.append({
            "key": f"{lower}_format_failures",
            "name": f"{column}_has_valid_format",
            "details": f"{column} must be a five digit ZIP code.",
            "predicate": f"{nonblank} and not regexp_matches({trimmed}, '^[0-9]{{5}}$')",
        })
    elif rule == "exact_length":
        length = int(check["length"])
        out.append({
            "key": f"{lower}_length_failures",
            "name": f"{column}_has_exact_length_{length}",
            "details": f"{column} must be exactly {length} characters when populated.",
            "predicate": f"{nonblank} and length({trimmed}) <> {length}",
        })
    elif rule == "allowed_values":
        values = check["values"]
        expr = f"upper({trimmed})" if check.get("uppercase") else trimmed
        out.append({
            "key": f"{lower}_domain_failures",
            "name": f"{column}_has_valid_domain",
            "details": f"{column} must be one of {', '.join(str(v) for v in values)} when populated.",
            "predicate": f"{nonblank} and {expr} not in ({_csv_values(values)})",
        })
    elif rule == "excluded_values":
        values = check["values"]
        expr = f"upper({trimmed})" if check.get("uppercase") else trimmed
        out.append({
            "key": f"{lower}_excluded_failures",
            "name": f"{column}_excludes_forbidden_values",
            "details": f"{column} must not be one of {', '.join(str(v) for v in values)}.",
            "predicate": f"{nonblank} and {expr} in ({_csv_values(values)})",
        })
    elif rule == "equals":
        value = str(check["value"])
        out.append({
            "key": f"{lower}_domain_failures",
            "name": f"{column}_equals_expected_value",
            "details": f"{column} must be the fixed value {value}.",
            "predicate": f"{nonblank} and {trimmed} <> '" + value.replace("'", "''") + "'",
        })
    elif rule == "regex":
        pattern = str(check["pattern"])
        out.append({
            "key": f"{lower}_format_failures",
            "name": f"{column}_has_valid_format",
            "details": f"{column} must match the pattern {pattern}.",
            "predicate": f"{nonblank} and not regexp_matches({trimmed}, '" + pattern.replace("'", "''") + "')",
        })
    elif rule == "min_date":
        value = str(check["value"])
        out.append({
            "key": f"{lower}_cutoff_failures",
            "name": f"{column}_respects_fixed_cutoff",
            "details": f"{column} must be on or after {value}.",
            "predicate": f"{nonblank} and try_cast({trimmed} as date) < date '{value}'",
        })
    elif rule == "custom":
        out.append({
            "key": check["key"],
            "name": check["name"],
            "details": check["details"],
            "predicate": check["predicate"],
        })
    elif rule == "non_negative":
        out.append({
            "key": f"{lower}_domain_failures",
            "name": f"{column}_is_nonnegative",
            "details": f"{column} cannot be negative.",
            "predicate": f"{nonblank} and try_cast({quoted} as double) < 0",
        })
    else:
        raise ValueError(f"unknown rule {rule!r} on column {column}")

    # allow the YAML to override the generated name/details (and key)
    for item in out:
        if "key" in check and len(out) == 1:
            item["key"] = check["key"]
        if "name" in check and len(out) == 1:
            item["name"] = check["name"]
        if "details" in check and len(out) == 1:
            item["details"] = check["details"]
    return out


def _build_field_checks(contract: Contract) -> list[dict]:
    """Expand every field into its ordered list of QC checks."""
    checks: list[dict] = []
    for field in contract.fields:
        column = str(field["name"])
        lower = column.lower()

        if field.get("required"):
            checks.append({
                "column": column,
                "key": f"blank_{lower}_failures",
                "name": f"{column}_is_not_blank",
                "details": f"{column} cannot be null or blank.",
                "predicate": f"nullif({_trimmed(column)}, '') is null",
            })

        if "width" in field:
            width = int(field["width"])
            checks.append({
                "column": column,
                "key": f"{lower}_width_failures",
                "name": f"{column}_fits_delivery_width",
                "details": f"{column} must fit the delivery width of {width}.",
                "predicate": f"length(coalesce(cast({_quote_identifier(column)} as varchar), '')) > {width}",
            })

        # 'kind' from dbt contract files maps to default rules
        for check in _kind_to_checks(field.get("kind")) + list(field.get("checks", [])):
            for item in _rule_checks(column, check):
                item["column"] = column
                checks.append(item)
    return checks


def _kind_to_checks(kind: str | None) -> list[dict]:
    """Default rule mapping for the 'kind' values used in dbt contract macros."""
    if kind in (None, "char"):
        return []
    mapping = {
        "integer": [{"rule": "integer"}],
        "number": [{"rule": "numeric"}],
        "date": [{"rule": "date"}],
        "decimal2": [{"rule": "decimal", "places": 2}],
        "decimal4": [{"rule": "decimal", "places": 4}],
        "decimal5": [{"rule": "decimal", "places": 5}],
        "decimal6": [{"rule": "decimal", "places": 6}],
    }
    if kind not in mapping:
        raise ValueError(f"no default rule mapping for kind {kind!r}; declare checks in the YAML instead")
    return [dict(c) for c in mapping[kind]]


# ---------------------------------------------------------------------------
# payload
# ---------------------------------------------------------------------------

def _payload(pipeline: str, checkpoint: str, results: list, **metadata: object) -> dict:
    return {
        "pipeline": pipeline,
        "checkpoint": checkpoint,
        "validated_at_utc": datetime.now(timezone.utc).isoformat(),
        "gx_version": gx.__version__,
        "success": all(bool(result["success"]) for result in results),
        **metadata,
        "results": results,
    }


# ---------------------------------------------------------------------------
# GX1: raw extract schema validation
# ---------------------------------------------------------------------------

def _resolve_expected_columns(extract: dict, contract: Contract) -> tuple[str, ...]:
    if "expected_columns" in extract:
        return tuple(extract["expected_columns"])
    if extract.get("expected_columns_from_fields"):
        columns = list(contract.final_columns)
        for column in extract.get("except_columns", []):
            if column in columns:
                columns.remove(column)
        return tuple(extract.get("prepend_columns", [])) + tuple(columns)
    raise ValueError("extract needs 'expected_columns' or 'expected_columns_from_fields: true'")


def _validate_one_extract(extract: dict, contract: Contract, results: list) -> None:
    label = extract.get("label", "extract")
    prefix = extract.get("result_prefix")  # e.g. 'incidentsprimema' -> 'incidentsprimema_has_expected_columns'
    path = Path(extract["path"])
    expected_columns = _resolve_expected_columns(extract, contract)
    extra_mode = extract.get("extra_columns", "block")  # block | report | skip
    order_check = extract.get("order_check", True)

    if not path.exists():
        _add_result(
            results,
            f"{prefix}_is_readable" if prefix else "raw_extract_is_readable",
            False,
            str(path),
            f"The {label} parquet file must exist before dbt runs.",
        )
        return

    try:
        parquet_file = pq.ParquetFile(path)
    except Exception as exc:
        _add_result(
            results,
            f"{prefix}_is_readable" if prefix else "raw_extract_is_readable",
            False,
            {"path": str(path), "error": str(exc)},
            f"The {label} parquet file must be readable before dbt runs.",
        )
        return

    actual_columns = tuple(parquet_file.schema_arrow.names)
    row_count = parquet_file.metadata.num_rows if parquet_file.metadata is not None else None
    validator = _build_validator(
        pd.DataFrame(columns=list(actual_columns)),
        f"{contract.pipeline.lower()}_gx1_{prefix or 'extract'}_schema",
    )

    missing_columns = [c for c in expected_columns if c not in actual_columns]
    unexpected_columns = [c for c in actual_columns if c not in expected_columns]

    _add_result(
        results,
        f"{prefix}_is_readable" if prefix else "raw_extract_is_readable",
        True,
        {"path": str(path), "row_count": row_count},
        f"The {label} parquet file can be opened.",
    )
    _add_gx_result(
        results,
        f"{prefix}_has_expected_columns" if prefix else "raw_extract_has_expected_columns",
        validator.expect_table_columns_to_match_set(list(expected_columns), exact_match=False, result_format="SUMMARY"),
        f"Every source column required by the {contract.pipeline} pipeline must exist.",
        observed_override={"actual_columns": actual_columns, "missing_columns": missing_columns},
    )
    _add_gx_result(
        results,
        f"{prefix}_has_no_removed_columns" if prefix else "raw_extract_has_no_removed_columns",
        validator.expect_table_columns_to_match_set(list(expected_columns), exact_match=False, result_format="SUMMARY"),
        "A missing expected column means the upstream extract removed or renamed a delivery field.",
        observed_override=missing_columns,
    )

    if extra_mode == "block":
        _add_gx_result(
            results,
            f"{prefix}_has_no_new_columns" if prefix else "raw_extract_has_no_new_columns",
            validator.expect_table_columns_to_match_set(list(expected_columns), exact_match=True, result_format="SUMMARY"),
            "Unexpected source columns indicate upstream schema drift that should be reviewed.",
            observed_override=unexpected_columns,
        )
    elif extra_mode == "report":
        _add_result(
            results,
            f"{prefix}_unexpected_columns_reported" if prefix else "raw_extract_unexpected_columns_reported",
            True,
            unexpected_columns,
            "Extra source columns are reported for review without blocking the run.",
        )

    if order_check:
        _add_gx_result(
            results,
            f"{prefix}_column_order_matches_contract" if prefix else "raw_extract_column_order_matches_baseline",
            validator.expect_table_columns_to_match_ordered_list(list(expected_columns), result_format="SUMMARY"),
            "The raw extract column order should match the expected baseline.",
        )

    forbidden = extract.get("forbidden_columns")
    if forbidden:
        present = [c for c in forbidden["columns"] if c in actual_columns]
        details = forbidden.get("details", "These columns are intentionally excluded upstream.")
        if forbidden.get("mode", "block") == "block":
            removed_validator = _build_validator(
                pd.DataFrame({"forbidden_column_count": [len(present)]}),
                f"{contract.pipeline.lower()}_gx1_forbidden_columns",
            )
            _add_gx_result(
                results,
                f"{prefix}_has_no_forbidden_columns" if prefix else "raw_extract_has_no_forbidden_columns",
                removed_validator.expect_column_values_to_be_between(
                    "forbidden_column_count", min_value=0, max_value=0, result_format="SUMMARY"
                ),
                details,
                observed_override=present,
            )
        else:
            _add_result(
                results,
                f"{prefix}_forbidden_columns_detected" if prefix else "raw_extract_forbidden_columns_detected",
                True,
                present,
                details,
            )


def validate_extract_schema(contract: Contract, path_overrides: dict[str, str]) -> dict:
    results: list = []
    for extract in contract.extracts:
        extract = dict(extract)
        key = extract.get("result_prefix") or extract.get("label") or "extract"
        if key in path_overrides:
            extract["path"] = path_overrides[key]
        _validate_one_extract(extract, contract, results)

    return _payload(
        contract.pipeline,
        "gx1_extract_schema",
        results,
        extracts={
            (e.get("result_prefix") or e.get("label") or "extract"): str(
                path_overrides.get(e.get("result_prefix") or e.get("label") or "extract", e["path"])
            )
            for e in contract.extracts
        },
    )


# ---------------------------------------------------------------------------
# GX2: final delivery table validation
# ---------------------------------------------------------------------------

def _final_table_qc_counts(
    con: duckdb.DuckDBPyConnection,
    relation: str,
    actual_columns: tuple[str, ...],
    field_checks: list[dict],
    contract: Contract,
) -> dict[str, int]:
    counts: dict[str, int] = {}

    for check in field_checks:
        counts.setdefault(check["key"], 0)
        if check["column"] in actual_columns:
            counts[check["key"]] = _count_failures(con, relation, check["predicate"])

    for custom in contract.custom_checks:
        counts[custom["key"]] = 0
        required = custom.get("requires_columns", [])
        if all(column in actual_columns for column in required):
            counts[custom["key"]] = _count_failures(con, relation, custom["predicate"])

    if contract.unique_key:
        counts["duplicate_delivery_key_groups"] = 0
        key_columns = contract.unique_key["columns"]
        if all(column in actual_columns for column in key_columns):
            group_by = ", ".join(
                f"coalesce(trim(cast({_quote_identifier(column)} as varchar)), '')" for column in key_columns
            )
            counts["duplicate_delivery_key_groups"] = int(
                con.execute(
                    f"""
                    select count(*)
                    from (
                        select {group_by}
                        from {relation}
                        group by {group_by}
                        having count(*) > 1
                    ) as duplicates
                    """
                ).fetchone()[0]
            )

    return counts


def validate_final_table(contract: Contract, duckdb_path: Path, table: str) -> dict:
    relation = _safe_relation(table)
    results: list = []
    slug = contract.pipeline.lower()
    field_checks = _build_field_checks(contract)

    contract_meta = {
        "columns": contract.final_columns,
        "required_columns": contract.required_columns,
        "field_widths": contract.field_widths,
        "alignments": contract.field_alignments,
    }
    if contract.fixed_width_order:
        contract_meta["fixed_width_columns"] = contract.fixed_width_order
    if contract.unique_key:
        contract_meta["delivery_key"] = tuple(contract.unique_key["columns"])

    _add_result(
        results,
        "delivery_contract_is_configured",
        True,
        contract_meta if contract.contract_sql_path is None
        else {**contract_meta, "contract_path": str(contract.contract_sql_path)},
        f"GX2 uses the {contract.pipeline} delivery contract from the pipeline YAML; it does not read an Excel input spec at runtime.",
    )

    if contract.fixed_width_order:
        contract_validator = _build_validator(
            pd.DataFrame(columns=list(contract.fixed_width_order)),
            f"{slug}_gx2_delivery_contract",
        )
        _add_gx_result(
            results,
            "fixed_width_order_matches_delivery_contract",
            contract_validator.expect_table_columns_to_match_set(
                list(contract.final_columns), exact_match=True, result_format="SUMMARY"
            ),
            f"The fixed-width export columns must match the embedded {contract.pipeline} delivery contract.",
            observed_override=tuple(contract.fixed_width_order),
        )

    try:
        with duckdb.connect(str(duckdb_path), read_only=True) as con:
            cursor = con.execute(f"select * from {relation} limit 0")
            actual_columns = tuple(column[0] for column in cursor.description)
            row_count = int(con.execute(f"select count(*) from {relation}").fetchone()[0])

            schema_validator = _build_validator(
                pd.DataFrame(columns=list(actual_columns)),
                f"{slug}_gx2_final_schema",
            )

            _add_result(
                results,
                "final_table_is_queryable",
                True,
                {"table": table, "row_count": row_count},
                "The final DuckDB table can be queried.",
            )
            _add_gx_result(
                results,
                "final_table_has_rows",
                _build_validator(
                    pd.DataFrame({"row_count": [row_count]}),
                    f"{slug}_gx2_row_count",
                ).expect_column_values_to_be_between("row_count", min_value=1, result_format="SUMMARY"),
                "The final delivery table must contain at least one row.",
                observed_override=row_count,
            )

            missing_columns = [c for c in contract.final_columns if c not in actual_columns]
            unexpected_columns = [c for c in actual_columns if c not in contract.final_columns]
            _add_gx_result(
                results,
                "final_table_has_required_columns",
                schema_validator.expect_table_columns_to_match_set(
                    list(contract.final_columns), exact_match=False, result_format="SUMMARY"
                ),
                f"The final table must expose every {contract.pipeline} delivery column.",
                observed_override={"actual_columns": actual_columns, "missing_columns": missing_columns},
            )
            _add_gx_result(
                results,
                "final_table_has_no_unexpected_columns",
                schema_validator.expect_table_columns_to_match_set(
                    list(contract.final_columns), exact_match=True, result_format="SUMMARY"
                ),
                f"The final table should only expose the {contract.pipeline} delivery columns.",
                observed_override=unexpected_columns,
            )
            if contract.order_check:
                _add_gx_result(
                    results,
                    "final_table_column_order_matches_delivery_contract",
                    schema_validator.expect_table_columns_to_match_ordered_list(
                        list(contract.final_columns), result_format="SUMMARY"
                    ),
                    "The final table column order should match the embedded delivery contract.",
                )

            counts = _final_table_qc_counts(con, relation, actual_columns, field_checks, contract)
    except Exception as exc:
        _add_result(
            results,
            "final_table_is_queryable",
            False,
            {"duckdb_path": str(duckdb_path), "table": table, "error": str(exc)},
            "The final DuckDB table must be queryable before exports run.",
        )
        return _payload(
            contract.pipeline,
            "gx2_final_table",
            results,
            delivery_contract=contract_meta,
            duckdb_path=str(duckdb_path),
            table=table,
        )

    qc_validator = _build_validator(pd.DataFrame([counts]), f"{slug}_gx2_final_qc")

    for check in field_checks:
        _expect_failure_count_zero(
            qc_validator, results, check["key"], counts[check["key"]], check["name"], check["details"]
        )

    for custom in contract.custom_checks:
        _expect_failure_count_zero(
            qc_validator, results, custom["key"], counts[custom["key"]], custom["name"], custom["details"]
        )

    if contract.unique_key:
        key_details = contract.unique_key.get(
            "details",
            ", ".join(contract.unique_key["columns"]) + " should identify one delivery row.",
        )
        if contract.unique_key.get("mode", "block") == "report":
            _add_result(
                results,
                contract.unique_key.get("name", "duplicate_delivery_key_groups_reported"),
                True,
                counts["duplicate_delivery_key_groups"],
                key_details,
            )
        else:
            _expect_failure_count_zero(
                qc_validator,
                results,
                "duplicate_delivery_key_groups",
                counts["duplicate_delivery_key_groups"],
                contract.unique_key.get("name", "delivery_key_is_unique"),
                key_details,
            )

    return _payload(
        contract.pipeline,
        "gx2_final_table",
        results,
        delivery_contract=contract_meta,
        duckdb_path=str(duckdb_path),
        table=table,
    )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser(description="Run Great Expectations checks for a pipeline contract.")
    parser.add_argument("--contract", type=Path, required=True, help="Path to the pipeline YAML contract.")
    parser.add_argument(
        "--checkpoint",
        choices=["gx1", "gx2"],
        default="gx2",
        help="gx1 validates the raw extract schema; gx2 validates the final delivery table.",
    )
    parser.add_argument(
        "--extract-path",
        type=Path,
        help="Override the extract path (only valid when the contract has a single extract).",
    )
    parser.add_argument(
        "--extract-override",
        action="append",
        default=[],
        metavar="NAME=PATH",
        help="Override a named extract path, e.g. --extract-override policy_home=data/PolicyHome.parquet",
    )
    parser.add_argument("--duckdb-path", type=Path)
    parser.add_argument("--table", help="Override the final table name from the contract.")
    parser.add_argument(
        "--contract-sql-path",
        type=Path,
        help="Override the dbt contract .sql path for contracts using fields_from_contract.",
    )
    parser.add_argument("--result-json", type=Path)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    data = yaml.safe_load(args.contract.read_text(encoding="utf-8"))
    contract = Contract(data, args.contract.resolve().parent, contract_sql_override=args.contract_sql_path)

    path_overrides: dict[str, str] = {}
    for item in args.extract_override:
        name, _, value = item.partition("=")
        if not value:
            parser.error(f"--extract-override must look like NAME=PATH, got {item!r}")
        path_overrides[name] = value
    if args.extract_path is not None:
        if len(contract.extracts) != 1:
            parser.error("--extract-path only works for single-extract contracts; use --extract-override NAME=PATH")
        key = contract.extracts[0].get("result_prefix") or contract.extracts[0].get("label") or "extract"
        path_overrides[key] = str(args.extract_path)

    if args.checkpoint == "gx1":
        payload = validate_extract_schema(contract, path_overrides)
    else:
        if args.duckdb_path is None:
            parser.error("--duckdb-path is required for --checkpoint gx2")
        payload = validate_final_table(contract, args.duckdb_path, args.table or contract.final_table)

    if args.result_json is not None:
        args.result_json.parent.mkdir(parents=True, exist_ok=True)
        args.result_json.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        log.info("wrote validation results to %s", args.result_json)

    for result in payload["results"]:
        status = "PASS" if result["success"] else "FAIL"
        log.info("%s %s observed=%s", status, result["expectation"], result["observed"])

    if not payload["success"]:
        log.error("%s %s validation failed", contract.pipeline, payload["checkpoint"])
        return 1

    log.info("%s %s validation passed", contract.pipeline, payload["checkpoint"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
