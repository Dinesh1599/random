# gx_runner — one GX engine, 14 pipeline contracts

Replaces the 14 near-identical `*_expectations.py` scripts with:

- `gx_runner.py` — the shared engine (all the boilerplate lives here, once)
- `contracts/*.yml` — one small YAML file per pipeline (only what's unique)

Adding pipeline #15 = writing one new YAML file. No new Python.

## Running it

Same checkpoints, flags, JSON payload shape, and exit codes as the old scripts:

```bash
# gx1: validate raw extract schema before dbt
python gx_runner.py --contract contracts/carfax_vhr_adas.yml --checkpoint gx1

# gx2: validate the final DuckDB table after dbt
python gx_runner.py --contract contracts/carfax_vhr_adas.yml --checkpoint gx2 \
    --duckdb-path warehouse.duckdb --result-json results/gx2.json
```

Extra flags:

- `--extract-path PATH` — override the extract location (single-extract pipelines)
- `--extract-override NAME=PATH` — override one named extract (policy, incidents_dbo)
- `--table NAME` — override the final table
- `--contract-sql-path PATH` — override the dbt macro path (claims, policy)

Airflow: change each task's command from `python <pipeline>_expectations.py ...`
to `python gx_runner.py --contract contracts/<pipeline>.yml ...`. Everything else
(exit 1 on failure, `--result-json`) is unchanged.

## YAML contract anatomy

```yaml
pipeline: DHI
final_table: main_DHI_gold.final_dhi_output

extracts:                      # gx1 config; one entry per source parquet
  - label: vwEnterpriseDataSet
    path: data/DHI/vwEnterpriseDataSet.parquet
    expected_columns: [...]    # or expected_columns_from_fields: true
    extra_columns: block       # block (default) | report | skip
    order_check: true          # default true
    # result_prefix: foo       # prefixes expectation names (multi-extract)
    # forbidden_columns: {columns: [...], mode: block|report, details: "..."}

fields:                        # the delivery contract, in output order
  - name: ZIPCODE_5
    width: 5
    alignment: left
    required: true             # adds the not-blank check
    checks:
      - {rule: zipcode5}

unique_key:
  columns: [POL_NUM, DRVR_SEQ_NUM]
  mode: block                  # block (default) | report (informational only)
  name: delivery_key_is_unique
  details: "..."

custom_checks:                 # escape hatch: raw DuckDB predicates
  - key: birth_date_derivation_failures
    name: BRTH_DT1_matches_BRTH_DT
    details: "..."
    requires_columns: [BRTH_DT, BRTH_DT1]
    predicate: "... SQL counting FAILING rows ..."
```

Claims and Policy keep loading their field list from the dbt macro at runtime:

```yaml
fields_from_contract:
  path: ../dbt_project/macros/claims_delivery_contract.sql   # relative to the YAML
  style: set_fields            # or macro_return + macro: policy_delivery_fields
column_checks:                 # extra rules merged onto contract-loaded fields
  AARP_MEM_FLG:
    - {rule: allowed_values, values: [Y, N, "0", "1"], ...}
```

## Field rules

| rule | what it checks |
|---|---|
| `integer` | castable to a whole number |
| `unsigned_integer` | whole number, digits only |
| `numeric` | castable to double |
| `decimal` (`places: N`) | numeric + exactly N decimal places |
| `date` | YYYY-MM-DD |
| `date_strptime` (`format`, `length`) | any strptime format (carfax MM/DD/YYYY) |
| `compact_date` | YYYYMMDD |
| `yyyymm` | 6 digits + month 01–12 |
| `state_code` | two uppercase letters |
| `zipcode5` | five digits |
| `exact_length` (`length: N`) | trimmed length is exactly N |
| `allowed_values` (`values`, `uppercase`) | value in a fixed set |
| `excluded_values` (`values`) | value NOT in a set (e.g. no MA) |
| `equals` (`value`) | fixed constant (LOOKBACK_YEARS = 7) |
| `regex` (`pattern`) | custom pattern (archive DecYYYY) |
| `min_date` (`value`) | date on/after a cutoff |
| `non_negative` | numeric value >= 0 |
| `custom` (`key`,`name`,`details`,`predicate`) | anything else |

Every rule can override `name` and `details` so the expectation names in your
Airflow logs and result JSONs stay exactly what they were.

Implicit checks (no rule needed): `required: true` → `{col}_is_not_blank`,
`width: N` → `{col}_fits_delivery_width`.

## Small deliberate standardizations vs the originals

Behavior is preserved; a few internals were unified:

1. **Duplicate-key grouping** now always groups on `coalesce(trim(col), '')`
   (a few originals grouped raw values, so trailing spaces counted as distinct).
2. **Width check** always uses `coalesce(cast(col as varchar), '')`.
3. **Fail-clean DuckDB connect** (try/except around gx2) now applies to every
   pipeline, not just cancelled_policy.
4. **Fixed-width contract self-check** compares column *sets* (carfax's export
   order legitimately differs from the table order).
5. A few gx1 expectation names were shortened
   (`incidentsprimema_is_readable` vs `incidentsprimema_extract_is_readable`)
   and some boilerplate `details` strings were unified. All the meaningful,
   pipeline-specific names (`VIN_is_17_characters`, `STATE_CD_excludes_MA`,
   `send_key_is_unique`, `archive_is_dec_year`, ...) are byte-identical.
6. Report-only checks preserved: claims / ecpr / custdir / policy duplicate
   keys stay informational; policy extract extras stay report-only.
# random
