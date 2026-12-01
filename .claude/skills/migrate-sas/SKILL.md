---
name: migrate-sas
description: Translate one legacy SAS program of sas_legacy/programs/ into a PySpark gold (or silver) module with its pytest + chispa tests, reproducing the SAS results exactly. Use when the user asks to migrate, translate or port a SAS program, DATA step, PROC SQL, MERGE, RETAIN or PROC TRANSPOSE to Spark in this repo.
argument-hint: <sas program, e.g. 02_inventaire.sas>
---

# /migrate-sas: one SAS program → one PySpark module + tests

The SAS code is the **specification**; its outputs in `sas_legacy/outputs/` are the
**reference** of phase 4. The goal is not "similar" results: it is the SAME numbers, so
reproduce the SAS rules literally, including their simplifications. Never "improve" an
actuarial convention during a migration: flag it in the module docstring instead.

## Procedure

1. **Read** the program `sas_legacy/programs/$ARGUMENTS`, plus `00_setup.sas` (constants,
   formats, macros it uses), its section in `docs/sas_logic.md`, and the silver schemas it
   will read (`src/tmp_lakehouse/silver/schemas.py`).
2. **Write the rule map first** and show it to the user before coding: one row per SAS
   statement that changes data → its Spark translation. Inputs, outputs, joins (type and
   keys), filters, computed columns, aggregations, sort/order effects.
3. **Implement** in `src/tmp_lakehouse/<layer>/<name>.py`:
   - pure functions `DataFrame(s) -> DataFrame`, constants passed as arguments
     (`PipelineConfig` values), no I/O inside; the layer's `run_*` does the reads/writes
     through `tmp_lakehouse.common.tables` only;
   - one function per SAS output table, named after it;
   - finish each output with `conform(df, SCHEMA)`; add `SCHEMA` to the layer's
     `schemas.py` (explicit types, never inferred);
   - reuse before writing: `common/actuarial.py` (`age_at`, `age_band`), `gold/base.py`
     (policies ⋈ insured ⟕ deaths), `common/schemas.py` (`AMOUNT`, `TOTAL`, `conform`).
4. **Test** in `tests/<layer>/test_<name>.py` (file name unique across `tests/`: there is
   no `__init__.py`): hand-made rows built with the silver schemas, chispa for DataFrame
   comparisons, **one test per rule boundary** (the `<=` vs `<` cases, missing values,
   empty groups). Comment each input row with what must happen to it.
5. **Hand over**: the user runs every command themselves (never run docker or pytest).
   Give `docker compose run --rm spark pytest -v tests/<layer>` and the expected result,
   plus the key figure to compare with the SAS output when the real pipeline runs.

## SAS → Spark translation table

| SAS | Spark | Trap |
|---|---|---|
| `merge a(in=x) b(in=y); by k; if x and y;` | `a.join(b, "k", "inner")` | duplicates on BOTH sides: SAS pairs rows 1-1, a join makes a product |
| `... if x;` | `a.join(b, "k", "left")` | |
| `proc sort nodupkey dupout=d; by k;` | `row_number()` over `partitionBy(k).orderBy(_line_seq)` | `dropDuplicates` keeps an arbitrary row and loses the rejects |
| `if a then r='X'; else if b then r='Y';` | `F.when(a, "X").when(b, "Y")` | first match wins: keep the SAS order |
| `if cond;` (no `then`) | `.filter(cond)` | |
| `min(a, b)` / `max(a, b)` | `F.least` / `F.greatest` | both SKIP nulls, like SAS |
| `x / y` with y = 0 | `F.try_divide(x, y)` | ANSI mode: `/` by 0 raises; SAS gives missing |
| `input(s, ?? fmt.)` | `F.try_to_date`, `Column.try_cast` | ANSI mode: `to_date`/`cast` on bad text raise |
| blank string `''` | `null` | SAS has no empty string: `nullif(trim(c), '')` |
| `missing(x)` | `x.isNull()` | |
| `(cond)` used as a number | `cond.cast("int")` | SAS true = 1, false = 0 |
| `year(d)`, `month(d)`, `day(d)` | `F.year`, `F.month`, `F.dayofmonth` | |
| `mdy(m, d, y)` | `F.make_date(y, m, d)` | argument order differs |
| `'31DEC2025'd` / `&val_date` | `F.lit(cfg.valuation_date)` | |
| `%age(...)` | `age_at(birth, at)` | never `months_between` |
| `put(age, agebd.)` | `age_band(age)` | |
| `proc sql; group by` + `count(*)`, `sum`, `mean` | `groupBy().agg(F.count("*"), F.sum, F.avg)` | `count(*)` is a long, `avg` a double |
| `calculated x` | reuse the column alias (CTE or a second `select`) | |
| `full join` + `coalesce(p.k, s.k)` | `a.join(b, keys, "full")` + `F.coalesce` | join on column NAMES merges the keys for you |
| `retain` + `first.g` (running total) | `F.sum(x).over(Window.partitionBy(g).orderBy(o).rowsBetween(Window.unboundedPreceding, 0))` | the default frame is RANGE: ties on `o` would be summed together |
| `do y = a to b; ... output; end;` | `F.explode(F.sequence(a, b))` | filter `a <= b` first: `sequence(5, 3)` = `[5, 4, 3]`, SAS does 0 iterations |
| `proc transpose; by g; id y; var v;` | `groupBy(g).pivot("y", values).agg(F.first(v))` | give `values` explicitly: no extra pass, stable columns |
| `outer union corr` | `unionByName(..., allowMissingColumns=True)` | |
| SAS date in a CSV export (e.g. `20278`) | Spark keeps `DateType` | the phase 4 comparison converts: days since 1960-01-01 |

## Rules of this repo (see CLAUDE.md)
- Native `pyspark.sql.functions` only, no Python UDF.
- Pipeline code must also run on Databricks serverless (Spark Connect): no RDD, no
  `sparkContext`, no `cache()`.
- Money: `DecimalType` (`AMOUNT` per row, `TOTAL` for sums). Ratios and exposures: double.
- At least one gold table is written in Spark SQL (`gold/sql/*.sql`, run with
  `spark.sql(query, name=df)`).
- Code and comments in English. Explanations to the user in French.
