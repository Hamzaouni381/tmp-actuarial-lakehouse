"""Defect injection: right rate, exact manifest, untouched rows really untouched."""

from pyspark.sql import functions as F

from tmp_lakehouse.generate.defects import CATALOG, DUPLICATE, inject_defects, to_raw_strings


def _inject(portfolio, table, cfg):
    clean = to_raw_strings(getattr(portfolio, table))
    dirty, manifest = inject_defects(clean, table, cfg)
    return clean, dirty, manifest


def test_to_raw_strings_formats(spark):
    df = spark.sql(
        "SELECT DATE'2024-03-05' AS d, CAST(1234.5 AS DECIMAL(14,2)) AS m, 7 AS n, 'x' AS s"
    )
    row = to_raw_strings(df).first()
    assert row.asDict() == {"d": "2024-03-05", "m": "1234.50", "n": "7", "s": "x"}


def test_defect_rate_is_close_to_target(small_portfolio, small_cfg):
    clean, _, manifest = _inject(small_portfolio, "premiums", small_cfg)
    rate = manifest.count() / clean.count()
    assert abs(rate - small_cfg.defect_rate) < 0.005, rate


def test_each_premium_defect_type_occurs(small_portfolio, small_cfg):
    _, _, manifest = _inject(small_portfolio, "premiums", small_cfg)
    seen = {r.defect_type for r in manifest.select("defect_type").distinct().collect()}
    assert seen == {d.name for d in CATALOG["premiums"][1]}


def test_row_counts_and_untouched_rows(small_portfolio, small_cfg):
    for table, (id_col, _) in CATALOG.items():
        clean, dirty, manifest = _inject(small_portfolio, table, small_cfg)
        n_duplicates = manifest.filter(F.col("defect_type") == DUPLICATE.name).count()
        assert dirty.count() == clean.count() + n_duplicates, table

        # Rows without a defect must come out byte-identical (exceptAll keeps duplicates)
        untouched = clean.join(manifest.select(F.col("row_id").alias(id_col)), id_col, "left_anti")
        assert untouched.exceptAll(dirty).count() == 0, table


def test_damaged_values_look_damaged(small_portfolio, small_cfg):
    _, dirty, manifest = _inject(small_portfolio, "premiums", small_cfg)
    rows = dirty.join(manifest.withColumnRenamed("row_id", "premium_id"), "premium_id")

    def bad(defect, condition):
        return rows.filter((F.col("defect_type") == defect) & ~condition).count()

    assert bad("DATE_FORMAT_DMY", F.col("due_date").rlike(r"^\d{2}/\d{2}/\d{4}$")) == 0
    assert bad("DECIMAL_COMMA", F.col("amount").contains(",")) == 0
    assert bad("MISSING_AMOUNT", F.col("amount").isNull()) == 0
    assert bad("ORPHAN_POLICY", F.col("policy_id").startswith("PX")) == 0


def test_insured_defects_on_a_synthetic_table(spark, small_cfg):
    """Insured table is small in tests: check its defects on 5 000 synthetic rows."""
    clean = spark.range(5_000).select(
        F.format_string("I%07d", "id").alias("insured_id"),
        F.lit("1980-02-29").alias("birth_date"),
        F.lit("F").alias("sex"),
        F.lit("N").alias("smoker"),
        F.lit("IDF").alias("region"),
    )
    dirty, manifest = inject_defects(clean, "insured", small_cfg)
    # Join on the ORIGINAL id: trim() undoes the WHITESPACE_ID damage
    rows = dirty.withColumn("row_id", F.trim("insured_id")).join(manifest, "row_id")
    expected = {
        "WHITESPACE_ID": F.col("insured_id") == F.concat(F.lit("  "), "row_id", F.lit(" ")),
        "MISSING_BIRTH_DATE": F.col("birth_date").isNull(),
        "DATE_FORMAT_DMY": F.col("birth_date") == "29/02/1980",
        "MISSING_SEX": F.col("sex").isNull(),
        "INVALID_SEX": F.col("sex") == "X",
        "LOWERCASE_SEX": F.col("sex") == "f",
    }
    for defect, condition in expected.items():
        hits = rows.filter(F.col("defect_type") == defect)
        assert hits.count() > 0, defect
        assert hits.filter(~condition).count() == 0, defect
