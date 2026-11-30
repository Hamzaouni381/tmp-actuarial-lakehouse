"""Hash-based randomness: reproducible whatever the partitioning."""

from chispa import assert_df_equality
from pyspark.sql import functions as F

from tmp_lakehouse.common.hashrand import categorical, normal, randint, uniform

N = 20_000


def test_uniform_does_not_depend_on_partitioning(spark):
    base = spark.range(2_000)
    one = base.repartition(1).withColumn("u", uniform(42, "x", "id"))
    many = base.repartition(8).withColumn("u", uniform(42, "x", "id"))
    assert_df_equality(one, many, ignore_row_order=True)


def test_rand_does_depend_on_partitioning(spark):
    """Counter-example: F.rand(seed) gives other numbers when partitioning changes."""
    base = spark.range(2_000)
    one = base.repartition(1).withColumn("u", F.rand(42))
    many = base.repartition(8).withColumn("u", F.rand(42))
    changed = one.join(many.withColumnRenamed("u", "u2"), "id").filter("u <> u2").count()
    assert changed > 0


def test_uniform_range_and_mean(spark):
    stats = (
        spark.range(N)
        .select(uniform(1, "x", "id").alias("u"))
        .agg(F.min("u").alias("lo"), F.max("u").alias("hi"), F.avg("u").alias("mean"))
        .first()
    )
    assert 0.0 <= stats.lo and stats.hi < 1.0
    assert abs(stats.mean - 0.5) < 0.02


def test_seed_and_salt_change_the_stream(spark):
    df = spark.range(1_000).select(
        uniform(1, "a", "id").alias("base"),
        uniform(2, "a", "id").alias("other_seed"),
        uniform(1, "b", "id").alias("other_salt"),
    )
    assert df.filter("base = other_seed").count() == 0
    assert df.filter("base = other_salt").count() == 0


def test_normal_moments(spark):
    stats = (
        spark.range(N)
        .select(normal(3, "z", "id").alias("z"))
        .agg(F.avg("z").alias("mean"), F.stddev("z").alias("std"))
        .first()
    )
    assert abs(stats.mean) < 0.05
    assert abs(stats.std - 1.0) < 0.05


def test_categorical_proportions(spark):
    options = [("a", 0.5), ("b", 0.2), ("c", 0.3)]
    shares = {
        r["v"]: r["count"] / N
        for r in spark.range(N)
        .select(categorical(uniform(4, "c", "id"), options).alias("v"))
        .groupBy("v")
        .count()
        .collect()
    }
    for value, weight in options:
        assert abs(shares[value] - weight) < 0.02


def test_randint_bounds_are_inclusive(spark):
    stats = (
        spark.range(N)
        .select(randint(uniform(5, "dice", "id"), 1, 6).alias("d"))
        .agg(F.min("d").alias("lo"), F.max("d").alias("hi"), F.countDistinct("d").alias("n"))
        .first()
    )
    assert (stats.lo, stats.hi, stats.n) == (1, 6, 6)
