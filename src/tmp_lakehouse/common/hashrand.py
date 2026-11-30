"""Reproducible randomness for Spark DataFrames ("counter-based" random numbers).

Problem: F.rand(seed) is only reproducible if partitioning and row order are identical.
After a join or a shuffle, rows can arrive in a different order from one run to the
next, so F.rand gives them different numbers and the generated data changes.

Solution: derive each random number from a HASH of (seed, salt, row identifiers).
The value depends only on WHAT the row is, never on WHERE it sits, so it is identical
whatever the partitioning, the number of cores or the execution plan.
Same idea as counter-based generators (Philox, Threefry) used in parallel simulation.

  seed  -> changes the whole dataset
  salt  -> one independent stream per purpose ("sex", "death", ...): without it,
           every draw for a row would return the same number
"""

import math
from collections.abc import Sequence
from typing import Any

from pyspark.sql import Column
from pyspark.sql import functions as F

_TWO_53 = 2**53  # a double has a 53-bit mantissa: every integer below 2^53 is exact


def uniform(seed: int, salt: str, *keys: str | Column) -> Column:
    """Uniform number in [0, 1), deterministic for a given (seed, salt, keys)."""
    hashed = F.xxhash64(F.lit(seed), F.lit(salt), *keys)  # signed 64-bit integer
    return F.pmod(hashed, F.lit(_TWO_53)).cast("double") / F.lit(float(_TWO_53))


def normal(seed: int, salt: str, *keys: str | Column) -> Column:
    """Standard normal N(0, 1) via the Box-Muller transform of two uniforms."""
    u1 = 1.0 - uniform(seed, f"{salt}#1", *keys)  # in (0, 1]: log(0) is impossible
    u2 = uniform(seed, f"{salt}#2", *keys)
    return F.sqrt(-2.0 * F.log(u1)) * F.cos(2.0 * math.pi * u2)


def categorical(u: Column, options: Sequence[tuple[Any, float]]) -> Column:
    """Map a uniform u to a value, with probabilities proportional to the weights.

    categorical(u, [("M", 0.5), ("Q", 0.2), ("A", 0.3)]) ->
      CASE WHEN u < 0.5 THEN 'M' WHEN u < 0.7 THEN 'Q' ELSE 'A' END
    """
    total = sum(weight for _, weight in options)
    expr = None
    cumulative = 0.0
    for value, weight in options[:-1]:
        cumulative += weight / total
        expr = (F.when if expr is None else expr.when)(u < cumulative, F.lit(value))
    last = F.lit(options[-1][0])
    return last if expr is None else expr.otherwise(last)


def randint(u: Column, low: int, high: int) -> Column:
    """Integer uniformly drawn in [low, high] (both included) from a uniform u."""
    return (F.lit(low) + F.floor(u * (high - low + 1))).cast("int")
