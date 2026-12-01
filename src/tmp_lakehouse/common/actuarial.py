"""Actuarial helpers shared by the gold tables. Exact translations of the SAS code."""

from pyspark.sql import Column
from pyspark.sql import functions as F

# Labels of PROC FORMAT agebd (00_setup.sas)
AGE_BANDS = ("18-29", "30-39", "40-49", "50-59", "60-69", "70+")


def age_at(birth: Column, at: Column) -> Column:
    """Age in completed years ("années révolues") at date `at`. SAS macro %age.

    year difference, minus 1 if the birthday has not happened yet in the year of `at`.
    Not months_between()/12: it rounds differently around birthdays and 29 February,
    and the goal is to reproduce SAS exactly.
    """
    birthday_not_yet = (F.month(at) < F.month(birth)) | (
        (F.month(at) == F.month(birth)) & (F.dayofmonth(at) < F.dayofmonth(birth))
    )
    return F.year(at) - F.year(birth) - birthday_not_yet.cast("int")


def age_band(age: Column) -> Column:
    """Age band label (SAS: put(age, agebd.)). `low - 29` means ANY age <= 29.

    The last band is an explicit `age >= 70` rather than otherwise(): a missing age
    must stay missing, not silently become "70+".
    """
    return (
        F.when(age <= 29, "18-29")
        .when(age <= 39, "30-39")
        .when(age <= 49, "40-49")
        .when(age <= 59, "50-59")
        .when(age <= 69, "60-69")
        .when(age >= 70, "70+")
    )
