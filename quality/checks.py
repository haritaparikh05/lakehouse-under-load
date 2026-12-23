"""
Step 10: lightweight data-quality checks for the bid tables.

No external framework (e.g. Great Expectations) -- a handful of plain
Spark DataFrame checks is enough for this project's scope, and keeps the
dependency list as small as the rest of the project has kept it.

Each check function takes a DataFrame and returns a result dict with a
pass/fail verdict, a violation count, and a small sample of the actual
violating rows, so a failure is diagnosable from the result alone rather
than just a number.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

SAMPLE_SIZE = 5


def check_not_null(df: DataFrame, columns: list) -> dict:
    """Every row must have a non-null value in each of the given columns."""
    violations_by_column = {}
    samples = []
    for column in columns:
        null_df = df.filter(F.col(column).isNull())
        count = null_df.count()
        if count > 0:
            violations_by_column[column] = count
            samples.extend(row.asDict() for row in null_df.limit(SAMPLE_SIZE).collect())
    total_violations = sum(violations_by_column.values())
    return {
        "check": "not_null",
        "columns": columns,
        "passed": total_violations == 0,
        "violation_count": total_violations,
        "violations_by_column": violations_by_column,
        "sample_violations": samples[:SAMPLE_SIZE],
    }


def check_positive(df: DataFrame, column: str) -> dict:
    """Every row's value in the given column must be a positive number."""
    bad_df = df.filter(F.col(column).isNull() | (F.col(column) <= 0))
    count = bad_df.count()
    return {
        "check": "positive",
        "column": column,
        "passed": count == 0,
        "violation_count": count,
        "sample_violations": [row.asDict() for row in bad_df.limit(SAMPLE_SIZE).collect()],
    }


def check_unique(df: DataFrame, key_columns: list) -> dict:
    """No two rows may share the same combination of the given columns."""
    grouped = df.groupBy(*key_columns).count().filter(F.col("count") > 1)
    duplicate_key_count = grouped.count()
    total_duplicate_rows = grouped.agg(F.sum("count")).collect()[0][0] or 0
    return {
        "check": "unique",
        "key_columns": key_columns,
        "passed": duplicate_key_count == 0,
        "violation_count": int(total_duplicate_rows),
        "duplicate_key_count": duplicate_key_count,
        "sample_violations": [row.asDict() for row in grouped.limit(SAMPLE_SIZE).collect()],
    }
