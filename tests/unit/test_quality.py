import duckdb
import pytest

from duckbridge.config import Rule
from duckbridge.runner import violations
from duckbridge.storage import RunError


def test_null_and_compound_key_counts() -> None:
    with duckdb.connect(config={"threads": "1"}) as db:
        db.execute("CREATE TEMP TABLE stage (a INTEGER, b INTEGER)")
        db.execute("INSERT INTO stage VALUES (1, 1), (1, 2), (1, 2), (2, NULL)")
        not_null = Rule(id="required", kind="not_null", columns=["a", "b"])
        key = Rule(id="compound", kind="unique", columns=["a", "b"])
        assert violations(db, "stage", not_null, 4, None) == (False, 1)
        assert violations(db, "stage", key, 4, None) == (False, 1)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT NULL FROM candidate",
        "SELECT -1 FROM candidate",
        "SELECT '0' FROM candidate",
        "SELECT 0, 0 FROM candidate",
        "SELECT 0 FROM candidate WHERE false",
        "SELECT 0 FROM candidate UNION ALL SELECT 0 FROM candidate",
    ],
)
def test_sql_assertion_requires_a_single_nonnegative_integer(query: str) -> None:
    with duckdb.connect(config={"threads": "1"}) as db:
        db.execute("CREATE TEMP TABLE stage AS SELECT 1 AS value")
        rule = Rule(id="custom", kind="sql", sql="check.sql")
        with pytest.raises(RunError, match="invalid_quality_result"):
            violations(db, "stage", rule, 1, query)
