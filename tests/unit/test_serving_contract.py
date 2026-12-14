import pytest

from duckbridge.serving_contract import compatible, digest, pg_type
from duckbridge.storage import RunError


def test_only_nullable_suffixes_extend_a_served_contract() -> None:
    original = (("id", "INTEGER", False), ("label", "VARCHAR", True))
    extension = (*original, ("amount", "DECIMAL(38,10)", True))
    assert compatible(original, original)
    assert compatible(original, extension)
    assert digest(original) != digest(extension)
    assert not compatible(original, original[:1])
    assert not compatible(original, original[::-1])
    assert not compatible(original, (("id_new", "INTEGER", False), original[1]))
    assert not compatible(original, (("id", "BIGINT", False), original[1]))
    assert not compatible(original, (("id", "INTEGER", True), original[1]))
    assert not compatible(original, (*original, ("amount", "DECIMAL(38,10)", False)))


def test_postgres_type_mapping_fails_closed() -> None:
    assert pg_type("DECIMAL(38,10)") == "numeric(38,10)"
    assert pg_type("TIMESTAMP WITH TIME ZONE") == "timestamp with time zone"
    with pytest.raises(RunError, match="serving_unsupported_type"):
        pg_type("BIGINT[]")
