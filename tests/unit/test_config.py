from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from duckbridge.cli import main
from duckbridge.config import ConfigError, load_config


@pytest.mark.parametrize(
    ("old", "new", "diagnostic"),
    [
        ("version: 1", "version: 2", "schema invalid"),
        ("version: 1", "version: true", "schema invalid"),
        ("version: 1", "version: 1\nversion: 1", "unique strings"),
        ("batch_size: 16", "batch_size: '16'", "schema invalid"),
        ("batch_size: 16", "batch_size: 16\n    unexpected: private-canary", "schema invalid"),
        ("id: raw_products", "id: raw_orders", "duplicate dataset ID"),
        (
            "table: products\n    extract:",
            "table: orders\n    extract:",
            "duplicate dataset target",
        ),
        ("depends_on: [silver_order_items]", "depends_on: [missing]", "missing dependency"),
        ("depends_on: [silver_order_items]", "depends_on: [gold_customer_sales]", "cycle"),
        ("sql: sql/customer_sales.sql", "sql: ../outside.sql", "within the config directory"),
        ('"DECIMAL(10,2)"', '"DECIMAL(39,2)"', "unsupported column type"),
        ("target: net_amount", "target: ORDER_ID", "duplicate target column"),
        ("minimum: 1", "minimum: 1, maximum: 0", "invalid quality rule"),
    ],
)
def test_reject_invalid_metadata(example: Path, old: str, new: str, diagnostic: str) -> None:
    example.write_text(example.read_text().replace(old, new, 1))
    with pytest.raises(ConfigError, match=diagnostic) as exc:
        load_config(example)
    assert "private-canary" not in str(exc.value)


def test_deterministic_dependency_order(example: Path) -> None:
    original = load_config(example)
    config = yaml.safe_load(example.read_text())
    config["datasets"].reverse()
    example.write_text(yaml.safe_dump(config))
    reversed_plan = load_config(example)
    assert (
        original.order
        == reversed_plan.order
        == (
            "raw_customers",
            "raw_order_items",
            "raw_orders",
            "raw_products",
            "silver_order_items",
            "gold_customer_sales",
        )
    )
    assert original.sql_digest == reversed_plan.sql_digest


def test_cycle_rejected_before_workspace_or_postgres(example: Path) -> None:
    config = yaml.safe_load(example.read_text())
    config["datasets"][-1]["depends_on"] = ["silver_order_items"]
    config["datasets"][-2]["depends_on"].append("gold_customer_sales")
    example.write_text(yaml.safe_dump(config))
    with patch("duckbridge.extract.psycopg.connect") as connection:
        assert main(["--config", str(example), "run"]) == 2
        connection.assert_not_called()
    assert not (example.parent / "state").exists()


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM silver.order_items",
        "SELECT * FROM silver_order_items; DROP TABLE gold.customer_sales",
        "SELECT * FROM read_csv('/tmp/private-canary.csv')",
        'SELECT * FROM "silver_order_items AS extra"',
    ],
)
def test_reject_sql_outside_declared_bindings(example: Path, sql: str) -> None:
    (example.parent / "sql" / "customer_sales.sql").write_text(sql)
    with pytest.raises(ConfigError):
        load_config(example)


@pytest.mark.parametrize(
    ("changes", "match"),
    [
        ({"load_type": "INCREMENTAL"}, "invalid change strategy"),
        ({"strategy": "STATIC_MUTABLE"}, "invalid change strategy"),
        ({"count_mode": "EXACT"}, "choose count_mode or exact_count"),
        ({"engine": "postgres_query"}, "requires a remote_sql"),
        ({"engine": "attach"}, "requires a pinned postgres_extension"),
    ],
)
def test_extraction_policy_rejects_unsupported_configurations(
    example: Path, changes: dict, match: str
) -> None:
    config = yaml.safe_load(example.read_text())
    config["datasets"][0]["extract"].update(changes)
    example.write_text(yaml.safe_dump(config))
    with pytest.raises(ConfigError, match=match):
        load_config(example)


def test_native_exact_rejects_multiple_connections(example: Path) -> None:
    config = yaml.safe_load(example.read_text())
    config["postgres_extension"] = {"path": "extension.bin", "sha256": "1" * 64}
    config["workspace"]["connection_limit"] = 2
    config["sources"][0]["connection_limit"] = 2
    config["datasets"][0]["extract"]["engine"] = "attach"
    example.write_text(yaml.safe_dump(config))
    with pytest.raises(ConfigError, match="EXACT native extraction requires one"):
        load_config(example)
