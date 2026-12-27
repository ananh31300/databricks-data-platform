"""Unit tests for data_platform_ingestion."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from data_platform_ingestion.config import (
    build_jdbc_url,
    load_domain_config,
    resolve_credentials,
)
from data_platform_ingestion.entry_point import main
from data_platform_ingestion.mock_reader import generate_mock_rows
from data_platform_ingestion.runner import gen_date_range

REPO_ROOT = Path(__file__).resolve().parent.parent
SUPERSTORE_CFG = REPO_ROOT / "configs" / "ingestion" / "superstore.json"
OLIST_CFG = REPO_ROOT / "configs" / "ingestion" / "olist.json"


def test_load_superstore_config() -> None:
    cfg = load_domain_config(SUPERSTORE_CFG)
    assert cfg.domain == "superstore"
    assert cfg.database == "superstore"
    assert cfg.driver == "org.postgresql.Driver"
    assert set(cfg.tables.keys()) == {
        "branches",
        "categories",
        "customers",
        "orders",
        "order_details",
    }
    for tbl in cfg.tables.values():
        assert tbl.query is not None
        assert tbl.target_table.startswith("superstore_")
        assert tbl.jdbc_options.get("fetchsize") == "10000"
    assert cfg.tables["orders"].mode == "merge"
    assert cfg.tables["order_details"].mode == "merge"
    assert cfg.tables["orders"].enable_cdf is True
    assert cfg.tables["branches"].mode == "overwrite"


def test_load_olist_config() -> None:
    cfg = load_domain_config(OLIST_CFG)
    assert cfg.domain == "olist"
    assert cfg.database == "demo"
    assert set(cfg.tables.keys()) == {
        "customers",
        "geolocation",
        "order_items",
        "order_payments",
        "order_reviews",
        "orders",
        "product_category_name_translation",
        "products",
        "sellers",
    }
    for tbl in cfg.tables.values():
        assert tbl.source_table is not None
        assert tbl.source_table.startswith("public.")
        assert tbl.target_table.startswith("olist_")


def test_build_jdbc_url() -> None:
    assert (
        build_jdbc_url("pg.internal", 5432, "superstore")
        == "jdbc:postgresql://pg.internal:5432/superstore"
    )
    with pytest.raises(ValueError):
        build_jdbc_url("", 5432, "superstore")


def test_gen_date_range() -> None:
    assert gen_date_range("2026-01-01", "2026-01-03") == [
        "2026-01-01",
        "2026-01-02",
        "2026-01-03",
    ]
    assert gen_date_range("2026-01-01", "2026-01-05", step=2) == [
        "2026-01-01",
        "2026-01-03",
        "2026-01-05",
    ]
    with pytest.raises(ValueError):
        gen_date_range("2026-01-05", "2026-01-01")
    with pytest.raises(ValueError):
        gen_date_range("2026-01-01", "2026-01-05", step=0)


def test_resolve_credentials_env_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PG_USER", "local_user")
    monkeypatch.setenv("PG_PASSWORD", "local_pass")
    user, password = resolve_credentials(
        spark=None,
        secret_scope="data-platform-postgres",
        user_key="jdbc_user",
        password_key="jdbc_password",
    )
    assert (user, password) == ("local_user", "local_pass")


def test_resolve_credentials_missing_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PG_USER", raising=False)
    monkeypatch.delenv("PG_PASSWORD", raising=False)
    with pytest.raises(RuntimeError, match="Unable to resolve PostgreSQL credentials"):
        resolve_credentials(
            spark=None,
            secret_scope="missing-scope",
            user_key="jdbc_user",
            password_key="jdbc_password",
        )


def test_entry_point_dry_run_single_table(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(
        [
            "--config",
            str(SUPERSTORE_CFG),
            "--table",
            "orders",
            "--catalog",
            "dev_data_platform",
            "--schema",
            "bronze",
            "--postgres-host",
            "pg.dev.internal",
            "--run-date",
            "2026-12-26",
            "--dry-run",
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    assert "[DRY-RUN]" in out
    assert "jdbc:postgresql://pg.dev.internal:5432/superstore" in out
    assert "dev_data_platform.bronze.superstore_orders" in out


def test_entry_point_dry_run_all_olist_tables(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["--config", str(OLIST_CFG), "--dry-run"])
    assert code == 0
    lines = [line for line in capsys.readouterr().out.splitlines() if "[DRY-RUN]" in line]
    assert len(lines) == 9


def test_validation_missing_source_and_query(tmp_path: Path) -> None:
    bad_cfg = tmp_path / "bad_missing_source.json"
    bad_cfg.write_text(
        json.dumps(
            {
                "domain": "bad",
                "database": "db",
                "tables": {"t1": {"target_table": "bronze_t1", "mode": "overwrite"}},
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="either 'source_table' or 'query'"):
        load_domain_config(bad_cfg)


def test_validation_invalid_write_mode(tmp_path: Path) -> None:
    bad_cfg = tmp_path / "bad_mode.json"
    bad_cfg.write_text(
        json.dumps(
            {
                "domain": "bad",
                "database": "db",
                "tables": {
                    "t1": {
                        "target_table": "bronze_t1",
                        "source_table": "public.t1",
                        "mode": "truncate_load",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="invalid mode"):
        load_domain_config(bad_cfg)


def test_validation_merge_requires_primary_keys(tmp_path: Path) -> None:
    bad_cfg = tmp_path / "bad_merge.json"
    bad_cfg.write_text(
        json.dumps(
            {
                "domain": "bad",
                "database": "db",
                "tables": {
                    "t1": {
                        "target_table": "bronze_t1",
                        "source_table": "public.t1",
                        "mode": "merge",
                        "primary_keys": [],
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="primary_keys"):
        load_domain_config(bad_cfg)


def test_mock_rows_cover_all_superstore_and_olist_tables() -> None:
    for cfg_path in (SUPERSTORE_CFG, OLIST_CFG):
        cfg = load_domain_config(cfg_path)
        for table_name in cfg.tables:
            rows, columns = generate_mock_rows(cfg.domain, table_name, "2026-12-26")
            assert len(rows) > 0, f"No mock rows generated for {cfg.domain}.{table_name}"
            assert len(columns) > 0
            assert all(len(row) == len(columns) for row in rows)


def test_entry_point_dry_run_mock_mode(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(
        [
            "--config",
            str(SUPERSTORE_CFG),
            "--table",
            "orders",
            "--source-mode",
            "mock",
            "--dry-run",
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    assert "source_mode=mock" in out
    assert "mock://superstore/orders" in out


def test_validation_rejects_both_partition_and_cluster(tmp_path: Path) -> None:
    bad_cfg = tmp_path / "bad_cluster_partition.json"
    bad_cfg.write_text(
        json.dumps(
            {
                "domain": "bad",
                "database": "db",
                "tables": {
                    "t1": {
                        "target_table": "bronze_t1",
                        "source_table": "public.t1",
                        "mode": "overwrite",
                        "partition_by": ["dt"],
                        "cluster_by": ["id"],
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="cannot define both 'partition_by' and 'cluster_by'"):
        load_domain_config(bad_cfg)
