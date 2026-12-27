"""CLI entrypoint for Databricks Serverless python_wheel_task (`ingest`)."""

from __future__ import annotations

import argparse
from typing import Sequence

from data_platform_ingestion.config import load_domain_config
from data_platform_ingestion.runner import IngestionRunner


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ingest",
        description="Ingest PostgreSQL tables into Unity Catalog Bronze Delta tables.",
    )
    parser.add_argument(
        "--config",
        required=True,
        help="Path to domain ingestion JSON config (e.g., configs/ingestion/superstore.json).",
    )
    parser.add_argument(
        "--table",
        default=None,
        help="Single table key to ingest. If omitted, all tables in the domain config run.",
    )
    parser.add_argument(
        "--catalog",
        default="dev_data_platform",
        help="Target Unity Catalog name.",
    )
    parser.add_argument(
        "--schema",
        default="bronze",
        help="Target Unity Catalog schema name.",
    )
    parser.add_argument(
        "--postgres-host",
        default="postgres.example.internal",
        help="PostgreSQL server hostname.",
    )
    parser.add_argument(
        "--postgres-port",
        default="5432",
        help="PostgreSQL server port.",
    )
    parser.add_argument(
        "--secret-scope",
        default=None,
        help="Databricks Secret Scope containing PostgreSQL credentials.",
    )
    parser.add_argument(
        "--user-key",
        default="jdbc_user",
        help="Secret key name for PostgreSQL username.",
    )
    parser.add_argument(
        "--password-key",
        default="jdbc_password",
        help="Secret key name for PostgreSQL password.",
    )
    parser.add_argument(
        "--run-date",
        default=None,
        help="Logical run date in YYYY-MM-DD format (defaults to yesterday UTC).",
    )
    parser.add_argument(
        "--source-mode",
        default="jdbc",
        choices=["jdbc", "mock"],
        help="Data source mode: 'jdbc' for PostgreSQL or 'mock' for synthetic data.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate config and print resolved JDBC URL and UC target without Spark.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    domain_config = load_domain_config(args.config)
    runner = IngestionRunner(
        domain_config=domain_config,
        catalog=args.catalog,
        schema=args.schema,
        postgres_host=args.postgres_host,
        postgres_port=args.postgres_port,
        secret_scope=args.secret_scope,
        user_key=args.user_key,
        password_key=args.password_key,
        run_date=args.run_date,
        dry_run=args.dry_run,
        source_mode=args.source_mode,
    )
    runner.run(table_name=args.table)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
