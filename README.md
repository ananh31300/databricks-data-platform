# Databricks Data Platform (Hybrid Asset Bundle)

Databricks Asset Bundle (DAB) triển khai theo kiến trúc **Hybrid (Unity Catalog + Serverless Compute)**, tương ứng với repo on-prem [native-data-platform](../native-data-platform).

## Kiến trúc Hybrid

```text
[Lakeflow Job (Serverless)]
   ├── Task 1: ingest_<domain>_tables (for_each_task, shared Serverless env)
   │           Postgres JDBC ──▶ Unity Catalog Managed Delta ({catalog}.bronze.*)
   │           (data_platform_ingestion wheel + Databricks Secrets)
   │
   └── Task 2: run_<domain>_dlt (Triggered Lakeflow Declarative Pipeline / DLT)
               Bronze (batch read) ──▶ Silver (Materialized Views + DQ Expectations)
                                   ──▶ Gold   (SQL Materialized Views)
```

- **Ingestion**: Giữ pattern config-driven JSON (`configs/ingestion/*.json`), chạy song song nhiều bảng trên cùng một Serverless environment thông qua `for_each_task` — loại bỏ chi phí bật/tắt nhiều cluster lẻ và bỏ hoàn toàn phụ thuộc `minio` / `neutronx`.
- **Transformation**: DLT chạy ở chế độ **Triggered** (`serverless: true`, `continuous: false`) — tự động xử lý dependency DAG giữa Silver/Gold và tắt compute ngay khi hoàn tất.
- **Lý do dùng Materialized Views (`spark.read.table`) cho Silver**: Các bảng Bronze hiện được nạp từ Postgres JDBC ở chế độ `overwrite`, nên đọc batch trong DLT tránh lỗi non-append commit của Streaming Table.

## Mapping từ `native-data-platform`

| `native-data-platform` (On-prem) | `databricks-data-platform` (DAB) |
| --- | --- |
| `Jenkinsfile` + `mc cp` + Airflow DB | `databricks bundle validate` / `deploy` |
| `src/core/` + `src.zip` + `neutronx` | `src/data_platform_ingestion/` (Python wheel artifact) |
| `config/job/migrate_postgres_superstore_*.json` | `configs/ingestion/superstore.json` (5 bảng) |
| `config/job/source2bronze_*.json` | `configs/ingestion/olist.json` (9 bảng) |
| `config/workflow/*.json` (Airflow DAGs) | `resources/jobs/*.yml` + `resources/pipelines/*.yml` |
| `spark-dev-delta.json` + Hive Metastore + `s3a://` | Unity Catalog Managed Tables (`resources/schemas.yml`) |
| Plaintext DB creds trong JSON | Databricks Secret Scope (`data-platform-postgres`) |
| `silver2golden_top_user.{py,sql}` | `src/pipelines/superstore/gold_superstore.sql` & `src/pipelines/olist/gold_olist.sql` |

## Yêu cầu chuẩn bị

1. Cài **Databricks CLI** (>= 0.230) và xác thực workspace:
   ```bash
   databricks auth login --host https://<your-workspace>.databricks.com
   ```
2. Tạo sẵn Unity Catalog (`dev_data_platform`, `stg_data_platform`, `prod_data_platform`). Các schema `bronze`, `silver`, `gold` sẽ được bundle tự tạo qua `resources/schemas.yml`.
3. Tạo Databricks Secret Scope lưu thông tin kết nối PostgreSQL:
   ```bash
   databricks secrets create-scope data-platform-postgres
   databricks secrets put-secret data-platform-postgres jdbc_user --string-value "<pg-user>"
   databricks secrets put-secret data-platform-postgres jdbc_password --string-value "<pg-password>"
   ```
4. Cập nhật `postgres_host` (qua `--var postgres_host=...` hoặc trong `databricks.yml`).

## Cấu trúc thư mục

```text
databricks-data-platform/
├── databricks.yml                 # Bundle config, wheel artifact, variables, targets
├── pyproject.toml                 # Packaging cho data_platform_ingestion wheel
├── configs/ingestion/
│   ├── superstore.json            # 5 bảng Superstore (database: superstore)
│   └── olist.json                 # 9 bảng Olist (database: demo)
├── src/
│   ├── data_platform_ingestion/   # Core JDBC -> UC Delta engine
│   └── pipelines/
│       ├── superstore/            # silver_superstore.py + gold_superstore.sql
│       └── olist/                 # silver_olist.py + gold_olist.sql
├── resources/
│   ├── schemas.yml                # Unity Catalog schemas (bronze, silver, gold)
│   ├── pipelines/                 # Serverless Triggered DLT definitions
│   └── jobs/                      # E2E Lakeflow Jobs (for_each ingest -> DLT)
└── tests/                         # Unit tests & bundle validation tests
```

## Lệnh triển khai & chạy

```bash
# Kiểm tra cấu hình bundle
databricks bundle validate -t dev

# Build wheel và deploy lên target dev / staging / prod
databricks bundle deploy -t dev

# Chạy E2E job
databricks bundle run superstore_e2e_job -t dev
databricks bundle run olist_e2e_job -t dev

# Override biến khi deploy
databricks bundle deploy -t prod --var="postgres_host=pg.prod.internal"
```

> **Lưu ý về cache của Serverless Environment**: Databricks Serverless cache dependency theo tên file `.whl`. Khi sửa code trong `src/data_platform_ingestion/`, hãy tăng version đồng thời ở `pyproject.toml` (`version`) và `databricks.yml` (`variables.wheel_version`) để Serverless luôn lấy bản wheel mới nhất.

## Kiểm thử & chạy local (không cần workspace)

```bash
# Build wheel
uv build --wheel

# Chạy toàn bộ unit tests & bundle consistency tests
uv run --with pytest --with pyyaml pytest -v

# Chạy thử CLI ingestion ở chế độ dry-run
uv run --with . ingest --config configs/ingestion/superstore.json --table orders --dry-run
```
