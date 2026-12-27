# Databricks Data Platform — Tài Liệu Hướng Dẫn & Đồ Thị Pipeline

Dự án **Databricks Asset Bundle (DAB)** chạy hoàn toàn trên **Serverless Compute + Unity Catalog** (tương thích 100% với **Databricks Free Edition**), được thiết kế như một bộ thực hành đầy đủ các mẫu kiến trúc Data Engineering phổ biến nhất trong thực tế:

- **Batch Ingestion (Config-driven JSON):** hỗ trợ cả **PostgreSQL JDBC** (`staging`/`prod`) và **Mock Data Generator** (`dev`) với `overwrite` + `MERGE INTO` + **Liquid Clustering** + **Change Data Feed (CDF)**.
- **Lakeflow Declarative Pipelines (DLT):** Materialized Views, Data Quality Expectations (`@dlt.expect`, `@dlt.expect_or_drop`) và **Auto CDC (`dlt.apply_changes` — SCD Type 1 & SCD Type 2)**.
- **Auto Loader (`cloudFiles`) + Unity Catalog Volume:** nạp file JSON tự động, **Schema Evolution (`addNewColumns`)**, bắt lỗi định dạng (`_rescued_data`) và **Quarantine Pattern**.
- **Job-Only ETL (không dùng DLT):** đối chứng trực tiếp về code, tốc độ chạy và kiến trúc giữa PySpark Job thuần và DLT.
- **AI/BI Dashboard (Lakeview)**, **Job Health & Failure Alerts**, **Pure-Python Unit Tests** và **GitHub Actions CI/CD**.

---

## 1. Đồ Thị Kiến Trúc Tổng Quan Toàn Hệ Thống

```mermaid
flowchart LR
    subgraph SRC["1. Nguồn Dữ Liệu (Sources)"]
        PG["PostgreSQL / MockReader\n(Superstore 5 bảng, Olist 9 bảng)"]
        VOL["UC Managed Volume\n(/Volumes/.../raw_events/*.json)"]
    end

    subgraph JOBS["2. Điều Phối (Lakeflow Jobs - Serverless)"]
        J1["superstore_e2e_job\n(for_each ingest -> DLT)"]
        J2["olist_e2e_job\n(for_each ingest -> DLT)"]
        J3["events_autoloader_job\n(generate-events -> DLT)"]
        J4["superstore_job_only_etl\n(Silver -> Gold thuần PySpark)"]
    end

    subgraph BRONZE["3. Tầng Bronze (Unity Catalog)"]
        B1["superstore_* (5 Delta tables)\nFact: MERGE + CDF + Liquid Clustering"]
        B2["olist_* (9 Delta tables)\nFact: MERGE + CDF + Liquid Clustering"]
        B3["bronze_web_events\n(Auto Loader Streaming Table)"]
    end

    subgraph SILVER["4. Tầng Silver (Cleaned / CDC / Quarantine)"]
        S1["silver_superstore_*\n(MVs + Auto CDC SCD1 & SCD2)"]
        S2["silver_olist_*\n(MVs + Auto CDC SCD1 & SCD2)"]
        S3["silver_web_events_valid\n(Clean Streaming Table)"]
        S4["silver_web_events_quarantine\n(Dirty rows + quarantine_reason)"]
        S5["job_only_superstore_orders\n(Delta Managed Table)"]
    end

    subgraph GOLD["5. Tầng Gold & BI"]
        G1["gold_superstore_* (3 MVs)"]
        G2["gold_olist_* (2 MVs)"]
        G3["gold_web_events_hourly (MV)"]
        G4["job_only_superstore_region_summary"]
        DASH["AI/BI Lakeview Dashboard\nData Platform Overview"]
    end

    PG --> J1 --> B1 --> S1 --> G1 --> DASH
    PG --> J2 --> B2 --> S2 --> G2 --> DASH
    J3 --> VOL --> B3
    B3 --> S3 --> G3 --> DASH
    B3 --> S4
    B1 --> J4 --> S5 --> G4
```

---

## 2. Đồ Thị Chi Tiết Từng Luồng Pipeline

### 2.1. Luồng Superstore & Olist E2E (Job + DLT + Auto CDC SCD1/SCD2)

```mermaid
flowchart TD
    START["Job Trigger\n(Schedule / Manual)"] --> T1["Task 1: for_each_task\n(concurrency: 5, retry: 2)"]
    T1 --> WHEEL["Wheel: data_platform_ingestion\nentry_point: ingest"]
    WHEEL --> MODE{"--source-mode"}
    MODE -- "mock (dev)" --> MOCK["MockReader\n(Dữ liệu giả lập nhất quán FK)"]
    MODE -- "jdbc (staging/prod)" --> JDBC["JDBCReader\n(Postgres + fetchsize=10000)"]
    MOCK --> WRITE["UCDeltaWriter\nDim: overwrite | Fact: dedup + MERGE\n+ Liquid Clustering + CDF"]
    JDBC --> WRITE

    WRITE --> BR_DIM["Bronze Dimension Tables\n(branches, categories, customers, ...)"]
    WRITE --> BR_FACT["Bronze Fact Tables (CDF Enabled)\n(orders, order_details, order_items, ...)"]

    BR_DIM --> T2["Task 2: DLT Pipeline\n(Serverless, Triggered)"]
    BR_FACT --> T2

    T2 --> MV_S["Silver Materialized Views\n(DQ @dlt.expect_or_drop)"]
    T2 --> CDF_V["@dlt.view: cdc_*_orders_source\n(readStream readChangeFeed=true\nloại update_preimage)"]
    CDF_V --> SCD1["Streaming Table: silver_*_orders\n(Auto CDC SCD Type 1)"]
    CDF_V --> SCD2["Streaming Table: silver_*_orders_scd2\n(Auto CDC SCD Type 2: __START_AT / __END_AT)"]

    MV_S --> GOLD["Gold SQL Materialized Views\n(CLUSTER BY + Aggregations)"]
    SCD1 --> GOLD
```

### 2.2. Luồng Web Events (UC Volume + Auto Loader + Schema Evolution + Quarantine)

```mermaid
flowchart TD
    G["Task 1: generate_sample_events\n(entry_point: generate-events)"] --> F1["batch_01.json\n(25 dòng hợp lệ + 3 dòng lỗi cố ý:\nnull id, amount âm, sai kiểu số)"]
    G --> F2["batch_02.json\n(15 dòng + cột mới promo_code)"]

    F1 --> VOL["UC Volume\n/Volumes/.../bronze/raw_events"]
    F2 --> VOL

    VOL --> AL["Task 2: events_dlt\nAuto Loader (cloudFiles JSON)\nschemaEvolutionMode = addNewColumns\nrescuedDataColumn = _rescued_data"]
    AL --> BR["bronze_web_events\n(Streaming Table)"]

    BR --> CHK{"Kiểm tra Quality & Schema\n_rescued_data, null keys, amount >= 0"}
    CHK -- "Hợp lệ" --> VALID["silver_web_events_valid\n(Streaming Table, Liquid Clustering)"]
    CHK -- "Vi phạm" --> QUAR["silver_web_events_quarantine\n(Streaming Table + quarantine_reason)"]

    VALID --> GOLD_EV["gold_web_events_hourly\n(SQL Materialized View)"]
```

### 2.3. Luồng Superstore Job-Only ETL (Không dùng DLT — Đối chứng)

```mermaid
flowchart LR
    BR["Bronze Tables\nsuperstore_orders\nsuperstore_branches"] --> T1["Task 1: transform_silver_job_only\n(entry_point: run-job-etl --stage silver)"]
    T1 --> S["silver.job_only_superstore_orders\n(Delta Managed + CLUSTER BY)"]
    S --> T2["Task 2: aggregate_gold_job_only\n(entry_point: run-job-etl --stage gold)"]
    BR --> T2
    T2 --> G["gold.job_only_superstore_region_summary\n(Delta Managed + CLUSTER BY)"]
```

---

## 3. So Sánh 4 Luồng Trong Repo (Phục Vụ Học Tập)

| Job | Mục đích học tập chính | Công nghệ sử dụng | Thời gian chạy mẫu (`dev`) |
| --- | --- | --- | --- |
| `superstore_e2e_job` | Medallion chuẩn + Auto CDC (SCD1/SCD2) + Custom SQL JDBC | Job `for_each_task` + DLT (`silver_superstore.py` + `gold_superstore.sql`) | ~3m30s |
| `olist_e2e_job` | Multi-table ingestion (9 bảng) + Auto CDC (SCD1/SCD2) + Joins phức tạp | Job `for_each_task` + DLT (`silver_olist.py` + `gold_olist.sql`) | ~3m10s |
| `events_autoloader_job` | File-based ingestion + Schema Evolution + Quarantine Pattern | UC Volume + Auto Loader (`cloudFiles`) + DLT Streaming + Gold MV | ~1m50s |
| `superstore_job_only_etl` | So sánh Job thuần vs DLT (tốc độ, code PySpark thuần, chi phí) | 100% Lakeflow Job (`python_wheel_task`, không dùng `dlt`) | ~1m20s |

---

## 4. Cấu Trúc Thư Mục

```text
databricks-data-platform/
├── .github/workflows/ci.yml                 # CI/CD: pytest + build wheel + bundle validate
├── databricks.yml                           # Bundle config, variables, targets (dev/staging/prod)
├── pyproject.toml                           # Package metadata & CLI entry points (ingest, generate-events, run-job-etl)
├── configs/ingestion/
│   ├── superstore.json                      # 5 bảng Superstore (Dim: overwrite, Fact: merge + CDF + cluster_by)
│   └── olist.json                           # 9 bảng Olist (Dim: overwrite, Fact: merge + CDF + cluster_by)
├── resources/
│   ├── schemas.yml                          # UC schemas (bronze, silver, gold) + Managed Volume (raw_events)
│   ├── jobs/
│   │   ├── superstore_e2e_job.yml           # Superstore Ingestion -> DLT (+ retries, timeout, health & email alerts)
│   │   ├── olist_e2e_job.yml                # Olist Ingestion -> DLT (+ retries, timeout, health & email alerts)
│   │   ├── events_autoloader_job.yml        # Event generator -> Auto Loader & Quarantine DLT
│   │   └── superstore_job_only_etl.yml      # Pure PySpark Job-only ETL (Silver -> Gold)
│   ├── pipelines/
│   │   ├── superstore_dlt.yml               # Triggered Serverless DLT cho Superstore
│   │   ├── olist_dlt.yml                    # Triggered Serverless DLT cho Olist
│   │   └── events_dlt.yml                   # Triggered Serverless DLT cho Auto Loader & Quarantine
│   └── dashboards/
│       └── overview_dashboard.yml           # AI/BI Lakeview Dashboard resource
├── src/
│   ├── data_platform_ingestion/
│   │   ├── config.py                        # Load & validate JSON config, JDBC URL, Secrets
│   │   ├── readers.py                       # Spark JDBCReader (PostgreSQL)
│   │   ├── mock_reader.py                   # Deterministic synthetic data generator (Superstore & Olist)
│   │   ├── writers.py                       # UCDeltaWriter (overwrite/append/dedup merge + Liquid Clustering + CDF)
│   │   ├── runner.py                        # Orchestration + structured logging (rows, elapsed_s)
│   │   ├── entry_point.py                   # CLI `ingest`
│   │   ├── event_generator.py               # CLI `generate-events` (JSON batches + schema evolution + dirty rows)
│   │   ├── job_etl.py                       # CLI `run-job-etl` (Job-only Silver & Gold)
│   │   └── transforms.py                    # Pure-Python helpers (unit-testable không cần Spark)
│   ├── pipelines/
│   │   ├── superstore/                      # silver_superstore.py (Auto CDC) + gold_superstore.sql
│   │   ├── olist/                           # silver_olist.py (Auto CDC) + gold_olist.sql
│   │   └── events/                          # events_autoloader_quarantine.py + gold_events.sql
│   └── dashboards/
│       └── data_platform_overview.lvdash.json
└── tests/
    ├── test_bundle_structure.py             # Validate YAML, variables, pipelines, jobs, dashboard JSON
    ├── test_ingestion.py                    # Unit tests config, dry-run, mock generator, validations
    └── test_transforms.py                   # Unit tests pure transforms & quarantine rules
```

---

## 5. Hướng Dẫn Cài Đặt & Sử Dụng

### Bước 1: Cài công cụ cần thiết
- **Databricks CLI** (Windows):
  ```powershell
  winget install Databricks.DatabricksCLI
  ```
- **uv** (Python package/venv manager): đã dùng để build wheel và chạy `pytest`.

### Bước 2: Đăng nhập Databricks CLI
```powershell
databricks auth login --profile DEFAULT
```
Trình duyệt sẽ mở `login.databricks.com` để xác thực OAuth và lưu profile `DEFAULT` vào `%USERPROFILE%\.databrickscfg`. Kiểm tra lại bằng:
```powershell
databricks current-user me -p DEFAULT
```

### Bước 3: Kiểm thử local (không cần cluster)
```powershell
cd c:\workspace\databricks-practices\databricks-data-platform

# Chạy toàn bộ 23 unit tests & bundle consistency tests
uv run --extra dev pytest -v

# Chạy thử dry-run ingestion ở chế độ mock hoặc jdbc
uv run ingest --config configs/ingestion/superstore.json --table orders --source-mode mock --dry-run
```

### Bước 4: Validate & Deploy lên Databricks (`dev`)
Mặc định target `dev` dùng `catalog: workspace` và `source_mode: mock` (không cần PostgreSQL hay Secret Scope):
```powershell
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

### Bước 5: Chạy từng Job E2E
```powershell
# 1. Superstore (Mock/JDBC -> Bronze -> DLT Auto CDC SCD1/SCD2 -> Gold)
databricks bundle run -t dev superstore_e2e_job

# 2. Olist (Mock/JDBC -> Bronze -> DLT Auto CDC SCD1/SCD2 -> Gold)
databricks bundle run -t dev olist_e2e_job

# 3. Web Events (UC Volume -> Auto Loader + Schema Evolution + Quarantine -> Gold)
databricks bundle run -t dev events_autoloader_job

# 4. Superstore Job-Only ETL (chạy sau khi đã có bảng Bronze superstore_orders)
databricks bundle run -t dev superstore_job_only_etl
```

### Bước 6: Kiểm tra kết quả trên Databricks UI
1. **Catalog Explorer (`workspace`):**
   - `dev_<user>_bronze`: 14 bảng Delta + Volume `raw_events`.
   - `dev_<user>_silver`: các Materialized Views, 4 Streaming Tables Auto CDC (`silver_*_orders`, `silver_*_orders_scd2`), `bronze_web_events`, `silver_web_events_valid`, `silver_web_events_quarantine`, và `job_only_superstore_orders`.
   - `dev_<user>_gold`: 6 Gold Materialized Views + `job_only_superstore_region_summary`.
2. **Dashboards:** Mở **`[dev] Data Platform Overview`** để xem trực quan hoá 3 nguồn dữ liệu Gold.
3. **Pipelines (DLT UI):** Mở từng pipeline để xem đồ thị DAG trực quan, thống kê Data Quality Expectations (số dòng pass / dropped) và lịch sử CDC.

---

## 6. Chuyển Sang PostgreSQL Thật (`staging` / `prod`)

Khi kết nối PostgreSQL thật, bạn chỉ cần tạo Secret Scope và deploy với `source_mode=jdbc` (mặc định của `staging`/`prod`):

```powershell
databricks secrets create-scope data-platform-postgres
databricks secrets put-secret data-platform-postgres jdbc_user --string-value "<pg-user>"
databricks secrets put-secret data-platform-postgres jdbc_password --string-value "<pg-password>"

databricks bundle deploy -t prod `
  --var="postgres_host=pg.prod.internal" `
  --var="alert_email=data-ops@company.com"
```

---

## 7. Lưu Ý Quan Trọng Khi Phát Triển

- **Cache Wheel trên Serverless:** Databricks Serverless cache file `.whl` theo tên phiên bản. Mỗi khi chỉnh sửa code trong `src/data_platform_ingestion/`, nhớ tăng đồng thời `version` trong `pyproject.toml` và `variables.wheel_version` trong `databricks.yml` (có unit test `test_wheel_version_matches_pyproject` tự động kiểm tra).
- **Cảnh báo (Alerts):** Các job đều đã cấu hình sẵn `email_notifications` (`on_failure`, `on_duration_warning_threshold_exceeded`, `no_alert_for_skipped_runs: true`) cùng `health.rules` (`RUN_DURATION_SECONDS > ${var.job_duration_warning_seconds}`). Nếu muốn đẩy cảnh báo qua Slack/Teams, tạo Notification Destination trong **Settings → Notifications** và bổ sung `webhook_notifications` vào file job YAML.
