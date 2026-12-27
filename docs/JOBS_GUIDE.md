# Hướng Dẫn Chi Tiết Các Lakeflow Jobs

Tài liệu mô tả chi tiết **4 Lakeflow Jobs** trong dự án `databricks-data-platform` (đều chạy trên **Serverless Compute**, có sẵn `timeout_seconds: 3600`, `max_retries`, cảnh báo chạy chậm qua `health.rules` và gửi email qua `email_notifications`).

---

## Bảng Tổng Hợp Nhanh

| Job | File YAML | Kiến trúc | Số task | Thời gian mẫu (`dev`) |
| --- | --- | --- | --- | --- |
| `superstore_e2e_job` | `resources/jobs/superstore_e2e_job.yml` | Job Ingestion (`for_each`) + DLT (Auto CDC SCD1/SCD2) | 2 | ~3m30s |
| `olist_e2e_job` | `resources/jobs/olist_e2e_job.yml` | Job Ingestion (`for_each`) + DLT (Auto CDC SCD1/SCD2) | 2 | ~3m10s |
| `events_autoloader_job` | `resources/jobs/events_autoloader_job.yml` | Event Generator + Auto Loader + Quarantine DLT | 2 | ~1m50s |
| `superstore_job_only_etl` | `resources/jobs/superstore_job_only_etl.yml` | 100% PySpark Job thuần (không dùng DLT) | 2 | ~1m20s |

---

## 1. `superstore_e2e_job`

- **File cấu hình:** `resources/jobs/superstore_e2e_job.yml`
- **Lịch chạy:** `0 0 18 * * ?` (UTC — `PAUSED` ở `dev`/`staging`, `UNPAUSED` ở `prod`)
- **Mục tiêu:** Pipeline Medallion hoàn chỉnh cho domain bán lẻ **Superstore** (5 bảng), kết hợp **custom SQL JDBC / Mock ingestion** và **DLT Auto CDC (SCD Type 1 & Type 2)**.

```mermaid
flowchart LR
    A["Task 1: ingest_superstore_tables\n(for_each_task, 5 bảng, concurrency=5)"] --> B["Bronze Delta Tables\nDim: overwrite\nFact: MERGE + CDF + CLUSTER BY"]
    B --> C["Task 2: run_superstore_dlt\n(DLT Serverless Triggered)"]
    C --> D["Silver: 4 MVs + 2 Auto CDC Streaming Tables\n(SCD1 + SCD2)"]
    D --> E["Gold: 3 SQL Materialized Views"]
```

### Chi tiết các Task
1. **`ingest_superstore_tables` (`for_each_task`)**
   - Chạy song song tối đa 5 luồng cho 5 bảng: `branches`, `categories`, `customers`, `orders`, `order_details`.
   - Gọi entry point `ingest` trong wheel `data_platform_ingestion` theo cấu hình `configs/ingestion/superstore.json`.
   - `--source-mode`: `mock` ở `dev` (`MockReader`), `jdbc` ở `staging`/`prod` (`JDBCReader` với `fetchsize=10000`).
   - Retry: `max_retries: 2`, cách nhau `30s`, `timeout_seconds: 1800`.
2. **`run_superstore_dlt` (`pipeline_task`, phụ thuộc Task 1)**
   - Kích hoạt `resources/pipelines/superstore_dlt.yml` (`full_refresh: false`).
   - Retry: `max_retries: 1`, cách nhau `60s`, `timeout_seconds: 1800`.

### Bảng đầu ra (Unity Catalog)
- **Bronze:** `superstore_branches`, `superstore_categories`, `superstore_customers` (`overwrite`); `superstore_orders`, `superstore_order_details` (`merge` + CDF + Liquid Clustering).
- **Silver:** `silver_superstore_branches`, `silver_superstore_categories`, `silver_superstore_customers`, `silver_superstore_order_details` (MV); `silver_superstore_orders` (Auto CDC SCD1), `silver_superstore_orders_scd2` (Auto CDC SCD2).
- **Gold:** `gold_superstore_region_revenue`, `gold_superstore_top_customers`, `gold_superstore_category_performance`.

### Lệnh chạy
```powershell
databricks bundle run -t dev superstore_e2e_job
```

---

## 2. `olist_e2e_job`

- **File cấu hình:** `resources/jobs/olist_e2e_job.yml`
- **Lịch chạy:** `0 0 18 * * ?` (UTC)
- **Mục tiêu:** Pipeline Medallion đa bảng cho dữ liệu thương mại điện tử **Olist** (9 bảng liên kết), thực hành **song song hoá ingestion**, **join làm giàu dữ liệu (dịch danh mục sản phẩm, gom tọa độ)**, **Auto CDC (SCD1 & SCD2)** và phân tích doanh thu/đánh giá.

```mermaid
flowchart LR
    A["Task 1: ingest_olist_tables\n(for_each_task, 9 bảng, concurrency=5)"] --> B["Bronze Delta Tables\n5 Dim: overwrite\n4 Fact: MERGE + CDF + CLUSTER BY"]
    B --> C["Task 2: run_olist_dlt\n(DLT Serverless Triggered)"]
    C --> D["Silver: 7 MVs + 2 Auto CDC Streaming Tables\n(SCD1 + SCD2)"]
    D --> E["Gold: 2 SQL Materialized Views"]
```

### Chi tiết các Task
1. **`ingest_olist_tables` (`for_each_task`)**
   - Chạy song song tối đa 5 luồng cho 9 bảng: `customers`, `geolocation`, `order_items`, `order_payments`, `order_reviews`, `orders`, `product_category_name_translation`, `products`, `sellers`.
   - Đọc cấu hình từ `configs/ingestion/olist.json`.
   - Retry: `max_retries: 2`, cách nhau `30s`, `timeout_seconds: 1800`.
2. **`run_olist_dlt` (`pipeline_task`, phụ thuộc Task 1)**
   - Kích hoạt `resources/pipelines/olist_dlt.yml` (`full_refresh: false`).
   - Retry: `max_retries: 1`, cách nhau `60s`, `timeout_seconds: 1800`.

### Bảng đầu ra (Unity Catalog)
- **Bronze:** 5 bảng Dimension (`overwrite`) + 4 bảng Fact `olist_orders`, `olist_order_items`, `olist_order_payments`, `olist_order_reviews` (`merge` + CDF + Liquid Clustering).
- **Silver:** 7 Materialized Views + `silver_olist_orders` (Auto CDC SCD1) + `silver_olist_orders_scd2` (Auto CDC SCD2).
- **Gold:** `gold_olist_top_users`, `gold_olist_daily_sales_by_category`.

### Lệnh chạy
```powershell
databricks bundle run -t dev olist_e2e_job
```

---

## 3. `events_autoloader_job`

- **File cấu hình:** `resources/jobs/events_autoloader_job.yml`
- **Lịch chạy:** `0 0 18 * * ?` (UTC)
- **Mục tiêu:** Thực hành luồng **File-based Ingestion** từ Unity Catalog Volume bằng **Auto Loader (`cloudFiles`)**, tự động mở rộng schema (**Schema Evolution**) và **Quarantine Pattern** (tách dữ liệu bẩn thay vì xóa mất).

```mermaid
flowchart LR
    A["Task 1: generate_sample_events\n(entry_point: generate-events)"] --> B["UC Volume: raw_events\nbatch_01.json (có lỗi cố ý)\nbatch_02.json (thêm cột promo_code)"]
    B --> C["Task 2: run_events_dlt\n(Auto Loader cloudFiles)"]
    C --> D["bronze_web_events\n(addNewColumns + _rescued_data)"]
    D --> E["silver_web_events_valid"]
    D --> F["silver_web_events_quarantine\n(+ quarantine_reason)"]
    E --> G["gold_web_events_hourly"]
```

### Chi tiết các Task
1. **`generate_sample_events` (`python_wheel_task`)**
   - Gọi CLI `generate-events` (`src/data_platform_ingestion/event_generator.py`).
   - Ghi 2 file JSON vào `/Volumes/<catalog>/<bronze_schema>/raw_events`:
     - `batch_01.json`: 25 sự kiện hợp lệ + 3 sự kiện lỗi cố ý (thiếu `event_id`, `amount < 0`, `amount` không phải số).
     - `batch_02.json`: 15 sự kiện có thêm cột mới `promo_code` để kiểm chứng Schema Evolution.
2. **`run_events_dlt` (`pipeline_task`, phụ thuộc Task 1)**
   - Kích hoạt `resources/pipelines/events_dlt.yml` (`src/pipelines/events/events_autoloader_quarantine.py` + `gold_events.sql`).

### Bảng đầu ra (Unity Catalog)
- **Bronze (trong schema Silver của pipeline):** `bronze_web_events` (`STREAMING_TABLE` đọc Auto Loader).
- **Silver:** `silver_web_events_valid` (`STREAMING_TABLE` sạch), `silver_web_events_quarantine` (`STREAMING_TABLE` chứa bản ghi lỗi kèm `quarantine_reason`).
- **Gold:** `gold_web_events_hourly` (`MATERIALIZED_VIEW` tổng hợp sự kiện và doanh thu theo giờ).

### Lệnh chạy
```powershell
databricks bundle run -t dev events_autoloader_job
```

---

## 4. `superstore_job_only_etl`

- **File cấu hình:** `resources/jobs/superstore_job_only_etl.yml`
- **Lịch chạy:** `0 30 18 * * ?` (UTC)
- **Mục tiêu:** Pipeline **đối chứng chạy 100% bằng Job thuần (PySpark, không dùng DLT)** để so sánh trực tiếp về code, độ trễ khởi động và chi phí compute so với `superstore_e2e_job`.

```mermaid
flowchart LR
    BR["Bronze Tables\nsuperstore_orders\nsuperstore_branches"] --> T1["Task 1: transform_silver_job_only\n(run-job-etl --stage silver)"]
    T1 --> S["silver.job_only_superstore_orders"]
    S --> T2["Task 2: aggregate_gold_job_only\n(run-job-etl --stage gold)"]
    BR --> T2
    T2 --> G["gold.job_only_superstore_region_summary"]
```

### Chi tiết các Task
1. **`transform_silver_job_only` (`python_wheel_task`)**
   - Gọi CLI `run-job-etl --stage silver` (`src/data_platform_ingestion/job_etl.py`).
   - Đọc `bronze.superstore_orders`, lọc bản ghi hợp lệ (`order_id`, `user_id` không null, `total_basket >= 0`), ép kiểu, khử trùng lặp và ghi ra `silver.job_only_superstore_orders` kèm `CLUSTER BY (order_date, branch_id)`.
2. **`aggregate_gold_job_only` (`python_wheel_task`, phụ thuộc Task 1)**
   - Gọi CLI `run-job-etl --stage gold`.
   - Join `silver.job_only_superstore_orders` với `bronze.superstore_branches`, tổng hợp số đơn, khách hàng duy nhất và doanh thu theo vùng/thành phố → ghi ra `gold.job_only_superstore_region_summary` kèm `CLUSTER BY (order_date, region)`.

> **Điều kiện tiên quyết:** Cần chạy `superstore_e2e_job` trước ít nhất 1 lần để có dữ liệu trong bảng Bronze `superstore_orders` và `superstore_branches`.

### Lệnh chạy
```powershell
databricks bundle run -t dev superstore_job_only_etl
```

---

## Cấu Hình Cảnh Báo Chung Cho Cả 4 Jobs

Tất cả 4 job đều được cấu hình thống nhất qua các biến trong `databricks.yml`:
- **`timeout_seconds: 3600`:** tự ngắt nếu job treo quá 1 giờ.
- **`health.rules`:** cảnh báo sớm khi `RUN_DURATION_SECONDS > ${var.job_duration_warning_seconds}` (`900s` ở `dev`, `1800s` ở `staging`/`prod`).
- **`email_notifications`:** gửi thông báo về `${var.alert_email}` khi lỗi (`on_failure`) hoặc vượt ngưỡng thời gian (`on_duration_warning_threshold_exceeded`), đồng thời bật `no_alert_for_skipped_runs: true`.
