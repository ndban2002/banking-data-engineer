# Banking Project · Bàn giao triển khai

Cập nhật **17/12/2026**. Mã trên `main` đã hoàn thành trọn vẹn hai mốc **M4 (hoàn tất batch, backfill theo ngày với Dagster & CI tích hợp)** và **M5 (ClickHouse serving trên S3 riêng + Local SSD Cache `s3_cached`, atomic publish, Grafana dashboard & benchmark)**. Mốc tiếp theo là **M6 — CDC và Streaming có thể khôi phục**.

---

## 1. Kiến trúc và hiện trạng

Dự án học data engineering qua dữ liệu giao dịch ngân hàng mô phỏng, ưu tiên tính đúng đắn tiền tệ (`0 VND` sai lệch), truy vết lineage theo snapshot, chạy lại an toàn sau sự cố (idempotency & crash recovery) và đánh đổi kiến trúc có đo lường.

```text
Đã vận hành (M0–M5 + Raw S3 Landing · Batch & Analytical Serving)
PostgreSQL simulator ──[Python EL]──► Raw S3 Landing (s3://landing, Parquet + _manifest.json)
                                         │
                                         ▼ (Spark S3A, 0 live PG dependency)
                                      Iceberg Bronze ──► Silver ──► Gold
                                                                     │
                         Dagster OSS điều phối 17 assets,            ▼
                         blocking quality gate & backfill    Spark JDBC staging + check
                         Iceberg REST Catalog + MinIO                │
                                                                     ▼
                         Grafana (:3001) ◄── native MergeTree (EXCHANGE TABLES) ClickHouse (:8123/:9004)

Mốc tiếp theo (M6 · CDC & Recoverable Streaming)
PostgreSQL (logical WAL) ──► Debezium ──► Kafka ──► Spark Structured Streaming
                                                       ├──► Iceberg raw CDC archive (checkpoint riêng, để replay)
                                                       └──► ClickHouse realtime tables (checkpoint riêng) ──► Grafana
```

---

## 2. Thành phần đã triển khai

| Thành phần | Hiện trạng | Điểm vào |
| --- | --- | --- |
| **Simulator PostgreSQL** | Bốn bảng nguồn `customers`, `merchants`, `accounts`, `transactions` trong `core_sim` (Python `>=3.14`). Ghi intent `PENDING` trước, xử lý số dư & trạng thái cuối trong transaction riêng, idempotent theo `request_id`. Refund thành công hoàn toàn phần, tối đa 1 lần trên payment gốc. | [Simulator](data-source/README.md) · [SQL baseline](data-source/sql/daily_merchant_baseline.sql) |
| **Contracts & Validator** | Bốn ODCS v3.2.0 source contracts, bốn mapping YAML v2 và script kiểm tra cấu trúc đối chiếu trực tiếp với `schema.sql` (`0 error`). | [Contracts](contracts/README.md) · [Validator](contracts/validate_contracts.py) |
| **Hạ tầng Docker** | Compose gồm MinIO Lakehouse (`:9000/:9001`), Iceberg REST (`1.9.2`), Spark (`3.5.6` + PostgreSQL JDBC `42.7.5` + ClickHouse JDBC `0.9.9`), ClickHouse S3 riêng `clickhouse-s3` (`:9002/:9003`, bucket `clickhouse-serving`), ClickHouse (`25.8.33.6` LTS, cổng `:8123/:9004`, storage policy `s3_cached` với `2 GiB` write-through SSD cache), Grafana (`12.4.17` + `grafana-clickhouse-datasource@4.25.0`, cổng `:3001`). | [Compose](batch/infra/docker-compose.yml) · [Storage XML](batch/infra/clickhouse/config.d/storage.xml) · [Hạ tầng](batch/infra/README.md) |
| **Bronze & Silver** | Bronze append có manifest `_ingestion_batches` và watermark `_ingestion_state` (overlap mặc định 5 phút cho `accounts`/`transactions`). Silver current state `MERGE` theo khóa & phiên bản, có `_quarantine`, `_processed_batches` và `silver_quality.py` kiểm tra 16 quy tắc nghiệp vụ + 2 điều kiện xử lý. | [Bronze](batch/infra/jobs/bronze_loader.py) · [Silver](batch/infra/jobs/silver_loader.py) · [Quality](batch/infra/jobs/silver_quality.py) |
| **Gold & Date Backfill** | `daily_merchant_performance` hỗ trợ cả full rebuild lẫn backfill theo ngày (`--business-date`, `--start-date`/`--end-date` theo `Asia/Ho_Chi_Minh`) trên Silver hiện hành hoặc `--pinned-snapshots` lịch sử; hậu kiểm tự động phần trong và ngoài phạm vi ngày. `gold_rollups.py` hỗ trợ bảng ghép nhiều lần backfill (kiểm tra mỗi ngày chỉ mang 1 `_input_id`). `gold_monthly_top_transactions.py` đối soát cấp `merchant × ngày` với Silver, chặn chạy nếu giao dịch đổi ngày chưa backfill đủ cả hai đầu ngày. | [Daily Gold](batch/infra/jobs/gold_daily_merchant.py) · [Rollups](batch/infra/jobs/gold_rollups.py) · [Top 10](batch/infra/jobs/gold_monthly_top_transactions.py) |
| **ClickHouse Serving** | `publish_clickhouse.py` chỉ đọc `output_snapshot_id` đã hoàn thành trong `_materializations`, ghi JDBC vào bảng staging `MergeTree` (`ORDER BY (business_date, merchant_id)`, mặc định `--storage-policy s3_cached` lưu part trên `clickhouse-s3` kèm write-through SSD cache), kiểm tra count/grain/tổng metric + đọc ngược `exceptAll` từng dòng với Iceberg, lưu manifest `_publications` (`prepared` kèm `staging_uuid`) trước khi `EXCHANGE TABLES` trên database `Atomic`. Tự động nâng cấp storage policy không gián đoạn và tự phục hồi an toàn sau crash mà không bao giờ tráo ngược bản cũ. | [Publisher](batch/infra/jobs/publish_clickhouse.py) · [Runtime tests](batch/infra/tests/test_clickhouse_publish_runtime.py) |
| **Grafana & Benchmark** | Tự động provision datasource ClickHouse native TCP và dashboard trang chủ 11 panel (`uid: banking-daily-merchant-m5`) có dropdown động `$serving_db`, hiển thị freshness/`publish_id`/lineage từ `_publications`, KPI VND, chuỗi thời gian và top merchants. Có job benchmark đối chứng `0 VND` giữa Spark SQL và ClickHouse. | [Dashboard JSON](batch/infra/grafana/dashboards/daily_merchant_performance.json) · [Benchmark job](batch/infra/jobs/benchmark_serving.py) · [Báo cáo Benchmark](batch/infra/BENCHMARK_SERVING.md) |
| **Dagster OSS & CI** | Dagster `1.13.31` (Python 3.12) với **13 assets** (Bronze, Silver, Gold, Serving ClickHouse), blocking check `silver_quality`, `DailyPartitionsDefinition` (`Asia/Ho_Chi_Minh`, `BackfillPolicy.single_run()`) trên `daily_merchant_performance` và **7 jobs** (`banking_daily`, `banking_rebuild`, `banking_refresh_gold`, `banking_gold_marts`, `banking_gold_backfill`, `banking_publish_serving`, `banking_batch`). CI tách riêng `batch-smoke.yml` (test nhanh) và `batch-integration.yml` (contracts, simulator PostgreSQL 17, runtime Spark/Iceberg/ClickHouse/Grafana). | [Runbook Dagster](batch/orchestrator/README.md) · [Definitions](batch/orchestrator/banking_orchestrator/definitions.py) · [CI tích hợp](.github/workflows/batch-integration.yml) |

---

## 3. Tóm tắt kết quả đã nghiệm thu (M4 & M5)

- **Suite kiểm thử nhanh (16/12/2026):** Chạy từ `batch/orchestrator/` đạt **`123 passed, 24 skipped`** (các test skip là runtime test chạy riêng trong container Spark).
- **M4 — Backfill theo ngày & Dagster Partitions (11–14/12/2026):**
  - Runtime test trên Spark/Iceberg thật (`test_gold_runtime.py`: `6/6 OK`, `test_gold_rollups_runtime.py`: `3/3 OK`) kiểm chứng backfill 1 ngày khớp full rebuild `0 VND`, retry idempotent, đọc `--pinned-snapshots` sau khi Silver tiến thêm batch mới, giao dịch muộn đổi ngày làm ngày cũ rỗng (`0 dòng`) và chặn/mở khóa Top 10 đúng quy tắc.
  - Nghiệm thu backfill **7 ngày (`2026-11-05 → 2026-11-11`)** qua Dagster UI (`single_run` Spark): ghi `slice_row_count = 140` (`9.811` giao dịch, net slice `1.485.078.000 VND`), toàn bảng sau khi ghép giữ đúng **240 dòng / 12 ngày** với payment **`4.046.349.000`**, refund **`105.230.000`**, net **`3.941.119.000 VND`** (`0 VND` sai lệch), retry cùng khoảng ngày idempotent và chạy tiếp `banking_gold_marts` thành công.
- **M5 — ClickHouse Serving, Grafana & Benchmark (14–16/12/2026):**
  - Runtime test publisher trên ClickHouse thật (`test_clickhouse_publish_runtime.py`: `4/4 OK`) bao phủ publish lần đầu, `already_published`, snapshot mới, snapshot rỗng, số tiền vượt `BIGINT`, crash trước `EXCHANGE` và crash sau `EXCHANGE` trước checkpoint.
  - Chạy `banking_publish_serving` qua Dagster trên dataset `m4_20261125_c814df6b`: lượt 1 publish snapshot `4702944031103736960` vào `serving_m4_20261125_c814df6b.daily_merchant_performance` (`publish_id = bccdd65280e244c492e5f714c4bfe1d7`, `240 dòng`, khớp `0 VND`); lượt 2 trả `already_published`.
  - Kiểm chứng Grafana qua `/api/ds/query` và trực quan trên UI `http://127.0.0.1:3001`: **11/11 panel đạt HTTP 200**, khớp `0 VND`, định dạng tiền tệ `4,046,349,000 VND` và header sạch.
  - Benchmark 7 lượt/truy vấn ([BENCHMARK_SERVING.md](batch/infra/BENCHMARK_SERVING.md)): đo cả `default` (Local SSD) lẫn `s3_cached` (`clickhouse-s3` + SSD Cache). Khi xóa cache (`SYSTEM DROP FILESYSTEM CACHE`), Cold S3 phát `1 GET` (`8,678 B`), server time `8–12 ms`; từ lượt 2 (Warm SSD Cache), `0 GET` / `0 B` từ S3, 100% đọc từ SSD cache trong **`1.0–2.5 ms`** server time (`2.19–3.65 ms` HTTP), nhanh hơn **68×–103×** so với Spark SQL session ấm (`225–253 ms`). Chi phí publish `2.74–3.42 s` trong session, hòa vốn sau ~1–2 lần tải dashboard 11 panel.

---

## 4. Quy tắc bất biến phải giữ khi sang M6

1. **Tách biệt tuyệt đối bảng Batch và bảng Realtime trong ClickHouse:** Một pipeline duy nhất sở hữu việc ghi mỗi bảng. Batch (`publish_clickhouse.py`) là số liệu đã đối soát; streaming là số liệu tạm tính (provisional). Không để streaming ghi đè vào bảng `daily_merchant_performance` của batch.
2. **Container Spark chạy Python 3.8** (trong khi Dagster dùng Python 3.12 và Simulator dùng Python `>=3.14`): mọi script chạy qua `spark-submit` phải giữ tương thích cú pháp Python 3.8 (`from __future__ import annotations`, không dùng `removeprefix` hay `zip(..., strict=True)`).
3. **Không trộn schema Bronze JDBC với Raw CDC:** Raw CDC từ Kafka/Debezium phải lưu vào bảng/namespace Iceberg riêng để phục vụ replay sau khi hết retention của Kafka.
4. **Định danh sự kiện và thứ tự phiên bản CDC:** Một `transaction_id` có nhiều sự kiện thay đổi (`PENDING → SUCCEEDED` hoặc `FAILED`). Không dedup sớm chỉ theo `transaction_id`. Khóa và version trong ClickHouse realtime phải phản ánh đúng thứ tự nguồn CDC (ví dụ LSN / `ts_ms` / sequence từ envelope Debezium, kể cả khi chuyển tiếp từ initial snapshot sang WAL stream hoặc nhiều thay đổi cùng timestamp).
5. **Truy vấn trạng thái mới nhất (Latest-state query), chưa cộng dồn bằng Incremental Materialized View:** `foreachBatch` của Spark Structured Streaming là **at-least-once** (retry có thể ghi lặp batch vào ClickHouse). Nếu dùng `ReplacingMergeTree`, truy vấn phân tích phải chốt dòng mới nhất theo khóa bằng `FINAL` hoặc `argMax(..., version)` **trước** rồi mới lọc tombstone/delete, lọc `status = 'SUCCEEDED'` và cộng tiền. Không dùng incremental MV cộng thẳng tiền trên từng dòng insert vì background merge không tự trừ tiền đã cộng lặp.
6. **Checkpoint độc lập:** Nhánh ghi Iceberg raw CDC archive và nhánh ghi ClickHouse realtime serving phải có checkpoint độc lập để có thể test crash/restart và replay từng nhánh riêng.

---

## 5. Việc tiếp theo · Triển khai M6 (CDC & Recoverable Streaming)

Tham khảo định hướng sẵn có tại [streaming/README.md](streaming/README.md) và mục M6 trong `contracts/DATA_MODELING_AND_INGESTION.md` (file local trên máy). Triển khai theo từng bước nhỏ có kiểm chứng:

1. **Bước 1 — Hạ tầng CDC local (`PostgreSQL lab → Debezium → Kafka`):**
   - Dựng PostgreSQL nguồn lab bật `wal_level=logical` (hoặc cấu hình publication/replication slot an toàn cho bốn bảng `core_sim`), Kafka (KRaft, pin version) và Debezium Connect (pin version) trong `streaming/` (kết nối được với mạng `banking-lakehouse` khi cần).
   - Đăng ký Debezium PostgreSQL connector, chạy simulator sinh giao dịch (`PENDING → SUCCEEDED`/`FAILED`, payment + refund), kiểm tra cấu trúc CDC envelope (key, `op` `r`/`c`/`u`/`d`, `source.lsn`, `ts_ms`, tombstone) và chốt công thức **version thứ tự bất biến**.
2. **Bước 2 — Nhánh 1: Spark Structured Streaming → Iceberg Raw CDC Archive:**
   - Viết streaming job (hoặc chế độ `availableNow` / micro-batch có checkpoint riêng) đọc Kafka và lưu nguyên vẹn envelope + Kafka metadata (`topic`, `partition`, `offset`, `timestamp`) kèm cột giải mã cơ bản vào bảng Iceberg `raw_cdc` riêng.
   - Kiểm thử dừng/khởi động lại từ checkpoint không mất sự kiện.
3. **Bước 3 — Nhánh 2: Spark Structured Streaming → ClickHouse Realtime Serving:**
   - Thiết kế database/bảng ClickHouse realtime riêng (ví dụ `serving_realtime` với `ReplacingMergeTree(version_col)` + cột đánh dấu xóa `is_deleted`), ghi idempotent từ `foreachBatch` với checkpoint độc lập.
   - Viết view hoặc câu truy vấn chuẩn tính doanh thu/hoàn tiền/net merchant theo ngày Việt Nam trên **trạng thái mới nhất** (`FINAL` hoặc `argMax`), bảo đảm cùng quy tắc nghiệp vụ với `gold_daily_merchant.py`.
4. **Bước 4 — Kiểm thử lỗi & Đối soát Batch vs. Streaming cùng Cutoff:**
   - Viết bài test cho các ca: **duplicate event** (phát lại cùng batch), **out-of-order event** (`PENDING` đến sau `SUCCEEDED` không được lùi trạng thái!), **delete/tombstone** (kèm phát lại event cũ trước khi background merge chạy), **malformed event** và **crash/restart** ở từng nhánh.
   - Dừng simulator tại một mốc cutoff, chạy cả luồng Batch Gold và luồng Streaming tới hết WAL của cutoff đó: đối soát số đếm và tổng tiền VND giữa ClickHouse Batch và ClickHouse Realtime phải khớp **`0 VND`**, đồng thời đo độ trễ/freshness thực tế.
5. **Bước 5 — Hiển thị Realtime trên Grafana:**
   - Bổ sung panel/dashboard realtime trên Grafana (`:3001`), ghi nhãn phân biệt rõ ràng giữa **Realtime (tạm tính)** và **Batch (đã đối soát)**.

---

## 6. Mở lại ở session khác

- Chạy `git status --short --branch` và `git log --oneline -6` để kiểm tra trạng thái repo.
- Đọc file này, [streaming/README.md](streaming/README.md), [batch/infra/README.md](batch/infra/README.md) và [batch/orchestrator/README.md](batch/orchestrator/README.md). Nếu trên máy có file local `contracts/DATA_MODELING_AND_INGESTION.md` (đang nằm trong `.gitignore`), đọc thêm mục **M6** (dòng ~580–598).
- Chạy test nhanh để xác nhận nền tảng ổn định:
  ```bash
  cd batch/orchestrator && .venv/bin/python -m pytest -q tests ../infra/tests
  ```
- Kiểm tra các container hạ tầng đang chạy:
  ```bash
  cd batch/infra && docker compose ps
  ```

**Prompt gợi ý cho session mới:**
> Đọc `PROJECT_HANDOFF.md` và `streaming/README.md` để nắm context hiện tại của repo (đã xong M4 và M5). Hãy cùng tôi thiết kế và bắt đầu triển khai Bước 1 của M6: dựng hạ tầng CDC local (`PostgreSQL logical replication → Debezium → Kafka`), kiểm tra CDC envelope thực tế từ simulator và chốt công thức khóa + thứ tự version trước khi viết Spark Structured Streaming.
