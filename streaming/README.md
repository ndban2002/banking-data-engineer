# Streaming — Milestone M6 (CDC & Recoverable Streaming)

Pipeline CDC và xử lý luồng có thể khôi phục từ nguồn PostgreSQL duy nhất (qua SSH tunnel) sang Kafka, Iceberg raw archive và ClickHouse realtime serving.

```text
PostgreSQL 18 (wal_level=logical, publication banking_core_sim_pub)
   └──► Debezium Connect 3.1.1.Final (:8083)
           └──► Apache Kafka 3.9.1 KRaft (:9092 host / kafka:29092 nội bộ mạng banking-lakehouse)
                   ├──► [Chặng 6.2] Spark Structured Streaming → Iceberg `raw_cdc` (checkpoint riêng)
                   └──► [Chặng 6.3] Spark Structured Streaming → ClickHouse `serving_realtime` (checkpoint riêng)
```

---

## 1. Hạ tầng CDC (Chặng 6.1 — Đã triển khai & nghiệm thu)

- **Compose:** [docker-compose.yml](docker-compose.yml) ghim `apache/kafka:3.9.1` (KRaft single-node, persistent volume) và `quay.io/debezium/connect:3.1.1.Final`, kết nối trực tiếp vào mạng `banking-lakehouse` của `batch/infra`.
- **Quản trị nguồn & connector:** [cdc_admin.py](cdc_admin.py) tự nạp cấu hình từ `streaming/.env` và fallback sang `batch/infra/.env` (không lưu mật khẩu vào file JSON cấu hình connector, không in DSN ra màn hình).
- **Giải mã envelope & `cdc_version`:** [cdc_envelope.py](cdc_envelope.py) (tương thích Python 3.8 cho Spark `3.5.6` và Python 3.12+/3.14+ cho host/test).

### Lệnh vận hành nhanh

```bash
# 1. Khởi động Kafka KRaft + Debezium Connect (yêu cầu mạng banking-lakehouse đã bật)
docker compose -f streaming/docker-compose.yml up -d

# 2. Kiểm tra điều kiện logical replication & tạo filtered publication cho 4 bảng core_sim
data-source/.venv/bin/python streaming/cdc_admin.py check-source
data-source/.venv/bin/python streaming/cdc_admin.py prepare-source

# 3. Đăng ký (idempotent) Debezium PostgreSQL connector và kiểm tra trạng thái + WAL lag
data-source/.venv/bin/python streaming/cdc_admin.py register-connector
data-source/.venv/bin/python streaming/cdc_admin.py status

# 4. Khi cần gỡ connector và xóa luôn replication slot để tránh giữ WAL trên server
data-source/.venv/bin/python streaming/cdc_admin.py delete-connector --drop-slot
```

---

## 2. Kết quả kiểm chứng Envelope thực tế & Công thức `cdc_version`

Kiểm chứng trực tiếp trên **PostgreSQL 18.7 → Debezium 3.1.1.Final (`pgoutput`) → Kafka 3.9.1** với 4 topics `banking.core_sim.{customers,merchants,accounts,transactions}`:

1. **Định dạng dữ liệu:**
   - Khóa Kafka: `{"id": "<uuid>"}`.
   - Tiền `amount` / `balance` (`BIGINT` VND) được phát ra dưới dạng số nguyên JSON 64-bit chính xác (không qua float).
   - Các cột `TIMESTAMPTZ` (`occurred_at`, `created_at`, `updated_at`) phát ra chuỗi ISO-8601 UTC độ chính xác micro-giây (`"2026-12-16T10:23:21.377508Z"`).
2. **Nhiều thay đổi trong cùng một DB transaction (`BEGIN ... INSERT ... UPDATE ... COMMIT`):**
   - Thực nghiệm trên `txId = 100296` cho thấy cả 3 sự kiện `c → u → u` có **cùng `source.ts_ms` và `source.ts_ns` y hệt nhau**, chứng minh không thể dùng timestamp nguồn làm version.
   - Ngược lại, `source.lsn` (và `source.sequence[1]`) tăng nghiêm ngặt theo từng bản ghi WAL (`427150424 < 427153648 < 427153768`).
3. **Delete (`op = "d"`) và Kafka Tombstone (`value = null`):**
   - Với `REPLICA IDENTITY DEFAULT`, sự kiện `op = "d"` mang `after = null`, `source.lsn` của lệnh xóa và `before` chứa khóa chính `id` (cùng giá trị placeholder rỗng cho các cột `NOT NULL` khác). Ngay sau đó là một bản ghi Kafka tombstone (`value = null`, không có `source.lsn`) phục vụ Kafka log compaction.
   - Nhánh Archive (`raw_cdc`) lưu cả hai (`op = "d"` và `op = "t"`). Nhánh ClickHouse Realtime ghi delete marker (`is_deleted = 1`) theo `cdc_version` của sự kiện `op = "d"` để giữ dấu xóa an toàn ngay cả khi sự kiện cũ bị replay trước lúc background merge chạy.
4. **Công thức `cdc_version` bất biến (37 chữ số hệ 10, khớp `Decimal(38, 0)` của Spark và `UInt128` của ClickHouse `ReplacingMergeTree`):**
   ```text
   cdc_version = source_lsn * 10^19 + seq_event_lsn * 10 + stream_phase
   ```
   - `source_lsn`: `source.lsn` từ WAL (`0 <= lsn < 10^18`).
   - `seq_event_lsn`: phần tử thứ hai của `source.sequence` (`sequence[1]`, mặc định bằng `source_lsn` nếu trống), phân biệt thứ tự nội bộ kể cả khi nhiều thay đổi chia sẻ cùng `source.lsn`.
   - `stream_phase`: `0` cho snapshot (`op == "r"` hoặc `source.snapshot != "false"`), `1` cho luồng WAL (`op in ("c", "u", "d")`), bảo đảm sự kiện WAL luôn thắng bản đọc snapshot tại biên LSN chuyển giao.

---

## 3. Quy tắc bất biến giữ xuyên suốt M6

- Tách biệt tuyệt đối bảng Batch (`serving.daily_merchant_performance`) và bảng Realtime (`serving_realtime.*`) trong ClickHouse.
- Archive (`raw_cdc` trên Iceberg) và Serving (`serving_realtime` trên ClickHouse) chạy với **hai checkpoint độc lập**.
- Truy vấn phân tích trên ClickHouse Realtime chốt trạng thái cuối bằng `argMax(..., cdc_version)` / `FINAL` **trước** rồi mới lọc `is_deleted = 0`, lọc `status = 'SUCCEEDED'` và cộng tiền; không dùng incremental materialized view cộng dồn từng dòng CDC.
