# Benchmark Serving · Spark SQL (Iceberg) vs. ClickHouse Native

Báo cáo thực nghiệm cho mốc **M5**: định lượng sự đánh đổi giữa việc **phục vụ truy vấn phân tích trực tiếp trên bảng Gold Iceberg (qua Spark SQL / MinIO)** và việc **tốn thêm một bước publish sang bảng native `MergeTree` trên ClickHouse** để phục vụ Dashboard Grafana.

---

## 1. Phương pháp và điều kiện đối chứng

Script đo tự động: [jobs/benchmark_serving.py](jobs/benchmark_serving.py).

Trước khi ghi nhận bất kỳ số đo hiệu năng nào, script bắt buộc kiểm tra hai điều kiện đúng đắn:

1. **Cùng một phiên bản dữ liệu đã chốt sổ:** Đọc `output_snapshot_id` của lần chạy `daily_merchant_performance` hoàn thành mới nhất trong `lakehouse.<gold_namespace>._materializations`, đối chiếu với bảng `<clickhouse_database>._publications` (`status = 'published'`) và `UUID` của bảng live hiện hành trên ClickHouse.
2. **Khớp kết quả 0 VND:** Chuẩn hóa và so khớp từng dòng, từng thứ tự sắp xếp và từng chữ số `DECIMAL(38,0)` VND giữa Spark SQL và ClickHouse trên cả ba truy vấn. Nếu lệch bất kỳ giá trị nào, bài đo dừng ngay với `ValueError`.

Để phản ánh đúng hành vi đọc từ lớp lưu trữ, view tạm bên Spark SQL đọc trực tiếp snapshot Iceberg trên MinIO **không gọi `.cache()` / `.persist()` trong RAM**. Mỗi truy vấn chạy **7 lượt liên tiếp** trong cùng phiên:

- **Cold (`lượt 1`):** Bao gồm chi phí đọc metadata/manifest Iceberg lần đầu và lập kế hoạch Catalyst (bên Spark) hoặc đọc part lần đầu (bên ClickHouse).
- **Warm (`trung vị lượt 2–7`):** Phản ánh độ trễ ổn định khi JVM/session và OS page cache đã nóng (tương tự một query server hoặc dashboard đang mở liên tục).

### Cấu hình môi trường & quy mô dữ liệu (lần chạy 16/12/2026)

| Hạng mục | Giá trị ghi nhận |
| --- | --- |
| Máy host | Apple Silicon (`aarch64`), 10 CPU cores, 16 GiB RAM |
| Spark / Iceberg | Spark `3.5.6` Standalone (`spark-worker`: 2 cores, 2 GiB RAM; executor: 1 GiB RAM), Iceberg `1.9.2` REST Catalog, MinIO object storage |
| ClickHouse | ClickHouse `25.8.33.6` (1 node local, database `Atomic`, bảng `MergeTree` với `ORDER BY (business_date, merchant_id)`) |
| Nguồn đối chứng | `lakehouse.gold_m4_20261125_c814df6b.daily_merchant_performance` → `serving_m4_20261125_c814df6b.daily_merchant_performance` |
| Định danh phiên bản | Iceberg `source_snapshot_id = 4702944031103736960` · ClickHouse `publish_id = bccdd65280e244c492e5f714c4bfe1d7` |
| Quy mô dữ liệu | **240 dòng** (`12 ngày nghiệp vụ` từ `2026-11-05` đến `2026-11-19` × `20 merchant` từ `31.808` giao dịch nguồn) |

---

## 2. Lệnh chạy tái hiện

Chạy từ `batch/infra/` khi cụm Docker Compose đang hoạt động:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/jobs/benchmark_serving.py \
  --gold-namespace gold_m4_20261125_c814df6b \
  --clickhouse-database serving_m4_20261125_c814df6b \
  --iterations 7 --measure-publish
```

---

## 3. Kết quả đo chi tiết

### 3.1 Độ trễ truy vấn (Query Latency) và tài nguyên đọc

| Truy vấn | Mô tả & số dòng kết quả | Spark SQL Cold | Spark SQL Warm median *(min–max)* | ClickHouse HTTP Cold | ClickHouse HTTP Warm median *(min–max)* | ClickHouse Server median (`system.query_log`) | ClickHouse `read_rows` / `read_bytes` / Peak RAM | Tốc độ Warm |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **`count_sum`** | Đếm dòng & tổng giao dịch, payment, refund, net toàn bảng *(1 dòng)* | `342.43 ms` | **`230.86 ms`** *(`159.80–278.86`)* | `4.12 ms` | **`2.09 ms`** *(`1.64–2.53`)* | `1 ms` | `240 rows` / `17,280 B` / `5.21 MiB` | **110.5×** |
| **`top_merchants`** | Top 10 merchant theo doanh thu ròng VND *(10 dòng)* | `378.56 ms` | **`194.42 ms`** *(`161.51–242.94`)* | `4.37 ms` | **`2.46 ms`** *(`2.28–20.05`)* | `2 ms` | `240 rows` / `25,920 B` / `5.27 MiB` | **79.0×** |
| **`date_range`** | Doanh thu & merchant hoạt động theo ngày `05/11 → 11/11` *(7 dòng)* | `386.01 ms` | **`194.77 ms`** *(`169.29–214.25`)* | `5.59 ms` | **`2.77 ms`** *(`2.32–11.43`)* | `2 ms` | `240 rows` / `26,400 B` / `5.76 MiB` | **70.3×** |

Chuỗi mẫu 7 lượt chạy (`ms`):

- `count_sum`:
  - Spark SQL: `[342.43, 223.91, 237.81, 277.39, 278.86, 159.80, 170.06]`
  - ClickHouse HTTP: `[4.12, 2.53, 2.28, 2.30, 1.86, 1.90, 1.64]`
- `top_merchants`:
  - Spark SQL: `[378.56, 242.94, 194.44, 214.85, 194.39, 161.51, 186.55]`
  - ClickHouse HTTP: `[4.37, 2.55, 2.36, 20.05, 2.73, 2.28, 2.31]`
- `date_range`:
  - Spark SQL: `[386.01, 199.60, 203.46, 214.25, 169.29, 189.94, 178.03]`
  - ClickHouse HTTP: `[5.59, 3.03, 2.52, 11.43, 2.77, 2.32, 2.77]`

### 3.2 Dung lượng lưu trữ (Storage Footprint)

| Hệ thống lưu trữ | Cấu trúc vật lý | Dung lượng trên đĩa | Ghi chú |
| --- | --- | --- | --- |
| **Iceberg trên MinIO** | **12 file Parquet** (1 file / partition `business_date`) | **`94,065 B` (~91.9 KiB)** | Gánh metadata/footer Parquet lặp lại trên 12 file nhỏ |
| **ClickHouse `MergeTree`** | **1 active part** (`2 marks`) | **`10,019 B` (~9.8 KiB)** *(chưa nén: `118,347 B`)* | Nhỏ hơn **~9.4×** trên đĩa; khi truy vấn chỉ đọc đúng các cột được tham chiếu (`17–26 KiB`) |

### 3.3 Chi phí nạp (Publication Cost)

Đo bằng `--measure-publish` trên một database ClickHouse tạm độc lập (tự động dọn bằng `DROP DATABASE ... SYNC` sau khi đo):

| Thao tác | Thời gian trong Spark session ấm | Thời gian qua `spark-submit` từ Dagster | Nội dung thực hiện |
| --- | --- | --- | --- |
| **Publish snapshot mới (`published`)** | **`3,419.95 ms` (~3.42 s)** | **`~16.35 s`** | Đọc snapshot Iceberg → ghi JDBC staging → kiểm tra count/grain/tổng tiền trên ClickHouse → đọc ngược JDBC đối chiếu `exceptAll` từng dòng → ghi manifest `prepared` → `EXCHANGE TABLES` → ghi `published` & xóa bản cũ |
| **Kiểm tra trùng (`already_published`)** | **`258.47 ms` (~0.26 s)** | **`~6.93 s`** | Đối chiếu `_materializations` với `_publications` và `UUID` bảng live, thoát sớm không tạo staging |

---

## 4. Những điểm kỹ thuật đáng chú ý & bài toán đánh đổi

1. **Tại sao lọc khoảng ngày (`date_range`: 7/12 ngày) mà ClickHouse vẫn đọc đủ `read_rows = 240`?**
   - Bảng ClickHouse được thiết kế với khóa sắp xếp `ORDER BY (business_date, merchant_id)`. Tuy nhiên, chỉ mục chính (sparse primary index) của `MergeTree` đánh dấu theo từng **granule** với kích thước mặc định **`index_granularity = 8,192` dòng**.
   - Vì toàn bộ fixture hiện tại chỉ có **240 dòng**, cả 12 ngày nằm gọn trong **1 granule duy nhất**, nên ClickHouse đọc trọn granule đó (240 dòng, ~26 KiB).
   - **Ý nghĩa thực tế:** Kết quả này chứng minh không được suy diễn mù quáng rằng *"có `ORDER BY business_date` thì tập dữ liệu nhỏ cũng giảm `read_rows`"*. Cơ chế cắt tỉa granule (granule pruning) của khóa sắp xếp này chỉ bắt đầu phát huy tác dụng giảm I/O khi bảng vượt quy mô nhiều nghìn đến hàng triệu dòng (ví dụ hàng nghìn merchant qua nhiều năm lịch sử).

2. **Tại sao Spark SQL ấm vẫn mất ~195–230 ms cho bảng chỉ có 240 dòng?**
   - Ngay cả khi JVM đã nóng và Iceberg cắt tỉa partition xuống còn 7/12 file Parquet ở truy vấn `date_range`, mỗi câu truy vấn Spark vẫn phải đi qua bộ lập kế hoạch phân tán (Catalyst optimizer), serialize task từ driver sang executor (`spark-worker`), mở kết nối HTTP S3 tới MinIO để đọc các file Parquet và thu kết quả về driver. Độ trễ nền ~160–230 ms là chi phí điều phối tối thiểu của một batch engine phân tán.

3. **Khi nào lớp ClickHouse Serving đáng giá, và khi nào không cần?**
   - **Khi KHÔNG đáng giá:** Nếu nhu cầu chỉ là chạy 1–2 câu SQL kiểm tra báo cáo mỗi ngày trên dữ liệu nhỏ, việc duy trì thêm một service ClickHouse và tốn `3.42 s` (`16.35 s` tính cả `spark-submit`) để copy dữ liệu là dư thừa — đọc trực tiếp bảng Gold trên Iceberg đơn giản hơn.
   - **Khi RẤT đáng giá:** Khi phục vụ Dashboard tương tác như Grafana (**11 panel** tự động làm mới mỗi `30 giây`, tương đương **1.320 truy vấn/giờ** cho mỗi người xem).
     - Trên Spark SQL ấm, chạy tuần tự 11 truy vấn tốn ~**`2.25 giây`** thời gian tính toán mỗi lần tải trang và giữ tài nguyên executor của luồng ETL.
     - Trên ClickHouse, tổng thời gian xử lý cả 11 truy vấn chỉ khoảng **`~20–30 ms`** (mỗi truy vấn `1–2 ms` trên server).
     - **Điểm hòa vốn (Break-even):** Chỉ cần khoảng **~2 lần tải dashboard** (tính theo thời gian compute trong session, hoặc ~7–8 lần tải nếu tính cả thời gian khởi động `spark-submit` ban đêm) là tổng thời gian tiết kiệm được cho người dùng đã vượt qua chi phí một lần publish mỗi ngày.
