# Batch infrastructure: MinIO + Spark + Iceberg

Stack local gồm MinIO lưu object, Iceberg REST catalog lưu thông tin bảng bằng SQLite, Spark 3.5.6 standalone master/worker, các job JDBC nạp bốn bảng simulator vào Bronze và các job Silver current state/quality. Image Spark có Python, Iceberg 1.9.2, AWS S3 FileIO và PostgreSQL JDBC driver.

Dữ liệu MinIO nằm trong volume `minio-data`; SQLite catalog nằm trong `iceberg-catalog`. Các cổng publish bind vào `127.0.0.1`. Đây là môi trường học local; thông tin kết nối PostgreSQL và credentials MinIO cấu hình trong `.env` được Git bỏ qua.

## Khởi động

Chạy các lệnh từ `batch/infra/`. Nếu chưa có `.env`, tạo từ [.env.example](.env.example) và điền `SOURCE_PG_USER`, `SOURCE_PG_PASSWORD`; giữ nguyên file `.env` đang dùng nếu đã có.

```bash
docker compose up --build -d
docker compose ps -a
```

`create-warehouse` và `create-clickhouse-bucket` là các job khởi tạo bucket một lần (`warehouse` cho Iceberg Parquet, `landing` cho vùng đệm Raw S3 Landing, và `clickhouse-serving` cho ClickHouse): kết thúc với mã `0` là bình thường. MinIO Lakehouse console ở <http://localhost:9001>, ClickHouse S3 console riêng ở <http://localhost:9003>, Spark master UI ở <http://localhost:8080>, worker UI ở <http://localhost:8081>, ClickHouse HTTP ở <http://localhost:8123>, Grafana dashboard ở <http://localhost:3001>.

Các file trong `jobs/` được bind mount vào container. Sửa Python job không cần build image lại. Khi sửa Dockerfile hoặc template Spark đã được `COPY` vào image, chạy lại `docker compose up --build -d`.

## Raw S3 Landing (Tách bước Extract khỏi Spark & Iceberg Bronze)

Để tránh mất dữ liệu hoặc phải quét lại OLTP PostgreSQL khi Spark hay Iceberg Catalog gặp sự cố giữa chừng (mô hình EL tách rời tương tự Airbyte), pipeline hỗ trợ trích xuất qua vùng đệm bất biến `s3://landing/<landing_prefix>/<table>/`:

1. **Bước Extract độc lập ([landing_extractor.py](jobs/landing_extractor.py)):** Chạy trực tiếp bằng Python (`psycopg` + `pyarrow` + `boto3`), hoàn toàn không cần Spark hay JVM. Job đọc full hoặc incremental (`updated_at >= watermark - overlap_minutes`) từ PostgreSQL, ghi theo thứ tự nguyên tử:
   - Upload `batches/dt=YYYY-MM-DD/<ts>_<batch_id>/data.parquet` (schema rõ kiểu: `int64` VND, `bool`, `timestamp[us, tz=UTC]`, kể cả batch 0 dòng).
   - Upload `batches/dt=YYYY-MM-DD/<ts>_<batch_id>/_manifest.json` (chỉ tạo sau khi file Parquet đã bền vững trên S3, kèm `data_sha256`, `row_count`, `observed_at`, `watermark`).
   - Cập nhật `_state.json` tăng đơn điệu sau khi cả Parquet và manifest đã hoàn tất.

```bash
# Chạy từ thư mục gốc repo bằng môi trường Python của orchestrator (kể cả khi Spark đang tắt)
batch/orchestrator/.venv/bin/python batch/infra/jobs/landing_extractor.py \
  --table all --mode incremental --overlap-minutes 5 \
  --landing-bucket landing --landing-prefix landing_m4
```

2. **Bước Spark Bronze nạp từ S3 Landing (`--source-type landing`):** Các job `load_<table>_bronze.py` đọc danh sách `_manifest.json` trên `s3a://landing/<landing_prefix>/<table>/` qua Hadoop S3A, đối chiếu với `lakehouse.<bronze_ns>._ingestion_batches` và chỉ nạp theo thứ tự thời gian các `batch_id` chưa được chấp nhận (không cần biến môi trường hay kết nối tới PostgreSQL). Nếu chạy lại khi không có file mới trên Landing, job trả về `status = "no_new_batches"` và không tạo dòng trùng:

```bash
(
for table in customers merchants accounts transactions; do
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    "/opt/spark/work-dir/jobs/load_${table}_bronze.py" \
    --source-type landing --landing-bucket landing --landing-prefix landing_m4 \
    --namespace bronze_m4 || exit 1
done
)
```

Chế độ đọc JDBC trực tiếp (`--source-type jdbc`, mặc định CLI cũ) vẫn được giữ nguyên để tương thích ngược khi chạy lẻ.

## Kiểm tra Iceberg đọc/ghi

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-sql \
  -f /opt/spark/work-dir/bronze-smoke-test.sql
```

Script dùng bảng riêng `lakehouse.bronze._infra_smoke_test`, tạo bảng nếu chưa có và `MERGE` dòng mẫu theo khóa ổn định. Chạy lại không cộng thêm bản sao của dòng mẫu; các bảng nguồn Bronze không bị thay đổi.

## Các job Bronze

| Nguồn PostgreSQL | Job | Bảng đích mặc định | Cách nạp tiếp theo |
| --- | --- | --- | --- |
| `customers` | `load_customers_bronze.py` | `lakehouse.bronze.customers` | Full snapshot mỗi lần |
| `merchants` | `load_merchants_bronze.py` | `lakehouse.bronze.merchants` | Full snapshot mỗi lần |
| `accounts` | `load_accounts_bronze.py` | `lakehouse.bronze.accounts` | Incremental theo `updated_at` |
| `transactions` | `load_transactions_bronze.py` | `lakehouse.bronze.transactions` | Incremental theo `updated_at` |

Bốn entrypoint dùng chung [bronze_loader.py](jobs/bronze_loader.py) cho JDBC, metadata, ghi Iceberg, manifest và watermark. Source-to-target mapping trong [contracts/mappings/postgresql](../../contracts/mappings/postgresql/) vẫn là đặc tả thiết kế; job chưa đọc YAML để tự sinh phép biến đổi.

`customers` và `merchants` không có `updated_at`, nên job mặc định `--mode full` và từ chối `--mode incremental`. Không dùng `created_at` làm watermark vì sẽ bỏ sót thay đổi thuộc tính của bản ghi cũ. Silver current state so sánh theo thời gian quan sát; SCD2 và phát hiện xóa chưa được triển khai.

`accounts` và `transactions` hỗ trợ `--mode full` hoặc `--mode incremental` (mặc định). Khi chưa có watermark, incremental đọc toàn bộ nguồn; sau đó lọc `updated_at >= watermark - overlap`. Overlap mặc định là 5 phút, có thể thay bằng `--overlap-minutes`.

**Full luôn append một lần quan sát mới**, không overwrite bảng Bronze. Số dòng toàn bảng Bronze có thể lớn hơn số dòng nguồn; phải chọn `_batch_id` khi đối chiếu một lần nạp.

## Nạp full lần đầu

Chạy tuần tự bốn job; vòng lặp dừng khi một job thất bại:

```bash
(
for table in customers merchants accounts transactions; do
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    "/opt/spark/work-dir/jobs/load_${table}_bronze.py" \
    --mode full || exit 1
done
)
```

Hoặc chạy từng bảng, ví dụ accounts:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/jobs/load_accounts_bronze.py \
  --mode full
```

## Các lần nạp tiếp theo

Customers và merchants tiếp tục đọc snapshot đầy đủ:

```bash
(
for table in customers merchants; do
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    "/opt/spark/work-dir/jobs/load_${table}_bronze.py" \
    --mode full || exit 1
done
)
```

Accounts và transactions chỉ đọc vùng thay đổi có overlap:

```bash
(
for table in accounts transactions; do
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    "/opt/spark/work-dir/jobs/load_${table}_bronze.py" \
    --mode incremental --overlap-minutes 5 || exit 1
done
)
```

Mỗi lần chạy job có một `_batch_id` và thời điểm `_ingested_at` chung cho toàn batch; `_ingestion_date` lấy từ thời điểm đó theo UTC. Các cột nguồn được giữ nguyên tên và giá trị; không đổi `balance`/`amount` sang số thực, không đổi `occurred_at` thành thời gian nạp.

## Manifest, watermark và chạy lại

Trình tự hoàn thành một batch:

1. Đọc nguồn qua JDBC và ghi batch vào bảng Bronze.
2. Đọc lại batch từ snapshot Iceberg đã commit và đối chiếu số dòng. Ghi manifest vào `lakehouse.bronze._ingestion_batches`, gồm định danh nguồn, batch, bảng đích, chế độ, số dòng, thời gian quan sát/hoàn thành, snapshot Iceberg và watermark của dữ liệu đã ghi.
3. Với accounts/transactions, cập nhật `lakehouse.bronze._ingestion_state` sau khi cả dữ liệu và manifest đã bền vững.

Snapshot rỗng vẫn cần manifest để phân biệt “đã đọc và không có dòng” với “job chưa chạy hoặc thất bại”. Customers/merchants không tạo watermark theo `created_at`.

Ba lần ghi Bronze, manifest và state là các commit riêng. Nếu job dừng giữa các bước, lần chạy tiếp có thể nạp lại dữ liệu đã ghi. Bronze dùng semantics **at-least-once**; chưa có exactly-once hoặc tự động dọn batch chưa có manifest. Silver phải đọc các batch có manifest và xử lý replay/deduplicate theo thiết kế. Chỉ nâng watermark khi các bước trước thành công, để lỗi ghi không đẩy checkpoint vượt dữ liệu đã lưu.

Mỗi namespace dùng **một nguồn PostgreSQL và một job ghi tại một thời điểm**. Các job trên bốn bảng chạy tuần tự; chưa có khóa điều phối nhiều writer. Bốn lần đọc JDBC cũng không phải một snapshot đồng thời trên cả PostgreSQL, nên đối soát liên bảng cần dừng simulator hoặc thống nhất mốc đối soát.

Overlap 5 phút là dung sai, không bảo đảm thu được mọi thay đổi: một transaction PostgreSQL commit muộn hơn cửa sổ có thể bị bỏ sót dù `updated_at` đã được gán trước đó. Cần full reconciliation định kỳ hoặc CDC để xử lý giới hạn này. Polling cũng không thu được mọi trạng thái trung gian hay hard delete.

## Phân biệt nguồn và namespace đích

Checkpoint key gồm `[system, database, schema, table]`, được mã hóa JSON trong cột `source_table` của `_ingestion_state`. Mỗi bảng có watermark riêng. Bảng Bronze mới được gắn thuộc tính định danh nguồn để phát hiện việc dùng nhầm cùng đích cho nguồn khác.

Để nạp dataset độc lập, dùng `--namespace`, ví dụ:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/jobs/load_customers_bronze.py \
  --mode full --namespace bronze_lab2
```

Cả bảng dữ liệu và bảng manifest/state sẽ nằm trong namespace đó. Khi chạy các bảng còn lại của cùng dataset, dùng cùng `--namespace`. Nếu đổi server PostgreSQL nhưng vẫn giữ database/schema trùng tên, cũng dùng namespace mới: checkpoint không dùng host/port vì địa chỉ SSH tunnel có thể thay đổi.

Loader transactions cũ ghi key `core_sim.transactions`. Loader mới không dùng lại key thiếu database/system này; lần incremental đầu tiên với key mới sẽ đọc full và append. Với bảng Bronze cũ chưa có thuộc tính định danh nguồn, giữ nguyên nguồn trong `.env` khi nâng cấp; job không thể suy ra database lịch sử từ metadata cũ. Nếu không chắc bảng cũ thuộc nguồn nào, dùng namespace mới.

Nếu bảng Bronze bị xóa nhưng watermark còn, incremental sẽ dừng để tránh dựng lại bảng chỉ với phần dữ liệu gần đây. Dùng `--mode full` để nạp lại toàn bộ cùng nguồn. Nếu nguồn đã được reset hoặc khôi phục từ backup cũ, dùng namespace mới vì watermark cũ có thể vượt thời điểm cập nhật trong bộ dữ liệu được khôi phục.

Manifest mới chỉ chứng nhận các batch do loader mới ghi; dữ liệu transactions cũ chưa có manifest sẽ không được coi là batch đã chấp nhận. Lần full đầu tiên lấy trạng thái hiện tại của nguồn, không tạo lại lịch sử quan sát đã có từ trước.

## Silver current state

[silver_loader.py](jobs/silver_loader.py) đọc các batch có manifest từ Bronze và ghi bốn bảng Iceberg. Job không kết nối lại PostgreSQL. Chạy sau khi Bronze đã có ít nhất một batch được chấp nhận cho mỗi bảng:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/jobs/silver_loader.py \
  --table all --bronze-namespace bronze --silver-namespace silver
```

| Nguồn Bronze | Bảng Silver | Khóa | Phiên bản được giữ |
| --- | --- | --- | --- |
| `customers` | `lakehouse.silver.dim_customers` | `customer_id` | Thời gian quan sát batch mới hơn |
| `merchants` | `lakehouse.silver.dim_merchants` | `merchant_id` | Thời gian quan sát batch mới hơn |
| `accounts` | `lakehouse.silver.dim_accounts` | `account_id` | `updated_at` mới hơn |
| `transactions` | `lakehouse.silver.fact_transactions` | `transaction_id` | `updated_at` mới hơn |

Tên được trim, region được trim/uppercase, UUID chuyển lowercase. Tiền VND dùng `BIGINT`; `occurred_at` vẫn là thời gian nghiệp vụ. Giao dịch `PENDING` và `FAILED` hợp lệ vẫn được giữ; lỗi nghiệp vụ `INVALID_REFUND` không tự biến một dòng thành dữ liệu hỏng. Kiểm tra schema từ chối kiểu tiền float/decimal hoặc timestamp bị đổi kiểu, thay vì ép kiểu làm mất dữ liệu.

Mỗi batch được đọc từ đúng snapshot Iceberg ghi trong manifest, lọc `_batch_id` và kiểm tra provenance/số dòng. Batch chưa có manifest bị bỏ qua. Hai quan sát cùng khóa, cùng phiên bản nhưng khác nội dung bị quarantine; batch cũ không được ghi đè phiên bản mới. `request_id` phải duy nhất giữa các transaction và không được đổi cho transaction đã có.

Các bảng điều khiển:

- `lakehouse.silver._quarantine`: dòng không hợp lệ, JSON gốc, mã lỗi, batch và snapshot nguồn; ID ổn định giúp replay không nhân đôi lỗi.
- `lakehouse.silver._processed_batches`: checkpoint processing riêng với watermark Bronze, kèm fingerprint manifest, số dòng đầu vào/upsert/quarantine. `upsert_rows` là số dòng ghi trong lần xử lý đó, không phải tổng số dòng hợp lệ của nguồn.

Thứ tự commit là **Silver → quarantine → checkpoint**. Nếu ghi lỗi giữa chừng, chạy lại sẽ xử lý batch chưa có checkpoint và merge theo khóa. Batch có lỗi DQ vẫn được đánh dấu đã xử lý sau khi quarantine đã lưu. CLI trả mã `1` nếu có dòng bị quarantine trong batch xử lý ở lần chạy này; batch lịch sử được skip vẫn xuất trong báo cáo nhưng không làm lần chạy mới thất bại. Mã `0` không thay thế việc xem quarantine và chạy quality gate trước Gold.

Chạy lại mặc định chỉ xử lý batch chưa hoàn thành. Để kiểm tra replay một batch đã xử lý:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/jobs/silver_loader.py \
  --table transactions --batch-id '<batch_id_trong_manifest>' --replay
```

Chạy **một writer tại một thời điểm cho cả namespace Silver**; chưa có khóa điều phối. Mỗi Silver namespace gắn với một Bronze namespace và một dataset nguồn. Không chỉnh trực tiếp các bảng Silver/control; để rebuild hoặc đổi quy tắc xử lý, dùng namespace Silver mới và giữ đủ snapshot Bronze cần replay. Snapshot đã hết hạn khiến job dừng, không tự đọc dữ liệu hiện tại để thay thế.

Đây là **current state**: chưa có SCD2, chưa suy ra hard delete từ dòng vắng mặt trong full snapshot. Snapshot rỗng không xóa trạng thái đang có. Các commit trên bảng khác nhau không phải một transaction chung; downstream chỉ sử dụng kết quả sau khi hoàn tất nạp và kiểm tra chất lượng.

## Quality gate Silver

Sau khi dừng simulator, hoàn tất full/reconciliation Bronze và nạp đủ bốn bảng Silver, chạy:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/jobs/silver_quality.py --namespace silver
```

Gate chỉ đọc và cố định snapshot của từng bảng trong báo cáo: kiểm tra uniqueness, chủ sở hữu tài khoản, foreign key, hướng payment/refund thành công, một refund thành công cho mỗi payment và **đối soát số dư từng tài khoản** từ opening balance cộng/trừ giao dịch thành công. Cộng dồn dùng `DECIMAL(38,0)` để tránh tràn `BIGINT`. Có vi phạm thì trả mã `1`; bảng thiếu hoặc binding sai cũng làm job thất bại.

Kiểm tra liên bảng chạy riêng vì bốn lần JDBC không dùng chung snapshot nguồn. Gate không chứng minh được shared source cutoff, không xác minh channel lịch sử của merchant từ dimension hiện tại, và không tự phê duyệt lỗi quarantine lịch sử; các giới hạn này có trong `not_checked` của báo cáo. `PENDING` được đếm riêng để người chạy quyết định nguồn đã ổn định hay chưa.

Xem các batch lỗi và nguyên nhân trong Spark SQL:

```sql
SELECT bronze_table, batch_id, input_rows, upsert_rows, quarantined_rows
FROM lakehouse.silver._processed_batches
ORDER BY processed_at DESC;

SELECT source_table, batch_id, record_id, reason_codes
FROM lakehouse.silver._quarantine;
```

## Gold — daily merchant performance

[gold_daily_merchant.py](jobs/gold_daily_merchant.py) tạo bảng
`lakehouse.gold.daily_merchant_performance`, grain **merchant × ngày nghiệp vụ Việt Nam**.
Chạy từ `batch/infra/`, sau khi hoàn tất Silver; dừng simulator khi reconciliation
và không chạy Silver writer đồng thời với Gold:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/jobs/gold_daily_merchant.py \
  --silver-namespace silver --gold-namespace gold
```

Job cố định snapshot của bốn bảng Silver, chạy 16 kiểm tra chất lượng trên **đúng
các snapshot đó**, kiểm tra binding và checkpoint processing trước khi tính mart.
Quarantine Silver phải rỗng; lỗi lịch sử cũng chặn Gold trong baseline này. Sau khi
sửa quy tắc/nguồn, rebuild Silver trong namespace mới để giữ nguyên audit cũ rồi
chạy Gold với namespace mới tương ứng. Không xóa lỗi audit để vượt gate.
Dòng Silver đã ghi nhưng chưa có checkpoint cũng chặn Gold: retry Silver trước.

| Cột | Định nghĩa |
| --- | --- |
| `business_date` | DATE của `occurred_at` theo `Asia/Ho_Chi_Minh`, không dùng ngày ingest |
| `merchant_id` | PAYMENT: merchant của destination account; REFUND: merchant của source account |
| `payment_count`, `payment_amount_vnd` | Số transaction / tổng VND PAYMENT SUCCEEDED |
| `refund_count`, `refund_amount_vnd` | Số transaction / tổng VND REFUND SUCCEEDED, ghi ngày refund |
| `net_amount_vnd` | Payment amount trừ refund amount; có thể âm khi ngày chỉ có refund |
| `failed_payment_count`, `failed_refund_count` | Số transaction FAILED, không cộng tiền |
| `pending_payment_count`, `pending_refund_count` | Số transaction PENDING, không cộng tiền |
| `transaction_count` | Tổng số transaction mọi trạng thái của merchant/ngày |
| `_input_id`, `_source_snapshots` | Fingerprint và snapshot Silver đầu vào để tái hiện |

Silver bảo đảm transaction ID duy nhất; counts đo transaction, không đo lần gọi
retry request. Các tổng tiền là `DECIMAL(38,0)` để tổng vượt giới hạn BIGINT vẫn
chính xác; overflow làm job thất bại. Merchant không có hoạt động không sinh dòng
0. Chưa join tên/MCC/region vào mart để tránh thể hiện thuộc tính hiện tại như lịch
sử; có thể join dimension hiện tại khi hiển thị, với ý nghĩa được ghi rõ.

Một request FAILED/PENDING có thể sai hướng tài khoản nên không gán được merchant
theo quy tắc trên. Các dòng này vào bucket `merchant_id='__unattributed__'` theo
ngày thay vì bị inner join loại mất. Transaction SUCCEEDED không gán được merchant
làm job thất bại. Quality pass chưa chứng minh shared source cutoff; PENDING vẫn
được báo riêng và không tự chặn Gold.

**Mặc định dùng full recompute.** Không truyền ngày thì mỗi lần job đọc lại toàn bộ fact current state, tính lại mọi merchant/ngày, đối chiếu với một
SQL aggregation riêng trên cùng input, rồi ghi toàn bộ mart bằng một Iceberg
overwrite. Vì vậy late arrival, thay đổi trạng thái/ngày, và nhóm cũ biến mất đều
được sửa; replay không cộng thêm tiền.
[Iceberg mô tả overwrite là thao tác nguyên tử trên bảng](https://iceberg.apache.org/docs/1.9.2/spark-writes/).

### Backfill theo ngày nghiệp vụ

Truyền `--business-date YYYY-MM-DD`, hoặc `--start-date` cùng `--end-date` (gồm cả hai đầu), để chỉ tính lại và thay thế các ngày đó. Giao dịch được gán ngày theo `Asia/Ho_Chi_Minh`.

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/jobs/gold_daily_merchant.py \
  --silver-namespace silver --gold-namespace gold \
  --start-date 2026-11-05 --end-date 2026-11-11
```

- Mặc định đọc snapshot Silver hiện hành và chạy quality gate trên đó. Thêm `--pinned-snapshots '<JSON bốn snapshot>'` để đọc đúng bộ snapshot đã lưu, kể cả khi Silver đã có bản mới hơn. Job kiểm tra từng snapshot tồn tại, và vẫn chạy đủ quality gate. Không dùng chung với `--source-snapshots`.
- Ghi bằng overwrite theo điều kiện ngày, nên ngày không còn giao dịch vẫn bị xóa sạch. Sau commit, job đọc lại snapshot và kiểm tra phần trong phạm vi khớp kết quả đã tính, phần ngoài phạm vi giống hệt snapshot trước khi ghi.
- Ledger ghi `mode: date_range`, khoảng ngày, `slice_row_count`, `slice_totals`, tổng toàn bảng `totals` và `input_ids`. `row_count` của ledger là số dòng cả bảng.
- Mỗi ngày chỉ mang một `_input_id`. `gold_rollups.py` chấp nhận bảng ghép từ nhiều lần backfill nếu mọi ngày nhất quán và khớp ledger. `gold_monthly_top_transactions.py` so từng merchant/ngày với Silver và từ chối chạy khi còn ngày chưa backfill, ví dụ giao dịch đổi ngày nghiệp vụ mà mới backfill một trong hai ngày.
- Chạy lại cùng khoảng ngày và cùng input cho cùng kết quả, không cộng tiền lần hai.

Sau ghi, job đọc lại đúng snapshot output và so với dữ liệu đã kiểm tra, rồi ghi
`lakehouse.gold._materializations`: run ID, input fingerprint, snapshot nguồn,
snapshot output, số dòng và tổng đối soát. Một writer cho mỗi Gold namespace.
Mart và ledger là **hai commit riêng**; nếu crash sau overwrite, dữ liệu mới có
thể đã thấy được nhưng chưa có run hoàn thành. Retry sẽ rebuild, không append
delta. Mỗi lần chạy thành công có một dòng ledger; cùng input có cùng `_input_id`.
Downstream publish dùng `output_snapshot_id` của run hoàn thành, không mặc định
snapshot mới nhất của mart là bản đã được ghi nhận trong ledger. Giữ các snapshot
cần dùng; chưa tự động hóa retention hoặc ClickHouse publication.

Ví dụ Spark SQL:

```sql
SELECT business_date, merchant_id, payment_count, refund_count,
       payment_amount_vnd, refund_amount_vnd, net_amount_vnd,
       failed_payment_count, failed_refund_count
FROM lakehouse.gold.daily_merchant_performance
ORDER BY business_date DESC, merchant_id;

SELECT run_id, input_id, row_count, output_snapshot_id, reconciliation
FROM lakehouse.gold._materializations
ORDER BY completed_at DESC;
```

Để đối chiếu PostgreSQL cùng cutoff, dùng SQL read-only
[daily_merchant_baseline.sql](../../data-source/sql/daily_merchant_baseline.sql).
Runtime test dùng fixture độc lập; nó không thay thế đối chiếu nguồn PostgreSQL
đang dùng, và job Gold không tự kết nối PostgreSQL.

## Gold — tổng quan ngày và xếp hạng tháng

[gold_rollups.py](jobs/gold_rollups.py) đọc snapshot `daily_merchant_performance`
của lần chạy hoàn thành mới nhất trong `gold._materializations`. Hai bảng dùng
cùng snapshot và cộng lại các metric VND nguyên từ bảng merchant/ngày.

| Bảng | Grain | Dùng cho |
| --- | --- | --- |
| `gold.daily_platform_performance` | Một dòng mỗi ngày nghiệp vụ Việt Nam | KPI toàn hệ thống, số merchant có payment thành công, số giao dịch chưa gán merchant |
| `gold.monthly_merchant_performance` | Một dòng mỗi merchant và tháng nghiệp vụ Việt Nam | Xu hướng tháng, số ngày có payment thành công, xếp hạng theo net |

Tổng quan ngày giữ giao dịch thuộc bucket `__unattributed__` để tổng số giao dịch
khớp đầu vào. Bảng tháng chỉ có merchant đã xác định. `business_month` là ngày đầu
tháng. `net_rank` tính bằng `DENSE_RANK` trong từng tháng theo net VND giảm dần.
Merchant có cùng net cùng hạng. Merchant chỉ có FAILED/PENDING vẫn có dòng
chỉ số với hạng NULL. Một merchant chỉ có refund thành công vẫn được xếp hạng.

Cả hai bảng tính `payment_success_rate_pct` từ tổng số đếm của nhóm:
`100 × payment_count / (payment_count + failed_payment_count)`.
PENDING được theo dõi bằng số đếm riêng. Tỷ lệ là NULL khi chưa có payment kết
thúc. Tính lại tỷ lệ từ hai số đếm khi lên grain lớn hơn.

Từ `batch/infra/`, sau khi chạy daily Gold:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/jobs/gold_rollups.py --gold-namespace gold
```

Job kiểm tra số dòng, fingerprint, grain và tổng metric của daily snapshot
so với ledger. Sau khi đối chiếu tổng của cả hai mart, job ghi thay thế toàn bộ
từng bảng, đọc lại snapshot vừa ghi và ghi run vào cùng ledger. Cả hai output
lưu `_source_snapshot_id` và `_input_id` để đối chiếu phiên bản.
Hai bảng có commit riêng. Nếu một lần chạy dừng giữa hai bảng, retry sẽ tính
lại từ snapshot daily đã hoàn thành mà job chọn ở lần chạy lại. Chạy các job
Gold tuần tự cho mỗi namespace.

```sql
SELECT business_date, transaction_count, active_merchant_count,
       payment_success_rate_pct, net_amount_vnd
FROM lakehouse.gold.daily_platform_performance
ORDER BY business_date DESC;

SELECT business_month, merchant_id, net_rank, net_amount_vnd
FROM lakehouse.gold.monthly_merchant_performance
WHERE net_rank <= 10
ORDER BY business_month DESC, net_rank, merchant_id;
```

## Gold — top 10 giao dịch theo tháng

[gold_monthly_top_transactions.py](jobs/gold_monthly_top_transactions.py) tạo
`lakehouse.gold.monthly_top_transactions`. Mỗi dòng là một giao dịch trong top
10 toàn hệ thống của tháng nghiệp vụ Việt Nam. Tháng có ít hơn 10 giao dịch đủ
điều kiện sẽ có ít hơn 10 dòng.

- Xếp PAYMENT và REFUND `SUCCEEDED` chung theo `amount_vnd` giảm dần. Refund
  dùng số tiền dương gốc để thể hiện độ lớn của giao dịch.
- `business_month` là ngày đầu tháng của `occurred_at` theo múi giờ Việt Nam.
- Khi bằng tiền, ưu tiên `occurred_at` sớm hơn rồi đến `transaction_id` tăng dần.
  `ROW_NUMBER` bảo đảm mỗi tháng có tối đa 10 hạng khác nhau.

Job lấy snapshot Silver của facts và accounts từ lần daily Gold đã hoàn thành
gần nhất vì daily Gold đã gộp mất chi tiết từng giao dịch. Job kiểm tra số lượng
và tổng tiền PAYMENT/REFUND thành công khớp với ledger của lần daily Gold đó.
Bảng được tính lại toàn bộ và thay thế trong một Iceberg commit. Ledger lưu lần
chạy hoàn thành sau khi đọc lại snapshot và đối chiếu kết quả vừa ghi.

Chạy từ `batch/infra/` sau khi đã có daily Gold:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/jobs/gold_monthly_top_transactions.py --gold-namespace gold
```

```sql
SELECT business_month, transaction_rank, transaction_id, transaction_type,
       merchant_id, business_date, occurred_at, amount_vnd
FROM lakehouse.gold.monthly_top_transactions
WHERE business_month = DATE '2026-11-01'
ORDER BY transaction_rank;
```

## ClickHouse — phục vụ daily merchant

Stack có ClickHouse **25.8.33.6** (dòng LTS) một node kèm một object storage S3 riêng biệt `clickhouse-s3` (API `127.0.0.1:9002`, Console `127.0.0.1:9003`, bucket `clickhouse-serving`, tách rời hoàn toàn khỏi MinIO `warehouse` của Iceberg). ClickHouse cấu hình sẵn Storage Policy **`s3_cached`** trong [storage.xml](clickhouse/config.d/storage.xml) và [cache_profile.xml](clickhouse/users.d/cache_profile.xml): các part định dạng `MergeTree` được lưu bền vững trên `clickhouse-s3` và đệm qua lớp write-through SSD cache `2 GiB` tại `/var/lib/clickhouse/caches/s3_cache/` trong volume `clickhouse-data`. HTTP ở cổng `127.0.0.1:8123`, native ở `127.0.0.1:9004`. User và mật khẩu lab đặt bằng `CLICKHOUSE_USER` và `CLICKHOUSE_PASSWORD` trong `.env`. Image Spark có thêm ClickHouse JDBC **0.9.9**. Sau khi pull thay đổi này, chạy `docker compose up --build -d`.

[publish_clickhouse.py](jobs/publish_clickhouse.py) đẩy run daily Gold đã hoàn thành mới nhất sang bảng native `<database>.daily_merchant_performance` (mặc định `--storage-policy s3_cached`, có thể chọn `default` nếu muốn ghi thuần đĩa local):

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/jobs/publish_clickhouse.py \
  --gold-namespace gold --clickhouse-database serving --storage-policy s3_cached
```

Trình tự một lần publish:

1. Chọn run hoàn thành mới nhất trong `_materializations`, đọc đúng `output_snapshot_id` của run đó, kiểm tra số dòng và tổng tiền khớp ledger.
2. Tạo bảng staging mới (`MergeTree`, `ORDER BY (business_date, merchant_id)`), Spark ghi qua JDBC.
3. Kiểm tra staging: số dòng, không trùng khóa merchant/ngày, tổng của mọi metric khớp ledger. Spark đọc lại staging và so từng dòng với snapshot Iceberg.
4. Ghi dòng `prepared` vào `<database>._publications` với UUID của staging, rồi `EXCHANGE TABLES` staging với bảng live. Xác nhận bảng live mang UUID staging, ghi dòng `published`, rồi xóa bản cũ.

Lần chạy sau luôn đối chiếu trước. Nếu dòng `prepared` cuối có UUID trùng bảng live, việc đổi bảng đã xảy ra nên job chỉ ghi `published`, không đổi lần nữa. Nếu không trùng, staging chưa bao giờ hiển thị cho người đọc nên job xóa nó và ghi `abandoned`. Nếu snapshot đã được publish, job trả `already_published` và không ghi gì. Job dừng khi bảng live bị đổi ngoài publisher, khi schema lệch, hoặc khi database đang thuộc namespace Gold khác.

Giới hạn: tính nguyên tử chỉ trong một node ClickHouse với database `Atomic`, không phải transaction xuyên Iceberg và ClickHouse. Chạy một publisher cho mỗi database. Bảng được thay thế toàn bộ mỗi lần publish, chưa có incremental.

```sql
SELECT business_date, merchant_id, payment_amount_vnd, refund_amount_vnd, net_amount_vnd
FROM serving.daily_merchant_performance ORDER BY business_date, merchant_id;

SELECT created_at, status, source_snapshot_id, row_count, publish_id
FROM serving._publications ORDER BY created_at DESC;
```

Nghiệm thu ngày 14/12/2026 trên `gold_m4_20261125_c814df6b` → `serving_lab`: 240 dòng, 240 khóa merchant/ngày khác nhau, payment 4.046.349.000, refund 105.230.000, net 3.941.119.000 VND, 31.808 giao dịch, khớp ledger. Chạy lại cùng snapshot trả `already_published`.

Runtime test [test_clickhouse_publish_runtime.py](tests/test_clickhouse_publish_runtime.py) chạy trong container Spark, với database ClickHouse và namespace Gold riêng, dọn sau khi xong. Các ca: publish lần đầu, chạy lại không đổi, snapshot mới, snapshot rỗng, tổng vượt BIGINT, crash trước khi đổi bảng (bảng live giữ nguyên), crash sau khi đổi nhưng trước checkpoint (không đổi ngược), ledger sai, và bảng live bị thay ngoài publisher.

```bash
docker compose exec -T spark-master sh -c 'cat > /tmp/test_clickhouse_publish_runtime.py' \
  < tests/test_clickhouse_publish_runtime.py
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master 'local[2]' /tmp/test_clickhouse_publish_runtime.py
```

## Grafana — dashboard phục vụ phân tích

Stack có Grafana **12.4.17** gắn với plugin chính thức `grafana-clickhouse-datasource@4.25.0` (cài đồng bộ qua `GF_PLUGINS_PREINSTALL_SYNC`). Container lắng nghe trên `127.0.0.1:3001` (đổi qua `GRAFANA_PORT` trong `.env`) để không xung đột với Dagster UI trên cổng `3000`. Chế độ xem ẩn danh (`Viewer`) được bật sẵn cho môi trường học local; tài khoản quản trị mặc định là `admin` / `banking123` (`GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD`).

Cấu hình provisioning tự động nạp từ `batch/infra/grafana/`:

- Datasource [clickhouse.yaml](grafana/provisioning/datasources/clickhouse.yaml) (`uid: banking-clickhouse`) kết nối ClickHouse qua giao thức native TCP (`clickhouse:9000`).
- Dashboard [daily_merchant_performance.json](grafana/dashboards/daily_merchant_performance.json) (`uid: banking-daily-merchant-m5`, trang chủ mặc định khi mở <http://127.0.0.1:3001>) có biến dropdown **`Serving Database` (`$serving_db`)** tự động quét các database ClickHouse đã có bảng `daily_merchant_performance` (bỏ qua các database tạm `serving_test_%`). Nhờ vậy có thể chuyển đổi tức thì giữa `serving`, `serving_lab` hay `serving_<namespace_suffix>` do Dagster publish.
- Khoảng thời gian mặc định là `Last 90 days` theo múi giờ `Asia/Ho_Chi_Minh`. Dashboard hiển thị:
  1. **Freshness & lineage** từ `<database>._publications`: thời điểm publish UTC mới nhất, `publish_id`, `source_snapshot_id` trên Iceberg, `source_run_id`, `live_uuid` và `row_count`.
  2. **KPI tổng hợp** theo khoảng ngày đang chọn: Gross Payment, Total Refunds, Net Revenue (VND) và tỷ lệ thanh toán thành công (%).
  3. **Biểu đồ chuỗi thời gian theo `business_date`**: doanh thu/hoàn tiền/net VND mỗi ngày và số lượng giao dịch theo kết quả (`SUCCEEDED`, `FAILED`, `PENDING`).
  4. **Bảng Top 20 merchant theo Net VND** và **bảng đối soát nền tảng theo ngày** (kèm số phiên bản `_input_id` trên mỗi ngày nghiệp vụ).

Nghiệm thu ngày 16/12/2026 qua API truy vấn `/api/ds/query` của Grafana trên `serving_m4_20261125_c814df6b`: datasource đạt `OK`, cả 11/11 panel trả kết quả khớp **0 VND** với ledger Gold (`240 dòng`, `12 ngày nghiệp vụ`, `20 merchant`, payment `4.046.349.000`, refund `105.230.000`, net `3.941.119.000 VND`, `publish_id = bccdd65280e244c492e5f714c4bfe1d7`).

## Benchmark — Spark SQL (Iceberg) vs. ClickHouse native

[benchmark_serving.py](jobs/benchmark_serving.py) chạy cùng ba truy vấn chuẩn (`count_sum`, `top_merchants`, `date_range`) trên đúng `output_snapshot_id` đã hoàn thành của bảng Gold Iceberg và bản đã publish trong ClickHouse, xác nhận khớp kết quả **0 VND** trước khi đo latency cold/warm, `system.query_log`, dung lượng lưu trữ và chi phí publish:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/jobs/benchmark_serving.py \
  --gold-namespace gold --clickhouse-database serving \
  --iterations 7 --measure-publish
```

Số liệu lần chạy thực tế, giải thích hành vi `index_granularity` của khóa sắp xếp `ORDER BY (business_date, merchant_id)`, overhead file nhỏ trên Parquet/MinIO và phân tích điểm hòa vốn của lớp Serving được ghi riêng tại [BENCHMARK_SERVING.md](BENCHMARK_SERVING.md).

## Kiểm thử code và nghiệm thu runtime

Từ root repo, với Python 3.10+ và pytest đã cài:

```bash
python -m pytest batch/infra/tests -q
```

Bộ test nhanh kiểm tra Bronze lifecycle, manifest/fingerprint Silver, schema và các quy tắc đối soát. Test runtime Silver mặc định được skip trong pytest; chạy riêng trên Spark/Iceberg thật bằng lệnh sau (từ `batch/infra/`):

```bash
docker compose exec -T spark-master sh -c 'cat > /tmp/test_silver_runtime.py' \
  < tests/test_silver_runtime.py
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master 'local[2]' /tmp/test_silver_runtime.py
```

Script tạo namespace riêng `silver_test_b_<uuid>` và `silver_test_s_<uuid>`, dùng dữ liệu tổng hợp rồi xóa đúng các bảng/namespace do test tạo. Không đọc PostgreSQL hoặc bảng nghiệp vụ hiện có. Các ca kiểm thử gồm accepted manifest, replay không lùi trạng thái, quarantine không trùng, snapshot rỗng, conflict cùng phiên bản, request ID trùng, thiếu snapshot, sai nguồn, lỗi trước checkpoint và quality gate bốn bảng. Đây là kiểm chứng Silver trên Iceberg; nghiệm thu JDBC từ nguồn thực vẫn cần quy trình bên dưới.

Test Gold dùng cùng fixture Bronze/Silver và namespace `gold_test_<uuid>` riêng.
Copy cả hai file vào cùng thư mục container rồi chạy:

```bash
docker compose exec -T spark-master sh -c 'cat > /tmp/test_silver_runtime.py' \
  < tests/test_silver_runtime.py
docker compose exec -T spark-master sh -c 'cat > /tmp/test_gold_runtime.py' \
  < tests/test_gold_runtime.py
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master 'local[2]' /tmp/test_gold_runtime.py
```

Các ca kiểm thử Gold có expected metric cụ thể: UTC sát nửa đêm Việt Nam,
payment ngày D/refund ngày D+1, FAILED/PENDING, unknown merchant, replay,
late arrival, nhóm ngày cũ biến mất, gate chặn publication, snapshot input cố
định, crash trước ledger, tổng tiền vượt BIGINT và empty input xóa các nhóm cũ. Test dọn đúng namespace
do nó tạo; không ghi vào dataset đang dùng. Test backfill kiểm tra thêm: một ngày khớp full rebuild, retry và đọc snapshot đã ghim sau khi Silver tiến lên, giao dịch đến muộn, giao dịch đổi ngày làm ngày cũ rỗng, và Top 10 từ chối chạy cho đến khi backfill đủ cả hai ngày.

Kiểm thử rollups dùng script riêng để kiểm tra tỷ lệ, đồng hạng, replay và
chọn đúng snapshot đã hoàn thành:

```bash
docker compose exec -T spark-master sh -c 'cat > /tmp/test_gold_rollups_runtime.py' \
  < tests/test_gold_rollups_runtime.py
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master 'local[2]' /tmp/test_gold_rollups_runtime.py
```

**CI.** [batch-smoke.yml](../../.github/workflows/batch-smoke.yml) chỉ chạy test nhanh. [batch-integration.yml](../../.github/workflows/batch-integration.yml) chạy riêng ba nhóm kiểm tra chậm: xác thực contracts bằng [validate_contracts.py](../../contracts/validate_contracts.py), test simulator trên PostgreSQL service container, và bốn test runtime Spark/Iceberg trên stack Docker Compose. Workflow này chạy khi có thay đổi trong `contracts/`, `data-source/` hoặc `batch/infra/`, và có thể chạy tay. Chưa có lần chạy thật trên GitHub nào được ghi nhận.

Khi stack chạy, dùng namespace thử nghiệm và chạy tuần tự: full bốn bảng → kiểm tra manifest/số dòng → sửa tên merchant hoặc region customer → full lại hai dimension → sinh giao dịch simulator → incremental accounts/transactions. Chạy lại để quan sát overlap, kiểm tra số dư VND vẫn là `BIGINT`, các trường chủ tài khoản null vẫn được giữ, và watermark riêng cho từng bảng. Dừng simulator trong lúc đối soát liên bảng. Với snapshot rỗng, dùng một schema nguồn thử nghiệm đầy đủ DDL nhưng chưa seed; không xóa dữ liệu đang dùng để thử.

## Xem kết quả

Mở Spark SQL:

```bash
docker compose exec spark-master /opt/spark/bin/spark-sql
```

```sql
SHOW TABLES IN lakehouse.bronze;

SELECT batch_id, source_key, target_table, mode, row_count,
       observed_at, completed_at, snapshot_id, watermark
FROM lakehouse.bronze._ingestion_batches
ORDER BY observed_at DESC, completed_at DESC;

SELECT source_table, watermark, updated_at
FROM lakehouse.bronze._ingestion_state
ORDER BY source_table;
```

Đối chiếu số dòng của từng batch accounts với manifest:

```sql
SELECT b.batch_id, b.mode, b.row_count AS extracted_rows,
       COUNT(a._batch_id) AS bronze_rows
FROM lakehouse.bronze._ingestion_batches b
LEFT JOIN lakehouse.bronze.accounts a ON a._batch_id = b.batch_id
WHERE b.target_table = 'lakehouse.bronze.accounts'
GROUP BY b.batch_id, b.mode, b.row_count, b.observed_at
ORDER BY b.observed_at DESC;
```

Đọc snapshot customers gần nhất bằng manifest; snapshot rỗng sẽ trả về 0 dòng:

```sql
WITH latest_batch AS (
  SELECT batch_id
  FROM lakehouse.bronze._ingestion_batches
  WHERE target_table = 'lakehouse.bronze.customers'
  ORDER BY observed_at DESC, completed_at DESC
  LIMIT 1
)
SELECT c.*
FROM lakehouse.bronze.customers c
JOIN latest_batch b ON c._batch_id = b.batch_id;
```

## Kết nối PostgreSQL qua SSH tunnel

Tunnel phải đang chạy trước khi submit job. Container kết nối tới `host.docker.internal:<SOURCE_PG_PORT>`; mặc định port là `15432`. Địa chỉ này trỏ về host Docker, khác với `localhost` trong container. Đảm bảo cả driver và worker truy cập được tunnel; trên Linux cần host-gateway mapping và địa chỉ lắng nghe của tunnel phù hợp mạng Docker. Credentials để trong `.env`, không ghi vào code hoặc commit lên Git.

## Dừng và reset

```bash
docker compose down
```

Các named volume giữ object MinIO và catalog qua lần dừng này. Lệnh sau xóa cả dữ liệu và metadata lakehouse local:

```bash
docker compose down -v
```
