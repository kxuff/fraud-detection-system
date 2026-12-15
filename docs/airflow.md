# Chạy luồng Airflow bootstrap lịch sử

Thực hiện các lệnh PowerShell tại thư mục gốc repository.

## 1. Có cần khởi động lại Docker không?

Không cần restart Docker Desktop nếu Docker đang chạy. Chỉ cần build và khởi động service Airflow bằng Docker Compose. Không cần `.venv` cho luồng này.

- Lần đầu hoặc khi sửa `Dockerfile.airflow`: dùng `up -d --build --wait airflow` như bên dưới.
- Khi sửa `.env` hoặc cấu hình Compose: chạy lại `docker compose --profile batch up -d --wait airflow` để cập nhật container. `restart` đơn thuần không nạp lại biến môi trường.
- Khi sửa DAG hoặc code Python: các thư mục đã được mount vào container; Airflow sẽ đọc lại DAG. Những thay đổi code áp dụng cho job mới; tránh sửa code khi job đang chạy.

Không cần dừng hay tạo lại các service streaming đang hoạt động.

## 2. Chuẩn bị cấu hình và dữ liệu

Giữ nguyên các cấu hình hiện có trong `.env`, bổ sung các biến sau nếu chưa có:

```dotenv
AIRFLOW_UI_PORT=18088
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=
AIRFLOW_SECRET_KEY=
FDH_HISTORY_DATASET_PATH=./data/raw/simulated-data-raw
HISTORY_START_DATE=2018-04-01
HISTORY_END_DATE=2018-05-31
```

Điền mật khẩu riêng vào `AIRFLOW_ADMIN_PASSWORD` và một chuỗi ngẫu nhiên dài vào `AIRFLOW_SECRET_KEY`. Giữ secret ổn định giữa các lần chạy. Không commit `.env`. Mật khẩu admin chỉ được dùng khi tạo tài khoản lần đầu; sửa biến này không đổi mật khẩu tài khoản đã tồn tại.

Thư mục `FDH_HISTORY_DATASET_PATH` phải chứa các file pickle FDH **đáng tin cậy**, tên `YYYY-MM-DD.pkl`, đầy đủ cho khoảng ngày yêu cầu. Container mount thư mục này ở chế độ chỉ đọc tại `/opt/fdh-history`. Pickle có thể thực thi code khi được đọc; không dùng file từ nguồn chưa xác minh.

Ngày bắt đầu và kết thúc đều được tính. Mặc định có 61 ngày, từ 01/04 đến 31/05/2018. Ngày kết thúc phải trước 01/06/2018, là ngày bắt đầu streaming. Job sẽ báo lỗi nếu thiếu file hoặc dữ liệu ngày không hợp lệ.

## 3. Khởi động và kiểm tra DAG

```powershell
docker compose --profile batch config --quiet
docker compose --profile batch up -d --build --wait airflow
docker compose --profile batch ps
docker compose exec airflow airflow dags list-import-errors
docker compose exec airflow airflow dags list
```

Compose sẽ khởi động các dependency hiện có: Spark, MinIO và Kafka theo cấu hình repository. Batch không gửi dữ liệu lịch sử qua Kafka. Lần đầu Spark có thể cần tải các JAR dependency qua Internet.

Mở http://localhost:18088 (hoặc cổng `AIRFLOW_UI_PORT` đã cấu hình), đăng nhập bằng tài khoản trong `.env`. DAG `historical_ingestion` có ba task: `validate_source_file` → `ingest_bronze` → `transform_silver`.

Airflow dùng một service với SQLite và SequentialExecutor cho môi trường local. Database và log nằm trên volume `airflow_state`.

## 4. Trigger thủ công

DAG không có lịch tự động, không catchup và mặc định bị pause khi mới tạo. Khởi động service không tự tải dữ liệu lịch sử.

Để chạy toàn bộ khoảng ngày mặc định trong `.env`:

```powershell
docker compose exec airflow airflow dags unpause historical_ingestion
docker compose exec airflow airflow dags trigger historical_ingestion
```

Để thử một ngày trước, dùng giao diện Airflow: mở DAG, chọn **Trigger DAG**, đặt `start_date` và `end_date` cùng là `2018-04-01`, rồi trigger. Có thể đặt khoảng ngày khác tại đây mà không sửa `.env` hay restart container.

Mỗi lần trigger tạo một DAG run. DAG chỉ chạy tối đa một run và một task cùng lúc. `validate_source_file` kiểm tra tất cả file nguồn, schema, ngày và ID trước khi ghi dữ liệu. `ingest_bronze` ghi và commit Bronze từng ngày. `transform_silver` đọc Bronze đã commit để tạo Silver/quarantine. Hai task xử lý dữ liệu gọi `spark-submit` đồng bộ và truyền lỗi của Spark về Airflow. Mỗi task retry tối đa 2 lần, cách nhau 2 phút; timeout là 6 giờ.

## 5. Theo dõi và kiểm tra kết quả

```powershell
docker compose logs -f --tail 100 airflow
docker compose exec airflow airflow dags list-runs -d historical_ingestion
```

Trong UI, mở DAG run → task cần theo dõi → Logs để xem tiến độ và trạng thái từng ngày. Chỉ coi hoàn tất khi DAG run chuyển sang `success`.

Luồng xử lý:

```text
FDH local pickle → MinIO Bronze → Spark normalization → Silver + quarantine
```

Các đường dẫn:

| Dữ liệu | Đường dẫn |
|---|---|
| Bronze lịch sử | `s3a://bronze/historical/transaction/` |
| Silver lịch sử | `s3a://silver/historical/transaction/` |
| Quarantine lịch sử | `s3a://silver/historical/quarantine/transaction/` |
| Kế hoạch và fingerprint nguồn | `s3a://bronze/historical/transaction/_plans/YYYY-MM-DD.json` |
| Marker Bronze hoàn tất | `s3a://bronze/historical/transaction/_commits/YYYY-MM-DD.json` |
| Marker Silver hoàn tất | `s3a://silver/historical/transaction/_commits/YYYY-MM-DD.json` |

Bronze và Silver có một object `event_date=YYYY-MM-DD/part-00000.parquet` cho mỗi ngày, chứa nhiều giao dịch. Quarantine chỉ tạo object khi có bản ghi lỗi; ngày không có lỗi chỉ ghi count bằng `0` trong marker. Các file quarantine rỗng đã tạo trước thay đổi này được giữ nguyên. Kiểm tra counts trong marker để biết số dòng Bronze, Silver và quarantine.

Các prefix này tách biệt với sink streaming `bronze/transaction/` và `silver/transaction/`. Batch không chỉnh sửa `_spark_metadata` hay checkpoint streaming. Kafka provenance và thời gian phát event không có trong nguồn lịch sử được giữ null. Nhãn `TX_FRAUD`, `TX_FRAUD_SCENARIO` và feature tính sẵn không đi vào payload Bronze/Silver.

## 6. Chạy lại sau lỗi

Sau khi sửa nguyên nhân, clear task bị lỗi trong UI để chạy lại, hoặc trigger một DAG run mới với cùng khoảng ngày. Nếu chỉ `transform_silver` lỗi, có thể retry riêng task này, không cần đọc lại pickle hoặc ingest Bronze.

- Ngày đã có marker hoàn tất được bỏ qua sau khi kiểm tra fingerprint và object.
- Ngày dở dang tiếp tục ghi các object còn thiếu; object đã tồn tại được giữ nguyên.
- PUT có điều kiện và tên object cố định ngăn retry tạo thêm file trùng.
- Nếu file nguồn đã thay đổi sau khi tạo kế hoạch, job từ chối thay thế dữ liệu. Kiểm tra lại đúng bộ nguồn ban đầu trước khi retry; không tự xóa marker để ép chạy.

Không xóa bucket, checkpoint, `_spark_metadata` hoặc chạy `docker compose down -v` để xử lý lỗi.

Lỗi thường gặp:

| Biểu hiện | Kiểm tra |
|---|---|
| Airflow restart liên tục | Hai biến mật khẩu/secret đã được điền trong `.env`; xem container log |
| Thiếu file FDH | Mount nguồn và file `YYYY-MM-DD.pkl` cho toàn bộ khoảng ngày |
| Không thấy DAG | Chạy `list-import-errors`, kiểm tra mount `dags` |
| Run ở trạng thái queued | DAG đã unpause; scheduler hoạt động; không có run trước đang chạy |
| Spark chờ executor | Spark worker healthy và còn CPU/RAM cho batch |
| Không tải được JAR | Kết nối Internet của container tới Maven |

## 7. Dừng Airflow

Sau khi job kết thúc:

```powershell
docker compose stop airflow
```

Lệnh này giữ database/log và không dừng các service streaming khác. Khi cần chạy lại, dùng `docker compose --profile batch up -d --wait airflow`.

Luồng này chỉ bootstrap giao dịch. Nó không huấn luyện/export B11 và không ingest feedback. Các terminal-risk feature của B11 trong tương lai cần nhãn lịch sử với độ trễ 7 ngày; dữ liệu nhãn đó chưa được luồng này cung cấp.
