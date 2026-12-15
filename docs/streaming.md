# Chạy streaming transaction và feedback

Thực hiện các lệnh PowerShell tại thư mục `C:\fraud-detection-system`. Docker Desktop cần đang hoạt động và môi trường `.venv` cần có các dependency đã khai báo trong `pyproject.toml`.

```text
Producer chung → Kafka fraud.events → Spark Bronze → Spark Silver
   Terminal 3                          Terminal 1     Terminal 2
```

Một lệnh producer phát cả transaction và feedback. Hai terminal Spark chạy liên tục để xử lý dữ liệu. Airflow chỉ phục vụ historical bootstrap, không cần trigger DAG cho luồng này.

## 1. Cấu hình replay

Đặt các giá trị sau trong `.env` để mô phỏng ngày 01/06/2018 ở tốc độ 450 lần.

```dotenv
FDH_DATASET_PATH=data/raw/simulated-data-raw
FDH_REPLAY_DATE=2018-06-01
FDH_REPLAY_END_DATE=2018-06-01
FDH_RECORD_LIMIT=
REPLAY_MODE=event_time
REPLAY_SPEED_FACTOR=450
FDH_PUBLISH_RATE=100
FEEDBACK_DELAY_DAYS=7
KAFKA_BOOTSTRAP_SERVERS=localhost:19092
KAFKA_EVENTS_TOPIC=fraud.events
```

Giữ các thông tin đăng nhập và cấu hình hạ tầng hiện có. Các cổng trong hướng dẫn sử dụng giá trị hiện tại của project.

CLI ghi đè giá trị mặc định trong `.env`. Biến môi trường đã đặt trong terminal cũng được ưu tiên hơn `.env`. `FDH_PUBLISH_RATE` chỉ áp dụng cho `fixed_rate`. Để trống `FDH_REPLAY_END_DATE` thì producer chỉ chạy ngày bắt đầu. Ngày kết thúc được tính trọn ngày, với khoảng mô phỏng dạng `[00:00 ngày bắt đầu, 00:00 ngày sau ngày kết thúc)`.

Producer tự tìm hai file raw cho ví dụ này.

```text
data/raw/simulated-data-raw/2018-06-01.pkl   transaction
data/raw/simulated-data-raw/2018-05-25.pkl   feedback
```

Chỉ dùng pickle từ nguồn tin cậy. Giữ `FDH_RECORD_LIMIT` trống khi phát chung feedback.

## 2. Khởi động hạ tầng

```powershell
docker compose up -d broker minio spark-master spark-worker
docker compose ps
```

Compose sẽ khởi động các service phụ thuộc. Kiểm tra broker, MinIO và Spark Worker hoạt động trước khi chạy job. Nếu thay đổi biến môi trường được truyền vào container, chạy lại lệnh `up -d` để áp dụng cấu hình.

## 3. Terminal 1 chạy Kafka → Bronze

```powershell
docker compose exec -u spark spark-master /opt/spark/bin/spark-submit --conf spark.cores.max=1 /opt/spark-apps/ingestion_job.py
```

Job này mở hai query riêng, đọc cùng topic `fraud.events` và định tuyến theo `event_type`. Giữ terminal mở. Lần đầu Spark có thể cần tải các JAR đã cấu hình.

Transaction tiếp tục sử dụng checkpoint `bronze-transaction`. Feedback sử dụng checkpoint mới `bronze-feedback` và đọc từ offset sớm nhất còn được Kafka lưu trong lần khởi tạo đầu tiên. Những lần sau, mỗi query tiếp tục từ checkpoint của nó.

## 4. Terminal 2 chạy Bronze → Silver

```powershell
docker compose exec -u spark spark-master /opt/spark/bin/spark-submit --conf spark.cores.max=1 /opt/spark-apps/silver_job.py
```

Job này xử lý cả transaction và feedback, mỗi nhánh có checkpoint riêng. Hai Spark job được giới hạn một core mỗi job để chia sẻ Worker hai core hiện tại.

Silver yêu cầu cả hai Bronze sink đã có `_spark_metadata`. Nếu đây là lần đầu tạo `bronze/feedback/`, chạy producer ở bước 5 sau khi Terminal 1 đã sẵn sàng. Chờ Bronze ghi batch đầu tiên rồi chạy Terminal 2. Silver sẽ đọc dữ liệu Bronze đã được commit, kể cả dữ liệu ghi trước khi Silver khởi động.

Nếu gặp lỗi `Bronze source must be the committed Spark sink root with _spark_metadata`, chờ Bronze khởi tạo đủ hai sink rồi chạy lại lệnh Silver. Không xóa checkpoint để xử lý lỗi này.

## 5. Terminal 3 phát transaction và feedback

Với cấu hình `.env` ở bước 1, chỉ cần một lệnh.

```powershell
.\.venv\Scripts\python.exe src/fraud_detection/producers/transaction_producer.py --with-feedback
```

Hai lựa chọn đầy đủ bên dưới giúp ghi đè mode khi cần. Chọn một lệnh cho mỗi lần replay.

### Event-time 450 lần

```powershell
.\.venv\Scripts\python.exe src/fraud_detection/producers/transaction_producer.py --mode event_time --speed-factor 450 --date 2018-06-01 --end-date 2018-06-01 --with-feedback
```

Producer giữ khoảng cách timestamp gốc và chia cho 450. Một ngày đầy đủ tương đương 192 giây thực, thời gian hoàn thành phụ thuộc timestamp cuối cùng và tốc độ xử lý. Giao dịch giữ nguyên `transaction_time`. `emitted_at` là thời gian thực lúc phát. Thời gian mô phỏng được ghi trong log.

### Fixed-rate 100 transaction mỗi giây

```powershell
.\.venv\Scripts\python.exe src/fraud_detection/producers/transaction_producer.py --mode fixed_rate --rate 100 --date 2018-06-01 --end-date 2018-06-01 --with-feedback
```

Feedback được phát khi tiến trình thời gian giao dịch đạt `available_at`. Feedback không tính vào giới hạn 100 transaction mỗi giây. Các feedback còn lại trong ngày được phát sau transaction cuối cùng.

### Chỉ phát transaction

Bỏ `--with-feedback` để giữ cách sử dụng transaction-only.

```powershell
.\.venv\Scripts\python.exe src/fraud_detection/producers/transaction_producer.py
```

Không chạy `feedback_producer.py` riêng. Module này cung cấp bộ sinh sự kiện cho producer chung.

## 6. Ý nghĩa của độ trễ feedback

Transaction và feedback dùng chung đồng hồ, hệ số tăng tốc và `run_id` trong một tiến trình. Transaction được lập lịch theo `transaction_time`, feedback theo `available_at = transaction_time + 7 ngày`. Các sự kiện trùng timestamp được phát transaction trước, rồi feedback. Trong mỗi loại, dữ liệu được sắp theo timestamp và transaction ID.

| Thời gian mô phỏng | Transaction phát | Feedback phát |
|---|---|---|
| 01/06 10:30 | Giao dịch 01/06 10:30 | Nhãn giao dịch 25/05 10:30 |
| 08/06 10:30 | Giao dịch 08/06 10:30 | Nhãn giao dịch 01/06 10:30 |

Replay riêng ngày 01/06 sẽ phát 9.558 transaction của 01/06 và 9.617 feedback của 25/05 với bộ raw hiện tại. Feedback có `available_at < 2018-06-01 00:00:00` thuộc bootstrap lịch sử và được loại khỏi producer streaming.

Producer đọc từng ngày, giữ cùng gốc thời gian qua nửa đêm. Có thể mở rộng `--end-date` khi chủ động muốn replay nhiều ngày và có đủ file nguồn. Hướng dẫn này chỉ chạy một ngày.

## 7. Theo dõi kết quả

Log producer định kỳ và dòng `summary` ghi mode, run ID, khoảng mô phỏng, thời gian mô phỏng hiện tại, số queued, số delivered, throughput, scheduling lag và lỗi delivery. Queued là số đã đưa vào hàng đợi client. Delivered là số Kafka xác nhận thành công. Khi hoàn tất thành công, hai bộ đếm cần khớp và `errors=0`.

Kafka không đảm bảo thứ tự toàn cục giữa các partition, dù producer gửi theo thứ tự mô phỏng.

Mở MinIO Console tại `http://localhost:19001`, đăng nhập bằng cấu hình hiện tại và kiểm tra các prefix sau. Partition feedback lấy ngày từ `available_at`.

```text
bronze/transaction/event_date=2018-06-01/
bronze/feedback/event_date=2018-06-01/
silver/transaction/event_date=2018-06-01/
silver/feedback/event_date=2018-06-01/
silver/quarantine/transaction/
silver/quarantine/feedback/
```

Quarantine có thể không có file khi không có bản ghi lỗi. Dữ liệu lịch sử vẫn nằm tại `historical/transaction/` và `historical/feedback/`.

Checkpoint nằm trong volume bền vững được mount vào `/opt/spark/checkpoints/`.

```text
bronze-transaction/
bronze-feedback/
silver-transaction/
silver-feedback/
```

Silver feedback khử trùng theo `run_id` và `event_id` qua các micro-batch. Nhãn xung đột được đưa vào quarantine, còn Silver append giữ bản ghi hợp lệ đã ghi trước đó. Trạng thái deduplication và phát hiện xung đột hiện không hết hạn nên tăng dần theo dữ liệu.

## 8. Dừng và chạy lại

1. Chờ producer kết thúc hoặc nhấn `Ctrl+C` ở Terminal 3. Producer cố flush các sự kiện đã xếp hàng.
2. Giữ hai Spark job chạy đến khi xử lý hết dữ liệu và commit batch cuối.
3. Nhấn `Ctrl+C` ở Terminal 2 và Terminal 1 nếu muốn dừng Spark job.

Lần sau khởi động lại hai Spark job bằng các lệnh cũ. Chúng tiếp tục từ checkpoint. Nếu job đã chạy, chỉ cần chạy producer.

Chạy lại producer sẽ replay từ đầu khoảng ngày được chọn. Mặc định mỗi lần có `run_id` mới nên Silver xem là phiên replay mới. Có thể truyền `--run-id` giống phiên trước để giữ định danh sự kiện ổn định khi chủ động phát lại cùng dữ liệu.

```powershell
.\.venv\Scripts\python.exe src/fraud_detection/producers/transaction_producer.py --with-feedback --run-id ten-phien-replay
```

Cùng run ID giúp Silver khử trùng, nhưng Kafka và Bronze vẫn nhận các lần gửi lại. Producer hiện chưa lưu vị trí tiến trình để resume chính xác sau khi dừng giữa chừng. Không xóa volume, checkpoint hoặc reset offset để chạy lại.

## 9. Phạm vi đã xác minh

Đã kiểm thử đồng hồ giả lập trên hai file raw 01/06 và 25/05 với 450 lần, tổng 19.175 sự kiện. Đã kiểm tra fixed-rate, thứ tự khi trùng timestamp, khoảng thời gian qua nửa đêm bằng fixture và payload transaction không chứa nhãn.

Đã chạy Spark Structured Streaming trong container với Parquet và checkpoint tạm để kiểm tra routing, validation, deduplication, nhãn xung đột và restart. Chưa thực hiện replay end-to-end vào Kafka và MinIO hiện tại của người dùng. Các lệnh trong hướng dẫn sẽ ghi dữ liệu thật khi người dùng chạy.
