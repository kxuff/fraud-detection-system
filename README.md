# Phát hiện gian lận thời gian thực dựa trên biểu diễn đặc trưng

Bộ khung kho mã nguồn cho khóa luận tốt nghiệp, sử dụng dữ liệu giao dịch mô phỏng của Fraud Detection Handbook. Kho mã có cấu hình hạ tầng Docker; producer, Spark job và logic nghiệp vụ hiện vẫn là các tệp giữ chỗ, chưa thể chạy pipeline đầu cuối.

## Các mốc thời gian và thời điểm nhãn khả dụng

Các ngày dưới đây thuộc thời gian mô phỏng, không phải thời gian thực chạy chương trình. Các khoảng ngày bao gồm cả ngày bắt đầu và ngày kết thúc.

| Giai đoạn                                 | Thời gian mô phỏng |
| ----------------------------------------- | ------------------ |
| Bắt đầu dữ liệu lịch sử                   | 01/04/2018         |
| Giao dịch dùng cho huấn luyện ban đầu     | 01–07/05/2018      |
| Giao dịch dùng cho kiểm định (validation) | 15–21/05/2018      |
| Bắt đầu phát lại giao dịch theo luồng     | 01/06/2018         |

Nhãn khả dụng đúng bảy ngày mô phỏng sau mỗi giao dịch. Chỉ được sử dụng nhãn khi `transaction_time + label_delay <= cutoff`. Các nhãn cuối cùng của tập huấn luyện ban đầu khả dụng vào ngày 14/05; các nhãn cuối cùng của tập kiểm định khả dụng vào ngày 28/05, tại giờ tương ứng của giao dịch. Huấn luyện, kiểm định, xây dựng đặc trưng và đánh giá đều phải tuân thủ thời điểm khả dụng này để tránh rò rỉ thông tin từ tương lai.

Quá trình nạp dữ liệu lịch sử cung cấp trạng thái trước khi bắt đầu phát lại. Đặc trưng lịch sử chỉ được sử dụng thông tin đã khả dụng tại thời điểm mô phỏng của từng giao dịch. Hai producer phải dùng chung đồng hồ mô phỏng và tốc độ phát lại: producer giao dịch phát sự kiện không chứa nhãn gian lận, còn producer phản hồi phát nhãn khi đến thời điểm khả dụng. Vì vậy, phản hồi có thể bao gồm các giao dịch lịch sử có nhãn khả dụng sau khi bắt đầu phát lại. Các trường dữ liệu chỉ phục vụ nhãn không được đưa vào sự kiện giao dịch hoặc đặc trưng dùng để suy luận. Giữ mã định danh giao dịch trong cả hai luồng để ghép dự đoán đã lưu với phản hồi đến trễ.

## Luồng dữ liệu dự kiến

1. Hai producer Python cùng gửi vào `fraud.events`: giao dịch không chứa nhãn và phản hồi chỉ khi nhãn đã khả dụng theo đồng hồ mô phỏng.
2. Spark ingestion chỉ đọc `fraud.events` và lưu sự kiện thô cùng metadata Kafka vào MinIO Bronze (`s3a://bronze/events`).
3. Spark downstream đọc Bronze từ MinIO, kiểm tra và chuẩn hóa vào Silver (`s3a://silver/events`), sau đó tính đặc trưng và suy luận. Gold lưu đặc trưng tại `s3a://gold/features`, dự đoán tại `s3a://gold/predictions` và dữ liệu đã chuẩn bị cho huấn luyện. Checkpoint được lưu riêng cho từng truy vấn. Phản hồi cập nhật trạng thái nhãn và kết quả đánh giá, không phải giao dịch mới và không tự kích hoạt dự đoán mới.
4. Dự đoán có thể được ghi trực tiếp vào PostgreSQL để phục vụ Streamlit, cùng cảnh báo, phản hồi và kết quả đánh giá khi triển khai; không cần topic Kafka trung gian cho đặc trưng hoặc dự đoán.
5. Streamlit đọc kết quả đã lưu để hiển thị dự đoán, cảnh báo và các chỉ số đánh giá. Việc suy luận thuộc pipeline xử lý luồng.
6. Airflow điều phối nạp dữ liệu lịch sử, huấn luyện ban đầu và huấn luyện lại hằng tuần. Mỗi lần huấn luyện phải có thời điểm chốt dữ liệu (cutoff) rõ ràng và chỉ sử dụng nhãn đã khả dụng tại thời điểm đó. Chỉ đánh giá dự đoán bằng phản hồi đã khả dụng tại thời điểm chốt đánh giá; không xem giao dịch chưa có nhãn là giao dịch không gian lận.

Giá trị đặc trưng được cập nhật liên tục khi có giao dịch và phản hồi đủ điều kiện. Trong giai đoạn đầu, huấn luyện lại hằng tuần sử dụng lại tập đặc trưng đã chọn ngoại tuyến và huấn luyện lại mô hình trên dữ liệu đủ điều kiện, thay vì chọn tập đặc trưng mới mỗi tuần. Các thử nghiệm ngoại tuyến sau này có thể thay thế tập đặc trưng và cập nhật phiên bản tương ứng.

## Kafka topic and event contract

`fraud.events` is the only automatically initialized business topic: one partition,
replication factor 1 for the initial single broker. `kafka-init.sh` uses
`--if-not-exists` and only creates/describes this topic. Broker automatic topic
creation remains disabled. Kafka internal topics are managed by Kafka and must
not be modified or deleted. Existing unused topics and their messages remain
untouched until manually removed; initialization does not migrate or resize an
existing `fraud.events` topic.

Both producers and Bronze ingestion use `KAFKA_EVENTS_TOPIC=fraud.events` from
the environment when implemented. This replaces `KAFKA_TRANSACTIONS_TOPIC`;
configuration loading is still a placeholder. Host clients use
`KAFKA_BOOTSTRAP_SERVERS` from `.env`; Docker clients use `broker:29092`.

Messages use JSON values and the string representation of `terminal_id` as the
Kafka key for **both** event types. Keep the project's lowercase field names and
map dataset column names at the producer boundary; do not copy entire dataset rows.

| Fields                                         | Contract                                                                                                                                                                         |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `event_id`, `event_type`, `run_id`             | Required on every event. `event_type` is `transaction` or `feedback`. Keep `event_id` stable on retries and distinct for the two events; both producers share a replay `run_id`. |
| `transaction_id`, `customer_id`, `terminal_id` | Required original identifiers on both event types; preserve matching values so feedback joins stored predictions by run and transaction.                                         |
| `transaction_time`                             | Required original dataset transaction timestamp on both event types, including feedback.                                                                                         |
| `emitted_at`                                   | Required actual wall-clock publishing timestamp on both event types, for latency measurement. Never substitute simulated time.                                                   |
| `amount`                                       | Required additional field for `event_type=transaction`.                                                                                                                          |
| `actual_label`, `available_at`                 | Required additional fields for `event_type=feedback`. Map the true dataset label to `actual_label`; `available_at = transaction_time + feedback.label_delay_days`.               |

Use consistent ISO 8601 timestamps, an explicit common timezone for simulated
timestamps, and UTC for wall-clock `emitted_at`. Transaction payloads contain only
the common fields plus `amount`: never `actual_label`, `TX_FRAUD`,
`TX_FRAUD_SCENARIO`, or precomputed dataset features. Feedback payloads contain
the common fields plus `actual_label` and `available_at`.

`feedback.label_delay_days` in `configs/development.yaml` defaults to **7 simulated
days**. The feedback producer may publish only when the shared simulated clock
reaches `available_at`, including eligible historical transactions. Preserve
`transaction_time`; neither `available_at` nor `emitted_at` replaces it. Downstream
processing must branch on `event_type`: feedback updates eligible label state and
evaluation joins, without adding a transaction or triggering inference.

When implemented, errors will be reported through logs and invalid records will
be retained under `s3a://bronze/quarantine` (`storage.quarantine_path`), outside the
Bronze events prefix. No error topic is needed. These paths use the existing
MinIO buckets; they do not require additional services or local folders.

## Phân chia phần triển khai

| Vị trí                                      | Trách nhiệm                                                                                                    |
| ------------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| `configs/`, `src/fraud_detection/config.py` | Đọc và kiểm tra ngày tháng, độ trễ nhãn, tốc độ phát lại, đường dẫn, định nghĩa đặc trưng và cấu hình kết nối. |
| `src/fraud_detection/producers/`            | Phát lại giao dịch theo thứ tự thời gian và đồng bộ phản hồi đến trễ.                                          |
| `src/fraud_detection/features/`             | Định nghĩa biểu diễn đặc trưng khách hàng và thiết bị đầu cuối, dùng chung cho xử lý theo lô và xử lý luồng.   |
| `src/fraud_detection/streaming/`            | Tiếp nhận dữ liệu, cập nhật trạng thái thiết bị đầu cuối, kết hợp đặc trưng và chấm điểm.                      |
| `src/fraud_detection/batch/`                | Nạp dữ liệu lịch sử, chuẩn bị dữ liệu theo thời điểm chốt, huấn luyện và kiểm định các mô hình ứng viên.       |
| `src/fraud_detection/models/`               | Nạp gói mô hình và kiểm tra tính tương thích.                                                                  |
| `src/fraud_detection/storage/`, `sql/`      | Định nghĩa cách lưu kết quả và lược đồ PostgreSQL.                                                             |
| `src/fraud_detection/evaluation/`           | Ghép dự đoán với phản hồi đã khả dụng và tính các chỉ số đánh giá.                                             |
| `dags/`                                     | Định nghĩa quy trình điều phối nạp dữ liệu lịch sử, huấn luyện ban đầu và huấn luyện lại hằng tuần.            |
| `dashboard/`                                | Hiển thị kết quả đã lưu bằng Streamlit.                                                                        |
| `notebooks/`, `tests/`                      | Lưu thử nghiệm ngoại tuyến và các kiểm thử tự động sẽ bổ sung sau.                                             |
| `data/`, `artifacts/models/`                | Lưu dữ liệu cục bộ và gói mô hình tách biệt với mã nguồn.                                                      |

## Cấu hình và gói mô hình

`configs/development.yaml` chứa cấu hình thử nghiệm mẫu. Đường dẫn cục bộ được tính tương đối từ thư mục gốc; đường dẫn `s3a://` chỉ bucket và prefix trong MinIO. `configs/feature_sets.yaml` dành cho tập đặc trưng được chọn ngoại tuyến; cần điền danh sách đặc trưng đang để trống trước khi có thể chạy phần triển khai. `.env.example` chỉ chứa giá trị kết nối giả; sao chép thành `.env` cục bộ khi triển khai kết nối. Phần đọc cấu hình hiện vẫn là tệp giữ chỗ.

Mô hình hiện tại là tạm thời và sẽ được thay thế khi kết quả thử nghiệm được cải thiện. Mỗi gói mô hình trong `artifacts/models/` phải bao gồm mô hình đã tuần tự hóa, **tên đặc trưng theo đúng thứ tự**, **ngưỡng quyết định** và **phiên bản đặc trưng**. Khi nạp mô hình và chấm điểm, phải kiểm tra tính tương thích và giữ đúng thứ tự đặc trưng. Lưu phiên bản mô hình và đặc trưng cùng dự đoán để có thể tái lập kết quả đánh giá. Bộ khung này chưa lựa chọn định dạng tệp mô hình hoặc định dạng gói mô hình.

`docker-compose.yml` cấu hình hạ tầng phát triển cục bộ; các DAG Airflow và `sql/schema.sql` vẫn là tệp giữ chỗ. Gói Python sử dụng cấu trúc `src/` và thông tin đóng gói tối thiểu, chưa khai báo danh sách thư viện phục vụ thực thi. Các thư mục dữ liệu và mô hình rỗng được giữ lại bằng `.gitkeep`; Git bỏ qua thông tin bí mật, tập dữ liệu, tệp mô hình nhị phân, checkpoint, nhật ký và các đầu ra được sinh ra.

## Docker cho pipeline ??u ti?n

Cấu hình điều chỉnh từ `C:\stock_bigdata`, gi? c?c t?p Docker t?i th? m?c g?c. Ch?a tri?n khai producer ho?c Spark job. Kh?ng kh?i ch?y c?c th?nh ph?n thu?c giai ?o?n sau.

| T?p                  | Vai tr?                                                                                                                                                 |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `docker-compose.yml` | Kafka KRaft m?t broker, Kafka UI, Spark Master v? m?t Worker, MinIO, hai t?c v? kh?i t?o v? c?c volume b?n v?ng.                                        |
| `.env.example`       | Gi? tr? m?u cho th?ng tin x?c th?c, c?ng host v? t?i nguy?n Spark; `.env` ???c Git b? qua.                                                              |
| `spark-defaults.cfg` | Spark 3.5.0/Scala 2.12, Kafka connector 3.5.0, Hadoop S3A 3.3.4 v? AWS SDK 1.12.262; kh?ng c? c?u h?nh Iceberg/Nessie.                                  |
| `Dockerfile.minio`   | Build MinIO v? `mc` t? c?c b?n ph?t h?nh ch?nh th?c c? ??nh, d?ng chung m?t image c?c b?.                                                               |
| `kafka-init.sh`      | Idempotently creates only `fraud.events` with `--if-not-exists`, one partition and replication factor 1; leaves existing and internal topics untouched. |
| `minio-init.sh`      | T?o l?i an to?n c?c bucket `bronze`, `silver`, `gold`, `artifacts` v? t?t truy c?p ?n danh.                                                             |

Gi? Spark 3.5.0 v? d?ng Confluent 7.9.0 c?a Stock; d?ng `cp-kafka` thay cho `cp-server` v? pipeline n?y ch? c?n broker Kafka. Kafka UI ???c ghim ? `v0.7.2`. Khi ki?m tra ng?y 28/11/2026, c?c tag MinIO ???c th? tr?n Docker Hub b? t? ch?i truy c?p, c?n Quay kh?ng tr? v? manifest. V? v?y c?n build ngu?n MinIO `RELEASE.2025-04-22T22-12-26Z` v? mc `RELEASE.2025-04-16T18-13-26Z`, b?ng Go 1.24.2 v? runtime Debian 12.10. ??y l? ngo?i l? duy nh?t c?n build ngu?n; kh?ng d?ng image b?n th? ba ho?c tag `latest`. L?n build ??u c?n k?t n?i GitHub, Go module proxy v? kho g?i Debian, c? th? m?t nhi?u th?i gian. Image n?n v? ba image d?ch v? c?n l?i ?? ???c x?c minh manifest; b?n build MinIO ch?a ???c ch?y th?.

M? Docker Desktop v?i Linux containers, sau ?? ch?y trong Windows PowerShell:

```powershell
Set-Location C:\kltn\fraud-detection-system
if (!(Test-Path .env)) { Copy-Item .env.example .env }
notepad .env
docker compose config --quiet
docker compose build minio
docker compose up -d --no-build
```

S?a m?t kh?u m?u tr??c khi kh?i ??ng. Kh?ng ??i `KAFKA_CLUSTER_ID` khi d?ng l?i volume Kafka. C?c c?ng host m?c ??nh kh?c Stock v? c? th? ??i trong `.env`; n?u ??i `KAFKA_HOST_PORT`, c?p nh?t c? `KAFKA_BOOTSTRAP_SERVERS`. Kafka d?ng PLAINTEXT cho m?i tr??ng ph?t tri?n c?c b?. C?c c?ng c?ng b? ch? bind v?o `127.0.0.1`.

| D?ch v?              | ??a ch? trong Docker        | ??a ch? t? m?y host v?i c?u h?nh m?u                  |
| -------------------- | --------------------------- | ----------------------------------------------------- |
| Kafka                | `broker:29092`              | `localhost:19092`                                     |
| Kafka UI             | `http://kafka-ui:8080`      | http://localhost:18086                                |
| MinIO S3 API         | `http://minio:9000`         | http://localhost:19000                                |
| MinIO Console        | `http://minio:9001`         | http://localhost:19001                                |
| Spark Master         | `spark://spark-master:7077` | `spark://localhost:17077`                             |
| Spark Master UI      | `http://spark-master:8080`  | http://localhost:18080                                |
| Spark Worker UI      | `http://spark-worker:8081`  | http://localhost:18084                                |
| Spark Application UI | `http://spark-master:4040`  | http://localhost:14040, ch? khi c? ?ng d?ng ?ang ch?y |

Producer Python ch?y tr?n host s? d?ng ??a ch? Kafka host; c?c job trong Docker d?ng `broker:29092`. Ch?y driver Spark b?n trong `spark-master` ? ch? ?? client ?? Worker k?t n?i ???c t?i driver; c?ng Master tr?n host kh?ng ?? ?? t? ??ng h? tr? driver ch?y tr?n Windows. Khi ?? c? job, d?ng d?ng l?nh `docker compose exec --user spark spark-master /opt/spark/bin/spark-submit /opt/spark-apps/<ten_job>.py`.

C? hai container Spark mount `data/` v?o `/opt/spark/data` v? `spark_jobs/` v?o `/opt/spark-apps`. Volume `spark_checkpoints` ???c mount c?ng ???ng d?n `/opt/spark/checkpoints`; m?i truy v?n t??ng lai ph?i ch?n th? m?c checkpoint ri?ng. Volume `spark_ivy` l?u cache dependency t?i `/opt/spark/ivy`; c?c connector ???c t?i ? l?n submit ??u ti?n, kh?ng ph?i l?c kh?i ??ng Master/Worker. Credentials S3A ???c ??c t? bi?n m?i tr??ng, kh?ng ghi trong t?p Spark. Entrypoint Spark ch? d?ng root ?? chu?n b? quy?n volume r?i chuy?n sang user `spark` c?a image ch?nh th?c.

Kafka v? MinIO d?ng volume ri?ng ?? gi? d? li?u. Compose t? ??t t?n network/volume theo `COMPOSE_PROJECT_NAME`, kh?ng c? ??nh t?n container ho?c network. Hai t?c v? init ??i d?ch v? s?n s?ng v? ph?i k?t th?c v?i m? 0; Spark ??i c? hai t?c v? ho?n t?t. Kafka UI ??i topic ???c t?o, Worker ??i Master s?n s?ng.

Ki?m tra tr?ng th?i v? nh?t k?:

```powershell
docker compose ps -a
docker compose logs --tail 100 kafka-init minio-init
docker compose logs -f --tail 100 broker spark-master spark-worker minio
docker compose exec broker kafka-topics --bootstrap-server broker:29092 --describe --topic fraud.events
```

Hai container init c? tr?ng th?i `Exited (0)` l? b?nh th??ng. D?ng theo d?i log b?ng `Ctrl+C`; d?ng `docker compose stop` ?? d?ng d?ch v? v? gi? d? li?u. C?u h?nh ?? v??t qua `docker compose --env-file .env.example config --quiet`; ch?a build ho?c kh?i ch?y container v? Docker Engine ch?a ho?t ??ng t?i th?i ?i?m ki?m tra.

### Apply the topic configuration to an existing environment

Run these commands yourself from the project directory. They reuse the broker
and its persistent volume; the initialization script never deletes topics,
purges messages, or resets consumer offsets.

```powershell
docker compose config --quiet
docker compose up -d --no-build broker
docker compose run --rm --no-deps kafka-init
docker compose exec broker kafka-topics --bootstrap-server broker:29092 --describe --topic fraud.events
```

The final command is a read-only Kafka metadata smoke check; no temporary topic
or test messages are needed. For an existing broker, the `up` command is a no-op
when its configuration is unchanged. Do not remove volumes or run
`docker compose down -v`. Other existing topics remain available until manually
removed. No producer, MinIO processing, inference, retraining, or dashboard has
been implemented by this topic refactor.
