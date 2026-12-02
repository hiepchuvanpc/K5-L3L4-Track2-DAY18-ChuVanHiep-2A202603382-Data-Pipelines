# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- **Họ và tên:** Chử Văn Hiệp
- **MSSV:** 2A202603382
- **Lớp:** L3L4
- **Repo bài nộp:** https://github.com/hiepchuvanpc/K5-L3L4-Track2-DAY18-ChuVanHiep-2A202603382-Data-Pipelines
- **Commit code đã kiểm chứng:** `6d41c9a57edda782f05a4638fde8bd52344ce6e2`
- **Commit lưu bằng chứng:** `955b45b`
- **Commit được nộp:** Commit mới nhất trên nhánh `main` (chốt bản báo cáo hoàn chỉnh sau commit bằng chứng `955b45b`)
- **Python, hệ điều hành và phiên bản dependency thực tế:** Python 3.12.16; Windows 11 (`10.0.26300-SP0`); `pytest 8.4.2`, `pluggy 1.7.0` trong `.venv`. Chi tiết xem tại [supplemental-proof.json](../../lab/results/supplemental-proof.json).

---

## 2. Tóm tắt cách làm

Lab 18 tập trung vào bài toán đảm bảo tính toàn vẹn dữ liệu trong pipeline **CDC → Outbox → Sink** trên bộ dữ liệu tổng hợp LogiX-VN, với trọng tâm là chứng minh dữ liệu vẫn nhất quán sau khi consumer gặp sự cố (crash) và đọc lại (replay). Toàn bộ 5 milestone chính (M1–M5) đã được cài đặt trong [template.py](../../lab/src/template.py) và kiểm chứng bằng bộ test tự động:

1. **CP0 (Chuẩn bị môi trường):** Kiểm tra tính toàn vẹn file khóa bằng `check_frozen.py` (`17/17` file khớp), chạy smoke test và cá nhân hóa báo cáo theo quy ước `MSSV_HoTen.md`.
2. **CP1 / M1 (Delete Visibility):** So sánh trích xuất batch cuối ngày với luồng sự kiện CDC từ WAL trên dữ liệu seed kết hợp các thao tác cập nhật liên tiếp và xóa cứng (`hard_delete`).
3. **CP2 / M2 (Transactional Outbox):** Gom thao tác ghi bảng nghiệp vụ `cod_shipments` và bảng `outbox_events` vào cùng một transaction SQLite để loại bỏ lỗi dual write, đồng thời định tuyến sự kiện theo topic, khóa `aggregateid` và headers chuẩn.
4. **CP3 / M3 (Crash-and-Replay Proof):** Thiết kế consumer at-least-once (ghi sink trước khi commit offset), chạy 4 lượt đối chứng độc lập (`merge` không crash, `merge` có replay, `append` không crash, `append` có replay) để tách biệt sai số do kiểu sink và sai số tăng thêm do replay.
5. **CP4 / M4 (Replication Slot Hygiene):** Mô phỏng connector tạm dừng trong khi nguồn vẫn phát sinh WAL ngoài CDC, kích hoạt cảnh báo ngưỡng lag và thực hiện 2 phương án phục hồi (heartbeat để tiến LSN xác nhận, drop slot + reclaim WAL khi dừng dài hạn).
6. **CP5 / M5 (Schema Evolution BACKWARD):** Kiểm tra tương thích ngược giữa schema mới và schema gần nhất trong registry cục bộ, từ chối trường bắt buộc thiếu default hoặc đổi kiểu dữ liệu mà không làm tăng version.

**Giới hạn mô phỏng:** Engine `SourceDatabase`, `LocalKafkaBroker`, `CodSinkTable` và `LocalSchemaRegistry` trong `pipeline_engine.py` sử dụng SQLite in-memory và cấu trúc dữ liệu Python cục bộ để mô phỏng cơ chế WAL, replication slot, Kafka partition/offset và Schema Registry. Mô hình này giúp kiểm chứng logic cốt lõi (LSN guard chống hồi sinh bản ghi đã xóa, atomic transaction, at-least-once replay), nhưng không thay thế việc vận hành PostgreSQL, Debezium Connect và Apache Kafka thực tế với mạng, đa tiến trình, rebalance hoặc serialize Avro/Protobuf.

---

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** [template.py](../../lab/src/template.py)
- **Kiểm tra file khóa:** [frozen.txt](../../lab/results/frozen.txt) — `FROZEN OK: 17/17 protected files match.`
- **Smoke run:** [smoke.txt](../../lab/results/smoke.txt)
- **Log tổng hợp core:** [pytest-core.txt](../../lab/results/pytest-core.txt) — `10 passed in 0.05s`
- **Log biên & FROZEN:** [pytest-edge.txt](../../lab/results/pytest-edge.txt) — `18 passed in 2.77s`
- **Kiểm tra bổ sung:** [supplemental-checks.txt](../../lab/results/supplemental-checks.txt) — `41/41 passed`

### M1 — Delete Visibility

- **Hàm cài đặt:** `run_delete_visibility_drill` ([template.py](../../lab/src/template.py#L35-L95)), commit `cffec56`.
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q`
- **Log bằng chứng:** [pytest-m1.txt](../../lab/results/pytest-m1.txt) (`2 passed, 8 deselected`), chi tiết payload trong [supplemental-proof.json](../../lab/results/supplemental-proof.json).
- **Kết quả quan sát được:**
  - **Luồng Batch (`extract_nightly_batch`):** Chỉ trả về 9 vận đơn hiện hữu (`LX-1001` đến `LX-1008` và `LX-HOP-001`). Do đọc ảnh chụp trạng thái cuối cùng tại thời điểm chạy batch, `batch_saw_delete = False` (hoàn toàn không thấy `LX-DEL-001` đã bị xóa cứng) và `batch_saw_intermediate_failed = False` (với `LX-HOP-001`, batch chỉ thấy trạng thái cuối `COD_COLLECTED`, bỏ sót `DELIVERY_FAILED`).
  - **Luồng CDC (`read_cdc_events(..., include_tombstones=True)`):** Ghi nhận đầy đủ sự kiện xóa cứng của `LX-DEL-001` (`op='d'`, `lsn=14`, `after=None`), kèm 1 bản ghi tombstone (`key='LX-DEL-001'`, `value=None`). Với `LX-HOP-001`, CDC thu giữ đủ 4 trạng thái theo đúng thứ tự: `['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED']`.
  - **Xử lý an toàn:** Do bản ghi tombstone có `value = None`, vòng lặp đọc CDC kiểm tra `if value is None:` trước khi truy cập `value["op"]` hay `value["after"]` để tránh lỗi `TypeError`.

### M2 — Transactional Outbox

- **Hàm cài đặt:** `write_order_and_outbox_atomic` và `route_outbox_event` ([template.py](../../lab/src/template.py#L101-L150)), commit `3e80bf8`.
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`
- **Log bằng chứng:** [pytest-m2.txt](../../lab/results/pytest-m2.txt) (`3 passed, 7 deselected`).
- **Kết quả quan sát được:**
  - **Ghi nguyên tử (`write_order_and_outbox_atomic`):** Đặt `db.insert_shipment(order)` và `db.insert_outbox_event(...)` trong cùng khối `with db.transaction():`. Khi `fail_after_order=False`, cả hai bảng `cod_shipments` và `outbox_events` đều được commit đồng thời. Khi tiêm lỗi `fail_after_order=True` (ném `RuntimeError` sau khi ghi order nhưng trước khi ghi outbox), transaction rollback toàn bộ khiến cả hai bảng đều rỗng, triệt tiêu tình trạng dual write (có đơn hàng nhưng mất sự kiện).
  - **Định tuyến sự kiện (`route_outbox_event`):** Parse `payload` từ chuỗi JSON (nếu cần) thành `dict`, gửi tới topic `{topic_prefix}.outbox.event.{aggregatetype}` (ví dụ `logix.outbox.event.Shipment`), sử dụng `key=str(outbox_record["aggregateid"])` để đảm bảo mọi sự kiện của cùng một `shipment_id` đi vào cùng một partition giữ đúng thứ tự, và gắn headers `{"event_id": outbox_record["id"], "event_type": outbox_record["type"]}`.

### M3 — Crash-and-Replay Proof

- **Hàm cài đặt:** `consume_batch_with_sink` và `run_crash_and_replay_proof` ([template.py](../../lab/src/template.py#L156-L286)), commit `89d8a16`.
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q`
- **Log bằng chứng:** [pytest-m3.txt](../../lab/results/pytest-m3.txt) (`6 passed, 9 deselected`), số liệu chi tiết tại [m3-proof.json](../../lab/results/m3-proof.json) và [supplemental-proof.json](../../lab/results/supplemental-proof.json).
- **Kết quả 4 lượt đối chứng (trên `raw-data/logix_cod_events.jsonl`, `crash_after_n=4`):**

| Lượt đối chứng | Chế độ Sink | Crash & Replay | Số dòng | Tổng COD (VND) | SHA-256 Checksum | Nhận xét |
|---|---|---|---:|---:|---|---|
| 1. Golden Run | `merge` | Không | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | Trạng thái chuẩn cuối cùng |
| 2. Merge + Replay | `merge` | Có (`n=4`) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | `merge_matches_golden = True` |
| 3. Append Baseline | `append` | Không | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` | Sai số do bản chất append-only |
| 4. Append + Replay | `append` | Có (`n=4`) | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` | `append_corrupted = True`, tăng thêm 4 dòng |

- **Phân biệt sai số do kiểu sink và sai số do replay:**
  - **Sai số do bản chất `append` (không cần crash đã sai):** So với Golden (5 dòng, 2.650.000 VND), lượt `Append Baseline` đã tăng lên **12 dòng** và tổng COD **7.850.000 VND** vì sink append không gộp các lần cập nhật trạng thái của cùng một vận đơn và không xóa được bản ghi khi gặp `op='d'`.
  - **Sai số tăng thêm do `replay`:** Khi consumer crash sau thông điệp thứ 4 (trước khi commit offset) và replay lại từ offset cũ, `Append + Replay` tăng thêm **`replay_extra_rows = 4` dòng** (từ 12 lên **16 dòng**), tổng COD tăng thêm **3.050.000 VND** (từ 7.850.000 lên **10.900.000 VND**) do 4 sự kiện trước khi crash bị ghi lặp lại vào bảng. Ngược lại, `Merge + Replay` vẫn khớp tuyệt đối với Golden (cùng 5 dòng, 2.650.000 VND và cùng SHA-256) nhờ cơ chế upsert/delete kết hợp LSN guard chống ghi đè cũ hoặc hồi sinh dòng đã xóa. Ngoài ra, kiểm chứng bổ sung với `crash_after_n` = 2, 8, 14 trong [supplemental-proof.json](../../lab/results/supplemental-proof.json) cũng cho kết quả `merge_matches_golden = True`.

### M4 — Replication Slot Hygiene

- **Hàm cài đặt:** `run_slot_hygiene_drill` ([template.py](../../lab/src/template.py#L292-L326)), commit `b5d9dac`.
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q`
- **Log bằng chứng:** [pytest-m4.txt](../../lab/results/pytest-m4.txt) (`1 passed, 9 deselected`), số liệu chi tiết trong [supplemental-proof.json](../../lab/results/supplemental-proof.json).
- **Kết quả quan sát được:**
  - Khi tạm dừng connector trên slot `logix_cod_slot` và ghi 12 sự kiện nhiễu ngoài bảng CDC (`4.096` bytes/sự kiện), `lag_while_paused_bytes` đạt **`50.918` bytes**, vượt ngưỡng cảnh báo `32.768` bytes nên `alert_triggered = True`.
  - **Phục hồi A (Heartbeat):** Sau `resume_connector` và `emit_heartbeat`, vị trí LSN đã xác nhận của slot được đẩy lên kịp phần WAL mới nhất, đưa `lag_after_heartbeat_bytes` về **`0` bytes**.
  - **Phục hồi B (Drop slot & reclaim):** Khi không còn duy trì luồng CDC đó, `drop_replication_slot` kết hợp `reclaim_wal` giải phóng hoàn toàn WAL bị giữ lại (`retained_wal_after_drop_bytes = 0`).

### M5 — Schema Evolution BACKWARD

- **Hàm cài đặt:** `check_schema_evolution_backward` ([template.py](../../lab/src/template.py#L332-L375)), commit `6d41c9a`.
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`
- **Log bằng chứng:** [pytest-m5.txt](../../lab/results/pytest-m5.txt) (`2 passed, 8 deselected`), chi tiết trong [supplemental-proof.json](../../lab/results/supplemental-proof.json).
- **Kết quả quan sát được:**
  - `v1_baseline`: `compatible = True`, `registered_version = 1`.
  - `v2_additive_with_default` (thêm trường mới có `"default"`): `compatible = True`, `registered_version = 2`.
  - `v3_breaking_required_no_default`: `compatible = False`, `registered_version = None`, `breaking_fields = ["customs_clearance_code"]`, lý do: `"customs_clearance_code: new required field has no default for old data"`.
  - `v4_breaking_type_change`: `compatible = False`, `registered_version = None`, `breaking_fields = ["cod_amount_vnd"]`, lý do: `"cod_amount_vnd: type changed from 'int' to 'string'"`.
  - Tổng số version được lưu trong registry sau 4 lần thử chỉ là **2** (các schema không tương thích bị chặn trước khi gọi `register_raw`).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Phần này chỉ đọc và đối chiếu cấu hình tham khảo trong [docs/references/docker/](../../docs/references/docker), **không** dựng stack Docker thực tế và không có log pytest stretch:
  - **Publication & Replication Slot:** Trong [docker-compose.yml](../../docs/references/docker/docker-compose.yml) và [debezium-postgres-connector.json](../../docs/references/docker/debezium-postgres-connector.json), PostgreSQL bật `wal_level=logical`, `max_slot_wal_keep_size=2GB`, kết hợp Debezium `pgoutput` dùng `publication.name: "logix_pub"`, `slot.name: "logix_cod_slot"` và `heartbeat.interval.ms: "30000"` ghi vào `public.debezium_heartbeat`. Cơ chế này tương ứng trực tiếp với mô phỏng WAL/slot/heartbeat ở M1 và M4.
  - **Outbox Event Router:** Cấu hình SMT `io.debezium.transforms.outbox.EventRouter` định tuyến theo `aggregatetype` (`logix.outbox.event.${routedByValue}`), lấy `aggregateid` làm Kafka key và `id` làm `event.id`, tương ứng với `route_outbox_event` ở M2.
  - **dbt Incremental Merge:** Model [dbt_fct_cod_settlement.sql](../../docs/references/docker/dbt_fct_cod_settlement.sql) cấu hình `materialized='incremental'`, `incremental_strategy='merge'`, `unique_key='shipment_id'`, `on_schema_change='append_new_columns'`, bỏ qua tombstone (`where op is not null`), lọc `lsn > max(last_lsn)` và lấy bản ghi mới nhất theo `row_number() over (partition by shipment_id order by lsn desc, ts_ms desc)`. Đây là bản SQL production tương ứng với `CodSinkTable(mode="merge")` (M3) và additive schema evolution (M5).

---

## 4. Quyết định kỹ thuật

- **Quyết định trọng tâm:** Trong `consume_batch_with_sink`, lựa chọn **thực hiện toàn bộ thao tác ghi vào sink trước, theo dõi `max_offsets` theo từng partition, và chỉ commit `max_offset + 1` sau khi vòng lặp batch hoàn tất không lỗi**; đồng thời vẫn tính bản ghi tombstone (`msg.value is None`) vào `processed_count` và `max_offsets` nhưng không gọi ghi sink.
- **Đầu vào / đầu ra và lý do:**
  - Đầu vào là luồng message từ `broker.poll_ordered_by_lsn(topic, group_id)` được sắp xếp theo LSN toàn cục; do đó trong phạm vi một partition, các offset có thể không đến theo thứ tự tăng dần tuyệt đối. Nếu chỉ lấy `msg.offset` của phần tử cuối cùng thay vì `max`, offset commit có thể bị lùi hoặc bỏ sót message.
  - Chỉ commit sau khi toàn batch kết thúc giúp bảo toàn ngữ nghĩa **at-least-once**: nếu consumer crash tại `crash_after_n`, không có offset nào bị commit sớm, đảm bảo lần chạy replay tiếp theo đọc lại đầy đủ các message chưa xác nhận.
- **Đánh đổi:** At-least-once đánh đổi bằng việc có thể xử lý lặp lại các message đã ghi trước thời điểm crash, buộc sink phải có tính idempotent (`merge` kèm LSN guard). Nếu dùng sink `append`, đánh đổi này sẽ bộc lộ thành dữ liệu trùng lặp như đã đo được ở M3.
- **Phân biệt production và engine mô phỏng:** Trên hệ thống thật (Kafka + Debezium + Warehouse), commit offset diễn ra định kỳ theo micro-batch/checkpoint, consumer có thể chạy song song nhiều partition và chịu rebalance; trong khi ở Lab 18, `LocalKafkaBroker` và `CodSinkTable` chạy đơn luồng trong RAM để cô lập và chứng minh hành vi của thuật toán.

---

## 5. Khó khăn và cách xử lý

1. **Xử lý bản ghi tombstone (`value is None`) ở M1 và M3:**
   - *Vấn đề:* Khi xóa cứng một vận đơn, CDC phát ra sự kiện delete (`op='d'`) theo sau bởi tombstone (`value=None`). Nếu đọc `value["op"]` trước khi kiểm tra `None` sẽ gây `TypeError`; ngược lại nếu bỏ qua tombstone hoàn toàn trước khi đếm `processed_count` và cập nhật `max_offsets` ở M3, consumer sẽ không tiến offset khi gặp batch chỉ toàn tombstone.
   - *Cách xử lý & kiểm chứng:* Tách nhánh `if value is not None:` chỉ cho phần ghi sink, còn bước tăng `processed_count`, cập nhật `max_offsets` và kiểm tra `crash_after_n` vẫn thực hiện cho cả tombstone. Đã kiểm chứng qua `test_tombstone_only_batch_does_not_crash_consumer` trong [pytest-edge.txt](../../lab/results/pytest-edge.txt) và các check tombstone trong [supplemental-checks.txt](../../lab/results/supplemental-checks.txt).
2. **Kiểm tra giá trị `default` khi evolve schema ở M5:**
   - *Vấn đề:* Trong Python, nếu kiểm tra `not field.get("default")` thay vì `"default" not in field`, các giá trị default hợp lệ nhưng falsy như `0`, `False`, hoặc `""` sẽ bị nhận nhầm là thiếu default và bị từ chối sai.
   - *Cách xử lý & kiểm chứng:* Dùng kiểm tra sự tồn tại khóa `"default" not in field` (kết hợp `field.get("required", True)`). Đã kiểm chứng qua `default_key_presence_not_truthiness` trong [supplemental-proof.json](../../lab/results/supplemental-proof.json).

---

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá theo `docs/RUBRIC.md`

| Tiêu chí | Điểm tối đa | Tự đánh giá | Bằng chứng đối chiếu |
|---|---:|---:|---|
| CP1 / M1 — Delete Visibility | 15 | 15/15 | `run_delete_visibility_drill`; [pytest-m1.txt](../../lab/results/pytest-m1.txt) (2/2 pass), batch không thấy `LX-DEL-001` & `DELIVERY_FAILED`, CDC đủ hop & tombstone. |
| CP2 / M2 — Transactional Outbox | 20 | 20/20 | `write_order_and_outbox_atomic`, `route_outbox_event`; [pytest-m2.txt](../../lab/results/pytest-m2.txt) (3/3 pass), rollback sạch khi lỗi, routing đúng topic/key/headers. |
| CP3 / M3 — Crash-and-Replay Proof | 35 | 35/35 | `consume_batch_with_sink`, `run_crash_and_replay_proof`; [pytest-m3.txt](../../lab/results/pytest-m3.txt) (6/6 pass), [m3-proof.json](../../lab/results/m3-proof.json), đạt đủ 2 tiêu chí merge khớp golden và append phát hiện replay (+4 dòng). |
| CP4 / M4 — Replication Slot Hygiene | 15 | 15/15 | `run_slot_hygiene_drill`; [pytest-m4.txt](../../lab/results/pytest-m4.txt) (1/1 pass), lag 50.918 > 32.768 bytes, heartbeat đưa lag về 0, drop & reclaim đưa retained WAL về 0. |
| CP5 / M5 — Schema Evolution BACKWARD | 15 | 15/15 | `check_schema_evolution_backward`; [pytest-m5.txt](../../lab/results/pytest-m5.txt) (2/2 pass), v1/v2 chấp nhận, v3/v4 từ chối kèm tên trường và lý do cụ thể. |
| **Tổng điểm chính** | **100** | **100/100** | Toàn bộ `10/10` test core, `18/18` test edge/FROZEN và `41/41` supplemental checks đều pass. |

- **Phần chưa thực hiện / giới hạn:** Phần tham khảo Docker/dbt (S1) chỉ đọc và đối chiếu cấu hình, không khởi chạy Docker container thật (phần này không tính điểm). Điểm số chính thức phụ thuộc vào quá trình TA kiểm tra code, commit và vấn đáp tại lớp.

### Sử dụng AI

- **Công cụ sử dụng:** Trợ lý AI lập trình tích hợp trong IDE.
- **Mục đích sử dụng:** Hỗ trợ rà soát yêu cầu các checkpoint, đối chiếu cấu trúc báo cáo với [RUBRIC.md](../../docs/RUBRIC.md) và [SUBMISSION.md](../../docs/SUBMISSION.md), và tổng hợp trình bày báo cáo cá nhân.
- **Tự kiểm chứng:** Mọi số liệu, tên hàm, mã commit, kết quả test và hash SHA-256 trong báo cáo đều được đối chiếu trực tiếp từ mã nguồn [template.py](../../lab/src/template.py) và các file log thực tế trong [lab/results/](../../lab/results/) (`pytest-core.txt`, `pytest-edge.txt`, `frozen.txt`, `m3-proof.json`, `supplemental-proof.json`), không sửa tay log hoặc bịa số liệu.

---

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và quy định của Lab 18: [README.md](../../README.md), [docs/CHECKPOINTS.md](../../docs/CHECKPOINTS.md), [docs/RUBRIC.md](../../docs/RUBRIC.md), [docs/RULES.md](../../docs/RULES.md), [docs/SUBMISSION.md](../../docs/SUBMISSION.md), [docs/references/README.md](../../docs/references/README.md).
- Cấu hình tham khảo Docker/dbt trong repo: [docker-compose.yml](../../docs/references/docker/docker-compose.yml), [debezium-postgres-connector.json](../../docs/references/docker/debezium-postgres-connector.json), [dbt_fct_cod_settlement.sql](../../docs/references/docker/dbt_fct_cod_settlement.sql).
- PostgreSQL Documentation — Logical Decoding: https://www.postgresql.org/docs/current/logicaldecoding-explanation.html
- Debezium Documentation — Outbox Event Router: https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html
