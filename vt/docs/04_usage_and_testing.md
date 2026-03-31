# 04 - Cách dùng & Cách test (VT)

## 1) Trước khi chạy

- Có quyền truy cập:
  - Airflow metadata DB (được config trong `vt/src/dag_log*.py` và `vt/src/linage_params.py`)
  - HDFS logs (`AIRFLOW_LOG_PATH`, `AIRFLOW_DEV_LOG_PATH`)
  - Spark history / HDFS để parser đọc (và để DataLineage client vẽ/label nếu cần)
- Có Spark environment để `etl.common.init_spark3` chạy được.

## 2) Chạy ingestion legacy v2: `vt/src/dag_log.py`

### Inputs

- `curdate_str` (argv[1]): `YYYY-MM-DD`
- `x_date` (argv[2]): hiện không thấy dùng sâu trong code (tồn tại để đồng bộ call pattern)

### Output

- Parquet edge lineage tại:
  - `LOG_OUT_PATH/execution_date=<YYYY-MM-DD>`
  - nơi `LOG_OUT_PATH` trong code là `hdfs://cicdataha/project/data_lineage`

### Smoke test

- Parquet partition `execution_date=...` tồn tại.
- Schema có các cột trong `DataLineagev2` dùng:
  - `dag_id`, `task_id`, `execution_time`, `try_ordinal`, `script`, `start_node`, `end_node` (hoặc tương đương)
- Chạy nhanh query:
  - khởi tạo `DataLineagev2(spark, curdate_str=...)`
  - gọi `trace_paths(specific_node=..., trace_type='input'/'output')`

## 3) Chạy ingestion v3: `vt/src/dag_log_v2.py`

### Inputs

- `curdate_str` (argv[1]): `YYYY-MM-DD`
- `x_date` (argv[2]): parse nhưng không thấy dùng trong đoạn code chính

### Output

- Parquet lineage v3 tại:
  - `LINEAGE_V3_PATH/run_date=<curdate_str>`

### Validation (khuyến nghị)

- Kiểm tra warn summary ở console:
  - `cant_access`, `no_sql_tasks`, `no_path`, `path_not_full`, `path_corrected`, `error`
- Kiểm tra số record > 0 ở một vài DAG critical (danh sách nằm trong `EXPORT_AND_METRIC_DAGS/TASKS`).
- Với 1 `specific_node` đã biết:
  - lấy từ output trace hoặc từ parquet
  - query bằng `DataLineagev3.trace_path(...)` xem kết quả có hợp lý không.

## 4) Test parser Spark log (local): `vt/src/analyze_spark_log.py`

Lưu ý: `dag_log_v2.py` hiện đang import parser từ `etl.common...`, không dùng trực tiếp file local này.

### Cách test vẫn hữu ích

- Dùng 1-2 `application_id` thật và chạy:
  - đảm bảo extract được cả input `FileScan` paths và output (Delta/Insert) paths.
- So sánh “pattern” path:
  - có suffix partition hay date conversion đúng format không
  - có lọc đúng các job I/O theo `is_io_job`.

## 5) Query & Trace (VT)

### A. Truy vấn lineage v3: `DataLineagev3`

- Instantiate:
  - `DataLineagev3(spark, curdate_str=?, look_back_date=14)`
- Gợi ý tham số:
  - `airflow_env='prod'` (mặc định): loại nodes có prefix `/dev`
  - `trace_type='all' | 'input' | 'output'`
  - `include_date=False` (default): trim partition date để dễ match node
- `specific_node` là:
  - một `path` đã trim theo logic trong code, hoặc
  - node dạng `dag_id: task_id` (trong code detect bằng `': '`).

### B. Truy vấn legacy v2: `DataLineagev2`

- Dùng:
  - `trace_paths(specific_node, trace_type, trace_mode, order_by, date_mode, max_distance)`
  - `draw_group(specific_node)` để nhìn nhanh hình lineage

## 6) Checklist test hồi quy (đề xuất)

- Chọn 10 application_id mẫu (5 job có input/output đầy đủ + 3 job Delta merge + 2 job có nhiều partition).
- Đối chiếu:
  - số lượng input/output paths extracted
  - có match được với parquet lineage vừa build (ít nhất theo node path string).
- Nếu có thay đổi regex/clean_partition logic:
  - chạy “golden set” application_id + snapshot expected paths (để detect regression).

