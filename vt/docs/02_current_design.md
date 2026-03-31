# 02 - Thiết kế hiện tại (chi tiết, VT)

## 1) Legacy lineage (v2): `vt/src/dag_log.py` + `DataLineagev2`

### Mục tiêu

- Từ Airflow logs, trích `input_path` và `output_path`.
- Lưu lineage dưới dạng graph cạnh:
  - `input_path -> script (start_node -> script)`
  - `script -> output_path (script -> end_node)`

### Luồng chính trong `dag_log.py`

1. Query Airflow metadata:
   - Lấy `dag_id`, `task_id`, `execution_time`, `rendered_fields`, `bash_command`.
   - Parse `bash_command` theo pattern `cd ... && ... -m ...` để suy ra `script` đầy đủ (có params đã strip date).
2. Quét log dir theo ngày trong `AIRFLOW_LOG_PATH`.
3. Với từng try attempt (`try_ordinal` từ tên file):
   - đọc các section log:
     - `LOG input paths` -> nhiều dòng `input_path: ...`
     - `LOG output paths` -> nhiều dòng `output_path: ...`
4. `create_log_io(...)` tạo record quan hệ:
   - mỗi input tạo một edge start_node=input_path, end_node=script
   - mỗi output tạo edge start_node=script, end_node=output_path
5. `save_to_parquet(...)` ghi parquet partition:
   - `LOG_OUT_PATH/execution_date=<execution_date>`

### Cách query trong `DataLineagev2`

- `DataLineagev2(spark, curdate_str=...)` load parquet trong ~14 ngày gần nhất.
- Nó rút gọn node name (`shorting_node`) để dễ vẽ/so sánh.
- Graph truy vấn bằng `networkx`:
  - `trace_paths(...)` in input/output paths theo `trace_type` và `trace_mode`
  - `draw_group(...)` vẽ subgraph để nhìn trực quan

## 2) Lineage v3: `vt/src/dag_log_v2.py` + `DataLineagev3`

### Mục tiêu

- Mỗi record lineage v3 không chỉ là edge “path <-> script”, mà còn gắn ngữ cảnh task run:
  - `dag_id`, `task_id`, `execution_time`, `try_ordinal`, `bash_command`, `script`, `run_time`
  - `type` (`input`/`output`) + `path`
- Query bằng graph trong đó:
  - `start_node` đại diện input/path hoặc `dag_id: task_id` tùy `type`
  - `end_node` tương ứng output hoặc task node

### Luồng chính trong `dag_log_v2.py`

1. Query Airflow runs:
   - từ 2 DB: `airflow_db` và `airflow_dev_db`
   - đọc `rendered_task_instance_fields` để lấy `bash_command`
   - parse ra `script`
2. Quét log dir:
   - gồm cả prod và dev theo danh sách DAG dev đặc biệt
   - skip một số pattern dir (vd `fraud_speed`, `metric_kafka`, ...)
3. Với mỗi attempt log:
   - tìm `application_...` hoặc `sparkUI` để lấy `application_id`
   - lấy `app_paths = get_application_io(spark, application_id)`
     - hàm này đang import từ `etl.common.data_lineage.analyze_spark_log` (không dùng trực tiếp file local `vt/src/analyze_spark_log.py`)
4. Xử lý quality:
   - nếu path bị rút gọn (có `...`) thì gọi `correct_input_paths(...)` để map lại với `input_path` từ Airflow log file.
5. Ghi parquet:
   - `LINEAGE_V3_PATH/run_date=<curdate_str>`
   - schema theo `DF_SCHEMA` (gồm `path`, `type`, và metadata task run)

### Cách query trong `DataLineagev3`

- `DataLineagev3(spark, curdate_str=?, look_back_date=14)` load run gần nhất từ `LINEAGE_V3_PATH`.
- Tự build graph `DiGraph` từ `latest_run_df` (latest execution_time theo `(dag_id, task_id)`).
- `get_lineage_df(specific_node, trace_type, airflow_env)`:
  - `specific_node` có thể là `path` hoặc node dạng `dag_id: task_id`
  - `airflow_env='prod'` sẽ lọc bỏ node có prefix dev (`/dev`)
- `trace_path(...)` in theo từng DAG và distance.

## 3) Lưu ý khác biệt giữa VT v2 và v3

- V2 tập trung “edge path<->script” và có `draw_group`.
- V3 tập trung “run-aware lineage” (gắn dag/task/run metadata) và trace theo subgraph bằng graph distances.

