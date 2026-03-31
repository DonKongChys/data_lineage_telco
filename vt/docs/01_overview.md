# 01 - Tổng quan nhanh hệ thống lineage (VT)

## 1) Hệ thống này đang giải bài toán gì?

Hệ thống trả lời câu hỏi:

- Airflow task nào đã đọc dữ liệu từ đâu (`input path`)?
- Task đó ghi ra đâu (`output path`)?
- Từ 1 dataset/path, những DAG/task upstream/downstream có liên quan?
- Từ dữ liệu đã build, bạn có thể trace quan hệ theo “khoảng cách” trên đồ thị.

## 2) Kiến trúc (mức cao)

Với `vt`, repo có 2 thế hệ lineage:

### A. Legacy / v2 (edges theo execution_date)

1. `vt/src/dag_log.py` thu thập Airflow logs + mapping script
2. Parse input/output paths từ log
3. Ghi parquet theo `execution_date=...` tại `LOG_OUT_PATH`
4. Query bằng `DataLineagev2` (truy vấn + vẽ group đồ thị)

### B. V3 (lineage theo run_date, graph start/end)

1. `vt/src/dag_log_v2.py` thu thập Airflow logs + mapping script
2. Lấy `application_id` từ log Airflow, gọi Spark parser để extract FileScan/Delta/Insert outputs
3. Ghi parquet theo `run_date=...` tại `LINEAGE_V3_PATH`
4. Query bằng `DataLineagev3` (trace upstream/downstream)

## 3) Vai trò từng file chính trong `vt/src/`

- `dag_log.py`
  - ingestion lineage dạng edge input->script và script->output.
  - output partition: `execution_date=...`
- `dag_log_v2.py`
  - ingestion lineage v3: mỗi record có `dag_id/task_id + execution_time + start/end nodes`.
- `analyze_spark_log.py`
  - parser logic để trích path từ Spark history (local version).
  - lưu ý: `dag_log_v2.py` hiện import parser từ `etl.common...` (không trực tiếp dùng file local).
- `data_lineage.py`
  - `DataLineagev2` (legacy) + `DataLineagev3` (v3) cho query graph.
- `linage_params.py`
  - constants: schema, path, regex, danh sách DAG/task đặc thù.

## 4) Cách hệ thống biểu diễn graph

- Node có thể là:
  - `path` (đường dẫn input/output)
  - `script/task` (chuỗi dạng `dag_id: task_id`)
- `DataLineagev2` và `DataLineagev3` đều dùng `networkx` để traverse shortest-distance theo cấu trúc edge đã dựng.

