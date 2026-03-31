# 03 - Flow Diagrams (VT)

## 1) Legacy v2 pipeline (dag_log.py -> DataLineagev2)

```mermaid
flowchart TD
  A[dag_log.py: query Airflow DB + logs] --> B[Parse bash_command -> script]
  B --> C[Quét log dir theo ngày]
  C --> D[Extract input_path / output_path]
  D --> E[create_log_io: tạo edges]
  E --> F[Write parquet theo execution_date]
  F --> G[DataLineagev2: load + trace]
  G --> H[trace_paths / draw_group]
```

## 2) V3 pipeline (dag_log_v2.py -> DataLineagev3)

```mermaid
flowchart TD
  A[dag_log_v2.py: query Airflow logs + DB] --> B[For each attempt: get application_id]
  B --> C[get_application_io: Spark history parser]
  C --> D[Extract FileScan input + Delta/Insert outputs]
  D --> E[Quality fix: correct input paths]
  E --> F[Write parquet theo run_date]
  F --> G[DataLineagev3: build DiGraph]
  G --> H[get_lineage_df: query specific_node]
  H --> I[trace_path: print upstream/downstream]
```

## 3) Query flow (DataLineagev3 - cách nghĩ cho DE mới)

```mermaid
flowchart LR
  A[specific_node = path hoặc dag_id: task_id] --> B[get_related_nodes_v3]
  B --> C[build table (dag_id/task_id/path/type/distance)]
  C --> D[trace_path() in theo DAG + distance]
```

