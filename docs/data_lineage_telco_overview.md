# Data lineage overview — VNPT and VT

Both telcos build lineage the same way in principle: **Airflow** (who ran what) plus **Spark event logs** (which paths each SQL job read or wrote) → rows stored as **Parquet** partitioned by **`run_date`** → a **directed graph** used for tracing. Below, **VNPT** and **VT** are described separately so nothing is mixed together.

---

## Shared idea (one picture)

```mermaid
flowchart LR
  subgraph sources [Sources]
    AF[Airflow_logs]
    SH[Spark_history_events]
  end
  subgraph etl [Jobs]
    DL[dag_log]
    P[analyze_spark_log]
  end
  subgraph sink [Storage]
    PQ[Parquet_lineage]
  end
  AF --> DL
  SH --> P
  DL --> P
  P --> PQ
```

- **dag_log** links a task run to a Spark **`application_id`** and Airflow metadata (DAG, task, time, bash, script).
- **analyze_spark_log** reads that app’s history file, parses SQL execution events, and extracts **`input`** / **`output`** **paths** per job line.

---

## VNPT

### Ingest

- **Airflow:** typically **MySQL** metadata; task logs under a single log root (see package **`lineage_params`** / **`dag_log`** in the **vnpt** tree).
- **Spark history:** same parser pattern as VT; paths come from file scans and write/delta-merge nodes in the physical plan.
- **Batch job:** **vnpt** **`dag_log`** drives the loop over log dirs, calls **`get_apllication_io`** (and optional column-level extraction for merge tasks), then writes Parquet.

### Output and configuration

- **Main dataset:** lineage Parquet v3. Override directory with env **`VNPT_LINEAGE_LOG_PATH`** (default is cluster path in params).
- **Extra dataset (VNPT only):** **feature store** Parquet for tasks listed in **`MERGE_FEATURE_TASKS`**, with a **`column`** field per row. Env **`VNPT_FEATURE_STORE_PATH`** overrides the default.

### Consumption API

- **Class:** **`DataLineageV3`** (capital **V**).
- **Constructor:** `spark`, **`curdate_str`**, **`look_back_date`** (window on **`execution_date`** in the ingested data).
- **Typical calls:** **`get_lineage_df`**, **`trace_path`**, **`draw_graph`** (matplotlib layout with legend for input vs output edges).
- Production code often resolves **`LINEAGE_LOG_PATH`** via the shared **`etl`** package; local runs set **`VNPT_LINEAGE_LOG_PATH`** and keep **`PYTHONPATH`** consistent with your cluster.

### VNPT-specific summary

| Topic | VNPT |
|--------|------|
| Feature store / column lineage | Yes, for configured merge tasks |
| Built-in graph plot in v3 | **`draw_graph`** |

---

## VT

### Ingest

- **Airflow:** typically **PostgreSQL**; **vt** may use separate **prod** vs **dev** log roots (see **`linage_params`** in the **vt** tree).
- **Spark history:** same event parsing idea as VNPT.
- **Batch job:** **vt** **v3** ingest is centered on **`dag_log_v2`** writing to the v3 Parquet location configured for VT.

### Output and configuration

- **Main dataset:** lineage Parquet v3. Override with env **`VT_LINEAGE_V3_PATH`** (default is cluster path in **`linage_params`**).
- **Feature store:** not the same VNPT **`MERGE_FEATURE_TASKS`** pipeline in this repo; v3 here is mainly **path-level** lineage unless you extend it.

### Consumption API

- **Class:** **`DataLineagev3`** (lowercase **v** in the name — important for imports).
- **Constructor:** **`spark`** and **`curdate_str`** only. The implementation filters **`run_date`** over a **fixed multi-day window** (about two weeks) up to **`curdate_str`** — not the same **`look_back_date`** knob as VNPT.
- **Typical calls:** **`get_lineage_df`**, **`trace_path`**. **`get_lineage_df`** supports **`airflow_env='prod'`** vs **`'dev'`** to filter DAG/task labels that contain **`/dev`**.
- **`DataLineagev3` does not provide `draw_graph`.** For matplotlib/graphviz-style plots, use **VT `DataLineagev2`** (**`draw_graph`**, **`draw_group`**).

### VT-specific summary

| Topic | VT |
|--------|-----|
| Prod / dev Airflow logs | Often split in params |
| **`draw_graph` on v3 class | No — use v2 for plots |
| **`airflow_env` filter | Yes, on **`get_lineage_df`** / **`trace_path`** |

---

## Ingest schema — lineage Parquet v3 (same row shape for both)

The column list and types match **`LINEAGE_DF_SCHEMA`** (VNPT) and **`DF_SCHEMA`** (VT) in each telco’s params module.

| Column | Meaning |
|--------|---------|
| `dag_id` | Airflow DAG id. |
| `task_id` | Airflow task id. |
| `execution_time` | Task / DAG run timestamp (stored as string). |
| `try_ordinal` | Retry attempt index from the task log file name. |
| `run_time` | Latest Airflow log timestamp for that run (numeric; nullable). |
| `bash_command` | Rendered bash from Airflow. |
| `script` | Parsed script path + args; date-like tokens stripped for stable keys. |
| `application_id` | Spark application id from the task log. |
| `job_description` | Spark SQL execution label from the event JSON. |
| `type` | **`input`** (read) or **`output`** (write / merge). |
| `path` | Data path (warehouse / HDFS), normalized when building the graph. |

Writes also partition by **`run_date`** (batch date).

---

## VNPT-only: feature store row

Same fields as above through **`path`**, plus:

| Column | Meaning |
|--------|---------|
| `column` | Physical column name from the Spark scan **ReadSchema** for that path. |

Purpose: **column-level lineage** for selected merge pipelines.

---

## Minimal usage

**Environment**

```bash
export VNPT_LINEAGE_LOG_PATH="file:///…"   # VNPT v3 Parquet root
export VT_LINEAGE_V3_PATH="file:///…"      # VT v3 Parquet root
```

**VNPT**

```python
from vnpt.src.data_lineage_v3 import DataLineageV3
dl = DataLineageV3(spark, curdate_str="2026-03-31", look_back_date=30)
dl.trace_path("…", trace_type="all")
dl.get_lineage_df("…", trace_type="input", max_distance=2)
dl.draw_graph("…", trace_type="all", view_mode="all")
```

**VT**

```python
from vt.src.data_lineage import DataLineagev3
dl = DataLineagev3(spark, curdate_str="2026-03-31")
dl.trace_path("…", trace_type="all", airflow_env="prod")
dl.get_lineage_df("…", trace_type="input", max_distance=2, airflow_env="prod")
```

For sample Parquet generation and Docker notes, see the quickstart doc **`fake_lineage_quickstart`** in the same **`docs`** folder. For a longer comparison of generations and stacks, see **`vnpt_vs_vt_comparison`**.
