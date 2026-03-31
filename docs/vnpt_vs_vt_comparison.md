# So sánh Data Lineage: VNPT vs VT

Tài liệu so sánh hệ thống data lineage giữa hai telco `vnpt` và `vt` trong cùng repo.

---

## 1) Tổng quan

| | VNPT | VT |
|---|---|---|
| **Số thế hệ** | 2 (Legacy + V3) | 3 (Legacy stub + v2 + v3) |
| **Legacy hoạt động?** | Co - write-through SQL (MySQL) | Khong - class stub (`pass`) |
| **Airflow DB** | 1 MySQL | v2: 1 PostgreSQL, v3: 2 PostgreSQL (prod + dev) |
| **Spark history parser** | Co (V3) | Co (v3) |
| **Feature store / column lineage** | Co (`MERGE_FEATURE_TASKS`) | Khong |
| **Graph visualization (draw_group)** | Khong (can implement) | Co (DataLineagev2) |
| **Prod/dev separation** | Khong | Co (v3: `/dev` prefix, `airflow_env` filter) |

---

## 2) Kiến trúc so sánh

### VNPT

```mermaid
flowchart LR
  subgraph Legacy
    direction TB
    A1[ETL script goi log_io] --> A2[MySQL tables]
    A2 --> A3[2 DiGraph: gA + gB]
    A3 --> A4[trace_outputs/inputs]
  end

  subgraph V3
    direction TB
    B1[dag_log.py: Airflow + Spark] --> B2[Parquet HDFS]
    B2 --> B3[1 DiGraph]
    B3 --> B4[trace_path / get_lineage_df]
  end
```

### VT

```mermaid
flowchart LR
  subgraph v2-Legacy
    direction TB
    C1[dag_log.py: Airflow log markers] --> C2[Parquet HDFS]
    C2 --> C3[1 DiGraph: script-based]
    C3 --> C4[trace_paths / draw_group]
  end

  subgraph v3
    direction TB
    D1[dag_log_v2.py: Airflow + Spark] --> D2[Parquet HDFS v3]
    D2 --> D3[1 DiGraph: dag:task-based]
    D3 --> D4[trace_path / get_lineage_df]
  end
```

---

## 3) Chi tiet so sanh tung module

### 3.1 Ingestion pipeline

| | VNPT Legacy | VNPT V3 (`dag_log.py`) | VT v2 (`dag_log.py`) | VT v3 (`dag_log_v2.py`) |
|---|---|---|---|---|
| **Cach thu thap** | Script tu goi `log_io()` | Quet Airflow log + Spark history | Quet Airflow log markers (`LOG input/output`) | Quet Airflow log + Spark history |
| **Airflow DB** | Khong | 1 MySQL | 1 PostgreSQL | 2 PostgreSQL (prod + dev) |
| **Spark parser** | Khong | Co | Khong | Co (tu `etl.common`) |
| **Dev env support** | Khong | Khong | Khong | Co (`/dev` prefix, `logs_dev`) |
| **Luu tru** | MySQL tables | Parquet `/project/data_lineage/v3/run_date=...` | Parquet `hdfs://cicdataha/project/data_lineage/execution_date=...` | Parquet `hdfs://cicdataha/project/data_lineage/v3/run_date=...` |
| **Lookback** | N/A | 30 ngay | 14 ngay | 30 ngay |

### 3.2 Spark log parser (`analyze_spark_log.py`)

| | VNPT | VT |
|---|---|---|
| **File location** | `vnpt/src/analyze_spark_log.py` | `vt/src/analyze_spark_log.py` |
| **Import** | Tu `etl.common.data_lineage.analyze_spark_log` | Tu `etl.common.data_lineage.analyze_spark_log` |
| **HDFS access** | Direct `spark.read.text(path)` | Qua `HDFSClient` (check existence + ownership) |
| **Multi-cluster** | Khong (1 cluster: `master01.cicdata.io`) | Co (3 clusters: `cicdata-consumer`, `datanest-ha`, `cicdataha`) |
| **clean_location** | Khong | Co (xu ly `/rawdata/MHTT`) |
| **Output** | `List[dict] {app_id, job_desc, type, path}` | Giong |
| **Column lineage** | Co (`get_application_input_paths_and_schema`) | Khong |

### 3.3 Query/trace layer

| | VNPT Legacy | VNPT V3 | VT v2 | VT v3 |
|---|---|---|---|---|
| **Class** | `DataLineage` | `DataLineageV3` | `DataLineagev2` | `DataLineagev3` |
| **Graph** | 2 DiGraph (gA, gB) | 1 DiGraph | 1 DiGraph | 1 DiGraph |
| **Node labels** | path, script, dag | path (trimmed), `dag_id: task_id` | path (shortened), script (shortened) | path (trimmed), `dag_id: task_id` |
| **Trace** | `shortest_path_length` | `get_predecessors/successors` recursive | `get_predecessors/successors` recursive | `get_predecessors_v3/successors_v3` recursive |
| **draw_group** | Khong | Khong | **Co** (matplotlib + graphviz) | Khong |
| **Prod/dev filter** | Khong | Khong | Khong | **Co** (`airflow_env='prod'/'dev'`) |
| **date_mode** | Khong | `include_date` bool | `NON_DATE` / date mode | `include_date` bool |
| **Lookback** | N/A | 30 ngay (configurable) | 14 ngay (hardcode) | 14 ngay (hardcode) |

---

## 4) Schema comparison

### 4.1 Lineage parquet output

**VNPT V3** (`/project/data_lineage/v3/run_date=...`):

| Column | Type |
|---|---|
| dag_id | string |
| task_id | string |
| execution_time | timestamp |
| try_ordinal | int |
| bash_command | string |
| script | string |
| application_id | string |
| job_description | string |
| type | string (`input`/`output`) |
| path | string |
| latest_run_time | timestamp |
| execution_date | date |
| run_date | string (partition) |

**VT v2** (`hdfs://cicdataha/project/data_lineage/execution_date=...`):

| Column | Type |
|---|---|
| dag_id | string |
| task_id | string |
| execution_time | timestamp |
| bash_command | string |
| try_ordinal | int |
| script | string |
| start_node | string |
| end_node | string |
| execution_date | date (partition) |

**VT v3** (`hdfs://cicdataha/project/data_lineage/v3/run_date=...`):

| Column | Type |
|---|---|
| dag_id | string |
| task_id | string |
| execution_time | timestamp |
| try_ordinal | int |
| bash_command | string |
| script | string |
| application_id | string |
| job_description | string |
| type | string (`input`/`output`) |
| path | string |
| latest_run_time | timestamp |
| execution_date | date |
| run_date | string (partition) |

**VNPT Feature Store** (khong co o VT):

| Column | Type |
|---|---|
| dag_id | string |
| task_id | string |
| execution_time | timestamp |
| type | string (`production`) |
| path | string |
| column | string |
| execution_date | date |
| run_date | string (partition) |

---

## 5) Diem khac biet quan trong

### 5.1 VNPT co ma VT khong

- **Legacy hoat dong**: VNPT co `DataLineage` class day du voi `log_io()`, `log_dag()`, `trace_outputs/inputs()`, luu MySQL. VT chi co stub.
- **Column lineage**: VNPT co `MERGE_FEATURE_TASKS` + `get_application_input_paths_and_schema()` de extract column tu Spark ReadSchema.
- **Feature store parquet**: VNPT ghi them parquet rieng cho feature store.

### 5.2 VT co ma VNPT khong

- **Graph visualization**: VT `DataLineagev2.draw_group()` ve graph bang matplotlib + graphviz. VNPT chua co.
- **Multi Airflow DB**: VT v3 query 2 DB (prod + dev). VNPT chi query 1.
- **Dev environment**: VT v3 prefix `/dev` cho dev DAGs, filter bang `airflow_env`. VNPT khong phan biet.
- **Multi HDFS cluster**: VT `HDFSClient` check 3 clusters. VNPT chi access 1 cluster.
- **trace_paths return value**: VT v2 `trace_paths()` tra ve `List[Tuple]` de su dung tiep. VNPT V3 `trace_path()` chi print.

### 5.3 Diem chung

- Ca hai deu dung `networkx DiGraph` cho graph traversal
- Ca hai deu parse `SparkListenerSQLExecutionStart` events
- Ca hai deu detect: `FileScan` (input), `Delta merge` (output), `InsertIntoHadoop` (output)
- Ca hai deu co logic `correct_input_paths` khi Spark log bi truncate (`...`)
- Ca hai deu co `EXPORT_AND_METRIC` exclusion list

---

## 6) Goi y hoc hoi lan nhau

| Tinh nang | Tu | Sang | Ly do |
|---|---|---|---|
| `draw_group()` | VT | VNPT | VNPT chua co visualization |
| Column lineage | VNPT | VT | VT chua co feature store |
| Multi-DB support | VT | VNPT | VNPT co the can dev environment |
| `airflow_env` filter | VT | VNPT | Phan biet prod/dev trong trace |
| Legacy SQL lineage | VNPT | VT | VT legacy bi stub, mat kha nang write-through |
| HDFSClient multi-cluster | VT | VNPT | VNPT access truc tiep, de gap loi |
