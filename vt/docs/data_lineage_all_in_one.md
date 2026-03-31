# VT Data Lineage (All-in-One)

Tài liệu này mô tả end-to-end hệ thống data lineage cho telco `vt` trong repo.

**Mục lục:**

1. Mục tiêu & cách hệ thống trả lời câu hỏi
2. Ba thế hệ lineage trong VT: Legacy, v2, v3
3. Kiến trúc chi tiết: Input/Output & Schema từng step
4. Flow chart end-to-end (cả v2 và v3)
5. Flow chart cho phần query/trace
6. Cách dùng (usage) cho VT
7. Cách test & checklist hồi quy
8. Troubleshooting
9. Best practice & Enhance ideas
10. Roadmap thiết kế

---

## 1) Mục tiêu & cách hệ thống trả lời câu hỏi

Hệ thống giúp trả lời:

- Task Airflow nào đã đọc dữ liệu từ đâu (`input path`)?
- Task đó ghi ra đâu (`output path`)?
- Từ một `dataset/path`, những DAG/task nào upstream/downstream có liên quan?
- Run cuối cùng của DAG là lúc nào, trạng thái ra sao?

Lineage hiện tại là **log-driven**, thiên về **path-level**:

- **v2 (Legacy)**: parse trực tiếp `INPUT_INDICATOR/OUTPUT_INDICATOR` từ Airflow log file trên HDFS — không qua Spark history.
- **v3**: parse **Spark history log** (giống VNPT) — chính xác hơn, thêm `application_id`, `run_time`, hỗ trợ cả prod + dev environment.

---

## 2) Ba thế hệ lineage trong VT: Legacy, v2, v3

Repo VT có **3 class lineage** khác nhau. Hiểu quan hệ giữa chúng giúp bạn biết nên dùng cái nào và vì sao.

### So sánh nhanh: `DataLineage` (stub) vs `DataLineagev2` vs `DataLineagev3`

```mermaid
flowchart LR
  subgraph STUB["DataLineage - Stub"]
    direction TB
    S1[log_io method] --> S2[Body = pass]
  end

  subgraph V2["DataLineagev2 - Legacy"]
    direction TB
    L1[dag_log.py quet Airflow + HDFS logs] --> L2[Ghi parquet theo execution_date]
    L2 --> L3[Load parquet thanh DiGraph]
    L3 --> L4[get_lineage_df / trace_paths / draw_group]
  end

  subgraph V3["DataLineagev3 - Current"]
    direction TB
    V1[dag_log_v2.py quet Airflow + Spark] --> V2a[Ghi parquet theo run_date]
    V2a --> V3a[Load parquet thanh DiGraph]
    V3a --> V4[get_lineage_df / trace_path / get_dag_run_df]
  end

  STUB -.->|"evolution"| V2
  V2 -.->|"evolution"| V3
```

Chi tiết bên trong mỗi pipeline:

- **DataLineage (stub)**: class rỗng, `log_io` tồn tại nhưng body là `pass` — không có logic thực tế.
- **DataLineagev2 (Legacy)**: parquet trên HDFS (`LINEAGE_PATH = hdfs://cicdataha/project/data_lineage/execution_date=*`) -> 1 graph (`short_start_node -> short_end_node` qua `shorting_node()`) -> trace bằng `predecessors/successors` + distance.
- **DataLineagev3 (Current)**: parquet trên HDFS (`LINEAGE_V3_PATH = hdfs://cicdataha/project/data_lineage/v3`) -> 1 graph (`start_node -> end_node` qua `create_node()`) -> trace bằng `predecessors/successors` + distance + airflow_env filter.

### Bảng so sánh chi tiết v2 vs v3

| | `DataLineagev2` (Legacy) | `DataLineagev3` (Current) |
|---|---|---|
| **Thu thập lineage** | `dag_log.py` quét Airflow DB + đọc `INPUT_INDICATOR/OUTPUT_INDICATOR` markers trực tiếp từ Airflow log files trên HDFS | `dag_log_v2.py` quét Airflow DB + parse Spark history log qua `analyze_spark_log.py` |
| **Airflow DB** | 1 DB PostgreSQL: `airflow` | 2 DB PostgreSQL: `airflow_db` + `airflow_dev_db` |
| **Airflow query** | Chỉ query `rendered_task_instance_fields` (không JOIN `log` table — không có `run_time`) | JOIN `rendered_task_instance_fields` với `log` table (có `run_time`) |
| **I/O detection** | Đọc `INPUT_INDICATOR` / `OUTPUT_INDICATOR` markers từ Airflow log files | Parse Spark history JSON qua `get_application_io()` |
| **Lưu trữ** | Parquet trên HDFS theo `execution_date` | Parquet trên HDFS theo `run_date` |
| **HDFS path** | `hdfs://cicdataha/project/data_lineage/execution_date={date}` | `hdfs://cicdataha/project/data_lineage/v3/run_date=YYYY-MM-DD` |
| **Graph model** | 1 DiGraph: `short_start_node -> short_end_node` qua `shorting_node()` | 1 DiGraph: `start_node -> end_node` qua `create_node()` |
| **Node types** | path (shortened), script name | path (trimmed), `"dag_id: task_id"` |
| **Query method** | `get_lineage_df(dag_id, task_id, specific_node, date_mode, max_distance)` | `get_lineage_df(specific_node, trace_type, order_by, max_distance, airflow_env)` |
| **Environment** | Chỉ prod | Prod + Dev (prefix `/dev ` cho dev DAGs) |
| **Visualization** | `draw_group()` — matplotlib + graphviz_layout | Không có built-in visualization |
| **Ưu điểm** | Đơn giản, không cần Spark history | Chính xác hơn (Spark history), hỗ trợ prod/dev, có `run_time` |
| **Nhược điểm** | Phụ thuộc markers trong log, miss jobs không có marker | Phụ thuộc Spark history parser; phức tạp hơn |

### Flow diagram cho v2 pipeline (dag_log.py)

```mermaid
flowchart TD
  A[Airflow PostgreSQL DB] --> B[dag_log.py: query rendered_task_instance_fields]
  B --> C[DataFrame airflow_runs]

  D[HDFS Airflow logs] --> E[dag_log.py: scan log dirs]
  E --> F[Doc tung log file]
  F --> G[Tim INPUT_INDICATOR / OUTPUT_INDICATOR]
  G --> H[create_log_io: tao edges]

  C --> I[Ket hop: airflow_runs + edges]
  H --> I

  I --> J[Write parquet]
  J --> K["hdfs://cicdataha/project/data_lineage/execution_date={date}"]
  K --> L[DataLineagev2: load + build DiGraph]
  L --> M[get_lineage_df / trace_paths / draw_group]
```

### Flow diagram cho v3 pipeline (dag_log_v2.py)

```mermaid
flowchart TD
  A1[Airflow PostgreSQL: airflow_db] --> B1[dag_log_v2.py: query + JOIN log table]
  A2[Airflow PostgreSQL: airflow_dev_db] --> B1

  B1 --> C1[DataFrame airflow_runs with run_time]

  D1[HDFS: /apps/airflow/logs] --> E1[dag_log_v2.py: scan log dirs prod]
  D2[HDFS: /apps/airflow/logs_dev] --> E2[dag_log_v2.py: scan log dirs dev]

  E1 --> F1[Extract application_id tu log files]
  E2 --> F1

  F1 --> G1[analyze_spark_log.py: parse Spark history]
  G1 --> H1[List I/O paths per application]

  C1 --> I1[Ket hop: airflow_runs + I/O paths]
  H1 --> I1

  I1 --> J1[Prefix dag_id voi '/dev ' cho dev DAGs]
  J1 --> K1[Write parquet]
  K1 --> L1["hdfs://cicdataha/project/data_lineage/v3/run_date=YYYY-MM-DD"]

  L1 --> M1[DataLineagev3: load + build DiGraph]
  M1 --> N1[get_lineage_df / trace_path / get_dag_run_df]
```

### Schema cho v2 legacy parquet output (dag_log.py)

| Column | Type | Nullable | Mô tả |
|---|---|---|---|
| `dag_id` | string | No | ID của DAG |
| `task_id` | string | No | ID của task |
| `execution_time` | string | No | Thời điểm execution |
| `bash_command` | string | Yes | Lệnh bash trích từ rendered_fields |
| `try_ordinal` | int | No | Số attempt (1, 2, ...) |
| `script` | string | Yes | Parsed từ bash_command |
| `start_node` | string | No | Input path hoặc script |
| `end_node` | string | No | Script hoặc output path |
| `execution_date` | string | No | Partition key = ngày chạy |

### Schema cho v3 parquet output (dag_log_v2.py)

| Column | Type | Nullable | Mô tả |
|---|---|---|---|
| `dag_id` | string | No | ID của DAG (prefix `/dev ` nếu dev environment) |
| `task_id` | string | No | ID của task |
| `execution_time` | string | No | Thời điểm execution |
| `try_ordinal` | int | No | Số attempt (1, 2, ...) |
| `run_time` | long | Yes | Timestamp chạy gần nhất (từ bảng `log`, epoch nanoseconds) |
| `bash_command` | string | Yes | Lệnh bash gốc |
| `script` | string | Yes | Parsed từ bash_command |
| `application_id` | string | No | Spark application ID |
| `job_description` | string | No | SQL execution event description |
| `type` | string | No | `"input"` hoặc `"output"` |
| `path` | string | No | HDFS path đã extract |
| `latest_run_time` | timestamp | Yes | `round(run_time / 1e9, 0).cast(timestamp)` — derived |
| `execution_date` | date | No | `to_date(execution_time)` — derived |
| `run_date` | string | No | Partition key = `YYYY-MM-DD` |

### Bảng Functions I/O tổng hợp

| Module | Hàm | Input | Output |
|---|---|---|---|
| `dag_log.py` | `main()` | Airflow PostgreSQL + HDFS logs | Parquet tại `LINEAGE_PATH/execution_date={date}` |
| `dag_log.py` | `create_log_io(input_path, output_path, script)` | input_path, output_path, script strings | `List[dict]` edges: `{start_node, end_node}` |
| `dag_log_v2.py` | `main()` | 2 Airflow PostgreSQL DBs + HDFS logs + Spark history | Parquet tại `LINEAGE_V3_PATH/run_date=YYYY-MM-DD` |
| `dag_log_v2.py` | `get_application_io()` (delegated) | SparkSession + application_id | `List[dict] {application_id, job_description, type, path}` |
| `analyze_spark_log.py` | `get_application_io(spark, app_id)` | SparkSession + app_id string | `List[dict] {application_id, job_description, type, path}` |
| `analyze_spark_log.py` | `get_filescan_paths(event)` | 1 SQL event dict | `List[str]` HDFS paths |
| `analyze_spark_log.py` | `get_deltamerge_paths(event)` | 1 SQL event dict | `List[str]` HDFS paths |
| `analyze_spark_log.py` | `get_inserthadoop_paths(event)` | 1 SQL event dict | `List[str]` HDFS paths |
| `analyze_spark_log.py` | `clean_location(path)` | HDFS path string | Cleaned path (special `/rawdata/MHTT` handling) |
| `analyze_spark_log.py` | `clean_partition(filters)` | string | `List[str]` partition suffixes |
| `analyze_spark_log.py` | `is_io_job(description)` | string | `bool` |
| `analyze_spark_log.py` | `is_delta_io_job(description)` | string | `bool` |
| `data_lineage.py` | `DataLineage.log_io()` | — | — (stub, body = `pass`) |
| `data_lineage.py` | `DataLineagev2.__init__(spark)` | SparkSession | `self.df`, `self.G` (DiGraph) |
| `data_lineage.py` | `DataLineagev2.get_lineage_df(...)` | dag_id / task_id / specific_node + options | pandas DataFrame |
| `data_lineage.py` | `DataLineagev2.trace_paths(...)` | specific_node + trace_type + options | `List[Tuple[str, str, int]]` |
| `data_lineage.py` | `DataLineagev2.draw_group(...)` | specific_node + options | matplotlib figure (graphviz_layout) |
| `data_lineage.py` | `DataLineagev3.__init__(spark)` | SparkSession | `self.df`, `self.G` (DiGraph) |
| `data_lineage.py` | `DataLineagev3.get_lineage_df(...)` | specific_node + trace_type + options | pandas DataFrame |
| `data_lineage.py` | `DataLineagev3.trace_path(...)` | specific_node + trace_type + options | `List[Tuple[str, str, int]]` |
| `data_lineage.py` | `DataLineagev3.get_dag_run_df(...)` | dag_id + only_latest_runs | pandas DataFrame |

### Khi nào nên dùng cái nào?

- **DataLineage (stub)**: **Không dùng** — class rỗng, chỉ tồn tại cho backward compatibility.
- **DataLineagev2 (Legacy)**: khi bạn chỉ cần lineage nhanh từ `INPUT_INDICATOR/OUTPUT_INDICATOR` markers trong Airflow logs. Đơn giản nhưng không cover hết.
- **DataLineagev3 (Current)**: khi bạn muốn lineage **chính xác nhất** dựa trên Spark history, hỗ trợ **prod + dev**, có `run_time` và `application_id`. **Đây là phiên bản nên dùng.**
- **Kết hợp**: dùng v3 làm baseline; nếu có job đặc biệt không qua Spark, có thể tham khảo v2 marker-based.

---

## 3) Kiến trúc chi tiết: Input/Output & Schema từng step

### A) `dag_log.py` — v2 Ingestion pipeline (4 step)

#### Step A1: Query Airflow metadata DB

```
Input:  Airflow PostgreSQL (postgresql+psycopg2://airflow:123@localhost/airflow)
        Bảng: rendered_task_instance_fields
        Filter: execution_date trong khoảng lookback
Output: pandas DataFrame "airflow_runs"
```

| Column | Type | Mô tả |
|---|---|---|
| `dag_id` | string | ID của DAG |
| `task_id` | string | ID của task |
| `execution_time` | string | Thời điểm execution (= execution_date) |
| `rendered_fields` | string | JSON rendered fields |
| `bash_command` | string | Lệnh bash trích từ rendered_fields |
| `script` | string | Derived: parse bash_command ra script path |

> **Khác biệt với VNPT:** VT chỉ query `rendered_task_instance_fields`, **không JOIN** với bảng `log` — do đó **không có `run_time`** trong output v2.

#### Step A2: Scan Airflow log directories trên HDFS

```
Input:  HDFS: /apps/airflow/logs/{dag_id}/{task_id}/{execution_date}/
        Filter: file theo ngày cần xử lý
Output: List[str] log_dirs — danh sách thư mục log cần xử lý
```

#### Step A3: Đọc log files và tìm INPUT_INDICATOR / OUTPUT_INDICATOR

```
Input:  Từng file trong log_dirs (1.log, 2.log, ...)
        Tìm dòng chứa INPUT_INDICATOR hoặc OUTPUT_INDICATOR
Output: input_paths, output_paths cho từng task
        try_ordinal (int, e.g. 1, 2)
```

> **Khác biệt với VNPT:** VT v2 **không dùng Spark history**. Thay vào đó, script ETL phải in ra marker `INPUT_INDICATOR` / `OUTPUT_INDICATOR` trong Airflow log, và `dag_log.py` scan trực tiếp.

#### Step A4: Tạo edges và ghi parquet

```
Input:  airflow_runs + input_paths/output_paths từ Step A3
        Gọi create_log_io() để tạo edges: input_path -> script, script -> output_path
Output: Parquet tại hdfs://cicdataha/project/data_lineage/execution_date={date}
```

`create_log_io(input_path, output_path, script)` tạo:

| Edge | start_node | end_node |
|---|---|---|
| Input edge | `input_path` | `script` |
| Output edge | `script` | `output_path` |

**v2 Parquet schema** (output của dag_log.py):

| Column | Type | Nullable | Mô tả |
|---|---|---|---|
| `dag_id` | string | No | ID của DAG |
| `task_id` | string | No | ID của task |
| `execution_time` | string | No | Thời điểm execution |
| `bash_command` | string | Yes | Lệnh bash gốc |
| `try_ordinal` | int | No | Số attempt |
| `script` | string | Yes | Parsed từ bash_command |
| `start_node` | string | No | Input path hoặc script |
| `end_node` | string | No | Script hoặc output path |
| `execution_date` | string | No | Partition key |

---

### B) `dag_log_v2.py` — v3 Ingestion pipeline (5 step)

#### Step B1: Query 2 Airflow metadata DBs

```
Input:  Airflow PostgreSQL prod (airflow_db credentials)
        Airflow PostgreSQL dev  (airflow_dev_db credentials)
        Bảng: rendered_task_instance_fields JOIN log
        Filter: execution_date trong khoảng lookback
Output: pandas DataFrame "airflow_runs" (chứa cả prod và dev)
```

| Column | Type | Mô tả |
|---|---|---|
| `dag_id` | string | ID của DAG |
| `task_id` | string | ID của task |
| `execution_time` | datetime | Thời điểm execution (= execution_date) |
| `rendered_fields` | string | JSON rendered fields |
| `bash_command` | string | Lệnh bash trích từ rendered_fields |
| `run_time` | long | Timestamp chạy gần nhất (từ bảng `log`, lấy `dttm` desc, `rn=1`) |
| `script` | string | Derived: parse bash_command ra script path |

> **Khác biệt quan trọng:** v3 JOIN với bảng `log` (giống VNPT) nên có `run_time`. Ngoài ra query **2 DB** (prod + dev).

#### Step B2: Scan Airflow log directories trên HDFS (cả prod và dev)

```
Input:  HDFS prod: /apps/airflow/logs/{dag_id}/{task_id}/{execution_date}/
        HDFS dev:  /apps/airflow/logs_dev/{dag_id}/{task_id}/{execution_date}/
        Dev chỉ scan cho danh sách DAGs dev cụ thể
Output: List[str] log_dirs — danh sách thư mục log cần xử lý
```

> VT v3 scan **2 thư mục log**: `AIRFLOW_LOG_PATH = '/apps/airflow/logs'` (prod) và `AIRFLOW_DEV_LOG_PATH = '/apps/airflow/logs_dev'` (dev). Dev chỉ scan cho danh sách DAGs được whitelist.

#### Step B3: Extract application_id từ Airflow log files

```
Input:  Từng file trong log_dirs (1.log, 2.log — mỗi file = 1 attempt)
        Tìm dòng chứa "applicationId" + dòng "Marking task as SUCCESS"
Output: application_id (string, e.g. "application_1688445091483_48400")
        try_ordinal (int, e.g. 1, 2)
```

#### Step B4: Parse Spark history log (gọi analyze_spark_log.py)

```
Input:  Spark history JSON trên HDFS (tìm qua HDFSClient, check multiple clusters)
        Mỗi dòng = 1 JSON event, chỉ parse SparkListenerSQLExecutionStart
Output: List[dict] app_paths
```

Mỗi dict trong `app_paths`:

| Key | Type | Mô tả |
|---|---|---|
| `application_id` | string | Spark application ID |
| `job_description` | string | SQL execution event description |
| `type` | string | `"input"` hoặc `"output"` |
| `path` | string | HDFS path đã extract |

#### Step B5: Tổng hợp và ghi parquet

```
Input:  airflow_runs (Step B1) + app_paths (Step B4)
        Prefix dag_id với "/dev " cho dev environment DAGs
Output: Parquet tại hdfs://cicdataha/project/data_lineage/v3/run_date=YYYY-MM-DD
```

**v3 Parquet schema** (output của dag_log_v2.py):

| Column | Type | Nullable | Mô tả |
|---|---|---|---|
| `dag_id` | string | No | ID của DAG (prefix `/dev ` nếu dev) |
| `task_id` | string | No | ID của task |
| `execution_time` | string | No | Thời điểm execution |
| `try_ordinal` | int | No | Số attempt |
| `run_time` | long | Yes | Epoch nanoseconds từ bảng `log` |
| `bash_command` | string | Yes | Lệnh bash gốc |
| `script` | string | Yes | Parsed từ bash_command |
| `application_id` | string | No | Spark application ID |
| `job_description` | string | No | SQL event description |
| `type` | string | No | `"input"` hoặc `"output"` |
| `path` | string | No | HDFS path |
| `latest_run_time` | timestamp | Yes | Derived: `round(run_time / 1e9, 0).cast(timestamp)` |
| `execution_date` | date | No | Derived: `to_date(execution_time)` |
| `run_date` | string | No | Partition key = `YYYY-MM-DD` |

---

### C) `analyze_spark_log.py` — Parser chi tiết

```
Input:  Spark history JSON trên HDFS
        Tìm file qua HDFSClient, check multiple HDFS clusters:
          cicdata-consumer, datanest-ha, cicdataha
        Check file ownership: nếu owner == 'jupyter' thì không access được
Output: List[dict] {application_id, job_description, type, path}
```

Bảng tổng hợp tất cả hàm, input/output:

| Hàm | Input | Output | Mô tả |
|---|---|---|---|
| `get_application_io(spark, app_id)` | SparkSession + app_id string | `List[dict]` `{application_id, job_description, type, path}` | Entry point chính: đọc log, parse events, trả I/O |
| `get_filescan_paths(event)` | 1 SQL event dict | `List[str]` HDFS paths | Extract input paths từ FileScan trong spark plan |
| `get_deltamerge_paths(event)` | 1 SQL event dict | `List[str]` HDFS paths | Detect Delta merge output paths |
| `get_inserthadoop_paths(event)` | 1 SQL event dict | `List[str]` HDFS paths | Detect InsertIntoHadoop output paths |
| `clean_location(path)` | HDFS path string | Cleaned path string | Xử lý đặc biệt cho `/rawdata/MHTT` |
| `clean_partition(partition_filters)` | string | `List[str]` partition suffixes | Parse partition filter thành date suffixes |
| `is_io_job(job_description)` | string | `bool` | Filter: có phải I/O job không |
| `is_delta_io_job(job_description)` | string | `bool` | Filter: có phải Delta I/O job không |

Logic extract chi tiết:

| Loại | Hàm | Cách detect |
|---|---|---|
| **Input** | `get_filescan_paths(event)` | Tìm `Scan parquet/text/csv` trong spark plan -> lấy `Location` + `PartitionFilters` |
| **Output (Delta)** | `get_deltamerge_paths(event)` | Detect `MergeIntoCommand` trong details + `Scan ExistingRDD Delta Table State` -> lấy path trước `/_delta_log` |
| **Output (Insert)** | `get_inserthadoop_paths(event)` | Detect `Execute InsertIntoHadoopFsRelationCommand` trong root node -> lấy path từ simpleString |
| **Filter** | `is_io_job(description)` | Chỉ giữ job chứa I/O-related markers trong description |

VT-specific:

- **HDFSClient**: dùng `HDFSClient` (không phải Spark) để tìm file spark history. Check lần lượt trên nhiều HDFS clusters: `cicdata-consumer`, `datanest-ha`, `cicdataha`.
- **Ownership check**: nếu `owner == 'jupyter'` thì file không access được → skip.
- **`clean_location()`**: xử lý đặc biệt cho path dạng `/rawdata/MHTT`.

---

### D) `DataLineagev2` — Query/trace (từ dag_log.py legacy parquet)

#### Step D1: `__init__` — Load parquet + build graph

```
Input:  Parquet tại LINEAGE_PATH = 'hdfs://cicdataha/project/data_lineage/execution_date=*'
        Filter: 14-day lookback
Output: self.df, self.G (networkx.DiGraph)
```

**`self.df`** (pandas DataFrame sau khi load):

| Column | Type | Mô tả |
|---|---|---|
| (tất cả columns từ v2 parquet) | | dag_id, task_id, execution_time, script, start_node, end_node, ... |
| `short_start_node` | string | `shorting_node(start_node)` — rút gọn path |
| `short_end_node` | string | `shorting_node(end_node)` — rút gọn path |

**`self.G`** = `nx.from_pandas_edgelist(df, 'short_start_node', 'short_end_node', create_using=nx.DiGraph)` — graph dựa trên node đã rút gọn.

#### Step D2: `get_lineage_df(dag_id, task_id, specific_node, date_mode, max_distance)` — Query lineage

```
Input:  Có thể query bằng 1 trong 3 cách:
        - dag_id (string): lọc theo DAG
        - task_id (string): lọc theo task
        - specific_node (string): node cụ thể trong graph
        date_mode: chế độ xử lý date
        max_distance: int hoặc None — giới hạn khoảng cách trace
Output: pandas DataFrame chứa upstream/downstream nodes
```

Output DataFrame schema:

| Column | Type | Mô tả |
|---|---|---|
| `distance` | int | Âm = upstream, dương = downstream, 0 = chính node |
| `dag_id` | string | |
| `task_id` | string | |
| `script` | string | Script path |
| `start_node` | string | |
| `end_node` | string | |
| `execution_time` | string | |

#### Step D3: `trace_paths(specific_node, trace_type, trace_mode, order_by, date_mode, max_distance)` — Trace lineage

```
Input:  specific_node (string) — node trong graph
        trace_type: "all" | "input" | "output"
        trace_mode: chế độ trace
        order_by: "dag" | "distance"
        date_mode: chế độ xử lý date
        max_distance: int hoặc None
Output: List[Tuple[str, str, int]] — (node, type, distance) tuples
```

#### Step D4: `draw_group(specific_node, date_mode, max_distance)` — Vẽ graph

```
Input:  specific_node (string) — node trung tâm
        date_mode: chế độ xử lý date
        max_distance: int hoặc None
Output: matplotlib figure
        - Sử dụng graphviz_layout (prog='dot')
        - Script nodes: green hexagon ('h')
        - Path nodes: yellow circle ('o')
```

---

### E) `DataLineagev3` — Query/trace (từ dag_log_v2.py v3 parquet)

#### Step E1: `__init__` — Load parquet + build graph

```
Input:  Parquet tại LINEAGE_V3_PATH = 'hdfs://cicdataha/project/data_lineage/v3'
        Filter: 14-day lookback
Output: self.df, self.G (networkx.DiGraph)
```

**`self.df`** (pandas DataFrame sau khi load + derive):

| Column | Type | Mô tả |
|---|---|---|
| (tất cả columns từ v3 parquet) | | dag_id, task_id, execution_time, path, type, application_id, ... |
| `start_node` | string | Nếu `type='input'`: `create_node(path)`. Nếu không: `"dag_id: task_id"` |
| `end_node` | string | Nếu `type='output'`: `create_node(path)`. Nếu không: `"dag_id: task_id"` |
| `latest_execution_time` | timestamp | `max(execution_time)` per `(dag_id, task_id)` |

`create_node(path)` = normalize/trim path (tương tự `shorten_path` ở VNPT):
- Bỏ HDFS prefix
- Cắt partition suffix (date-based partitions)

**`self.G`** = `nx.from_pandas_edgelist(df, 'start_node', 'end_node', create_using=nx.DiGraph)` — graph từ latest runs.

#### Step E2: `get_lineage_df(specific_node, trace_type, order_by, max_distance, airflow_env)` — Query lineage

```
Input:  specific_node (string) — phải khớp label trong self.G
        trace_type: "all" | "input" | "output"
        order_by: "dag" | "distance"
        max_distance: int hoặc None
        airflow_env: None | "prod" | "dev" — filter theo environment
Output: pandas DataFrame
```

Output DataFrame schema:

| Column | Type | Mô tả |
|---|---|---|
| `distance` | int | Âm = upstream, dương = downstream, 0 = chính node |
| `dag_id` | string | |
| `task_id` | string | |
| `run_date` | string | |
| `latest_run_time` | timestamp | |
| `execution_time` | timestamp | |
| `script` | string | Script path |
| `application_id` | string | Spark application ID |
| `type` | string | `"input"` / `"output"` |
| `path` | string | HDFS path (trimmed) |

`airflow_env` filter:
- `None`: trả tất cả (prod + dev)
- `"prod"`: chỉ DAGs không có prefix `/dev `
- `"dev"`: chỉ DAGs có prefix `/dev `

#### Step E3: `trace_path(specific_node, trace_type, info, include_date, order_by, max_distance, airflow_env)` — In kết quả

```
Input:  specific_node + trace_type + info (string: fields to display)
        include_date: bool (giữ date trong path hay không)
        order_by: "dag" | "distance"
        airflow_env: None | "prod" | "dev"
Output: List[Tuple[str, str, int]] — (node, type, distance) tuples
        Print ra console, grouped by DAG hoặc distance
```

#### Step E4: `get_dag_run_df(dag_id, only_latest_runs)` — Xem runs

```
Input:  dag_id (string), only_latest_runs (bool, default True)
Output: pandas DataFrame
```

| Column | Type | Mô tả |
|---|---|---|
| `run_date` | string | |
| `latest_run_time` | timestamp | |
| `dag_id` | string | |
| `task_id` | string | |
| `execution_date` | date | |
| `type` | string | `"input"` / `"output"` |
| `path` | string | HDFS path |

---

## 4) Flow chart end-to-end (cả v2 và v3)

### V2 pipeline end-to-end

```mermaid
flowchart TD
  A["Airflow Scheduler + Tasks"] --> B["Airflow PostgreSQL DB"]
  A --> C["Airflow Log Files tren HDFS"]

  B --> D["dag_log.py Step A1: query airflow_runs"]
  C --> E["dag_log.py Step A2: scan log dirs"]
  E --> F["Step A3: doc INPUT/OUTPUT markers"]
  F --> G["create_log_io: tao edges"]

  D --> H["Step A4: tong hop lineage records"]
  G --> H

  H --> I["Write Parquet to HDFS"]
  I --> J["LINEAGE_PATH/execution_date={date}"]

  J --> K["DataLineagev2 init: load parquet"]
  K --> L["Build DiGraph tu short_start_node/short_end_node"]
  L --> M["get_lineage_df / trace_paths"]
  L --> N["draw_group: matplotlib visualization"]
```

### V3 pipeline end-to-end

```mermaid
flowchart TD
  A1["Airflow Scheduler + Tasks"] --> B1["Airflow PostgreSQL: airflow_db"]
  A1 --> B2["Airflow PostgreSQL: airflow_dev_db"]
  A1 --> C1["Airflow Log Files: /apps/airflow/logs"]
  A1 --> C2["Airflow Log Files: /apps/airflow/logs_dev"]

  B1 --> D1["dag_log_v2.py Step B1: query + JOIN log"]
  B2 --> D1

  C1 --> E1["Step B2: scan log dirs prod"]
  C2 --> E2["Step B2: scan log dirs dev"]

  E1 --> F1["Step B3: extract application_id"]
  E2 --> F1

  F1 --> G1["analyze_spark_log.py Step B4"]
  G1 --> H1["Extract I/O paths via Spark history"]
  H1 --> I1{Loai output}
  I1 --> J1["input: FileScan paths"]
  I1 --> J2["output: Delta merge paths"]
  I1 --> J3["output: InsertIntoHadoop paths"]

  D1 --> K1["Step B5: tong hop + prefix /dev"]
  J1 --> K1
  J2 --> K1
  J3 --> K1

  K1 --> L1["Write Parquet to HDFS"]
  L1 --> M1["LINEAGE_V3_PATH/run_date=YYYY-MM-DD"]

  M1 --> N1["DataLineagev3 init: load parquet"]
  N1 --> O1["Build DiGraph tu start_node/end_node"]
  O1 --> P1["get_lineage_df / trace_path"]
  O1 --> Q1["get_dag_run_df"]
```

---

## 5) Flow chart cho phần query/trace

### DataLineagev2 query flow

```mermaid
flowchart LR
  A["DataLineagev2 init"] --> B["Load parquet LINEAGE_PATH"]
  B --> C["shorting_node: rut gon paths"]
  C --> D["Build DiGraph: short_start_node -> short_end_node"]
  D --> E["Query: dag_id / task_id / specific_node"]
  E --> F["get_predecessors / get_successors + distance"]
  F --> G["get_lineage_df output"]
  F --> H["trace_paths output"]
  F --> I["draw_group: matplotlib visualization"]
```

### DataLineagev3 query flow

```mermaid
flowchart LR
  A["DataLineagev3 init"] --> B["Load parquet LINEAGE_V3_PATH"]
  B --> C["create_node: normalize paths"]
  C --> D["Keep latest run per dag_id+task_id"]
  D --> E["Build DiGraph: start_node -> end_node"]
  E --> F["Filter by airflow_env: prod/dev/all"]
  F --> G["get_predecessors / get_successors + distance"]
  G --> H["get_lineage_df output"]
  G --> I["trace_path output"]
  G --> J["get_dag_run_df: view recent runs"]
```

---

## 6) Cách dùng (usage) cho VT

### 6.0 Dùng v2 (DataLineagev2 — legacy)

Tạo object:

```python
from etl.common.data_lineage.data_lineage import DataLineagev2

dl_v2 = DataLineagev2(spark)
```

Query lineage theo dag_id:

```python
df = dl_v2.get_lineage_df(dag_id="my_dag")
```

Query lineage theo task_id:

```python
df = dl_v2.get_lineage_df(task_id="my_task")
```

Query lineage theo specific_node:

```python
df = dl_v2.get_lineage_df(specific_node="/path/to/dataset")
```

Trace paths:

```python
results = dl_v2.trace_paths(
    specific_node="/path/to/dataset",
    trace_type="all",       # "all" | "input" | "output"
    order_by="dag",          # "dag" | "distance"
    max_distance=3
)
# Return: List[Tuple[str, str, int]] — (node, type, distance)
```

Vẽ graph (matplotlib + graphviz_layout):

```python
dl_v2.draw_group(
    specific_node="/path/to/dataset",
    max_distance=3
)
# Green hexagon = script nodes
# Yellow circle = path nodes
```

### 6.1 Build lineage v3 (chạy ingestion dag_log_v2.py)

Chạy entrypoint:

- `vt/src/dag_log_v2.py`

Quan tâm:

- `curdate_str` (arg): `YYYY-MM-DD`
- Lookback mặc định: 30 ngày

Sau khi chạy:

- Kiểm tra parquet có dữ liệu ở `LINEAGE_V3_PATH/run_date=curdate_str`
- Kiểm tra có đủ cột schema v3 (ít nhất: `dag_id, task_id, execution_time, run_date, type, path, application_id`)
- DAGs dev phải có prefix `/dev ` trong `dag_id`

Build v2 legacy (nếu cần):

- `vt/src/dag_log.py`
- Output tại `hdfs://cicdataha/project/data_lineage/execution_date={date}`

### 6.2 Test parser Spark log

Chạy entrypoint:

- `vt/src/analyze_spark_log.py`

Input:

- `application_id` (arg)

Quan sát:

- output in ra bảng I/O records theo `type=input/output` và `path`
- Nếu file ownership = `'jupyter'`, sẽ skip (không access được)
- Path có `/rawdata/MHTT` sẽ được `clean_location()` xử lý đặc biệt

```python
from etl.common.data_lineage.analyze_spark_log import get_application_io

paths = get_application_io(spark, "application_1688445091483_48400")
for p in paths:
    print(f"{p['type']:8s} {p['path']}")
```

### 6.3 Query/trace v3

Tạo object:

```python
from etl.common.data_lineage.data_lineage import DataLineagev3

dl_v3 = DataLineagev3(spark)
```

Query lineage (trả DataFrame):

```python
df = dl_v3.get_lineage_df(
    specific_node="/path/to/dataset",
    trace_type="all",        # "all" | "input" | "output"
    order_by="dag",          # "dag" | "distance"
    max_distance=None,       # None = no limit
    airflow_env=None         # None = all, "prod", "dev"
)
```

Filter chỉ prod hoặc dev:

```python
df_prod = dl_v3.get_lineage_df(
    specific_node="/path/to/dataset",
    airflow_env="prod"
)

df_dev = dl_v3.get_lineage_df(
    specific_node="/path/to/dataset",
    airflow_env="dev"
)
```

Trace path (print ra console):

```python
results = dl_v3.trace_path(
    specific_node="/path/to/dataset",
    trace_type="all",
    info="dag, script, input_path, output_path",
    include_date=False,
    order_by="dag",
    max_distance=None,
    airflow_env=None
)
# Return: List[Tuple[str, str, int]] — (node, type, distance)
```

`trace_type`:

- `all`: upstream + downstream
- `input`: upstream (cái tạo ra node hiện tại)
- `output`: downstream (node hiện tại tạo ra cái gì)

`specific_node` phải **khớp label trong graph**:

- Nếu trace theo path: đảm bảo path đã được normalize đúng style của code (xem `create_node()`)
- Nếu trace theo task: node phải dạng `"dag_id: task_id"`

Xem runs gần đây:

```python
df_runs = dl_v3.get_dag_run_df(
    dag_id="my_dag",
    only_latest_runs=True
)
```

### 6.4 Vẽ graph (draw_group — chỉ v2)

`draw_group` chỉ có trong `DataLineagev2`:

```python
from etl.common.data_lineage.data_lineage import DataLineagev2

dl_v2 = DataLineagev2(spark)

dl_v2.draw_group(
    specific_node="/path/to/dataset",
    max_distance=3
)
```

Giải thích output:

- **Green hexagon** (`'h'`): script nodes (VD: `etl_script.py`)
- **Yellow circle** (`'o'`): path nodes (VD: `/data/rawdata/...`)
- Layout dùng `graphviz_layout` (prog=`'dot'`) — hierarchical top-to-bottom
- Upstream nodes ở trên, downstream ở dưới

> **Lưu ý:** `DataLineagev3` hiện **không có** built-in visualization. Nếu cần vẽ graph cho v3 data, có thể dùng v2 hoặc tự build matplotlib/graphviz từ `dl_v3.G`.

---

## 7) Cách test & checklist hồi quy (DE-friendly)

### 7.1 Smoke test ingestion v2 (dag_log.py)

- Chạy `dag_log.py` cho 1 `curdate_str` gần nhất
- Kiểm tra:
  - Số dòng > 0 ở `LINEAGE_PATH/execution_date={date}`
  - Có đủ cột: `dag_id, task_id, execution_time, script, start_node, end_node, execution_date`
  - `start_node` / `end_node` không toàn null

### 7.2 Smoke test ingestion v3 (dag_log_v2.py)

- Chạy `dag_log_v2.py` cho 1 `curdate_str` gần nhất
- Kiểm tra:
  - Số dòng > 0 ở `LINEAGE_V3_PATH/run_date=curdate_str`
  - Có đủ cột: `dag_id, task_id, execution_time, run_date, type, path, application_id`
  - DAGs dev có prefix `/dev ` trong `dag_id`
  - `latest_run_time` không toàn null
  - `execution_date` hợp lệ (date format)

### 7.3 Test parser bằng golden `application_id`

Chọn 5-10 `application_id` thật:

- 2-3 job chỉ có input/output rõ ràng
- 2 job có Delta merge
- 1-2 job có InsertIntoHadoop
- 1 job có path `/rawdata/MHTT` (test `clean_location()`)

Validate:

- Số lượng input/output extracted không = 0
- Path có partition suffix/date đúng theo pattern mong đợi
- `clean_location()` xử lý đúng `/rawdata/MHTT`
- File ownership check hoạt động (test với file owner = `'jupyter'`)

### 7.4 Test trace graph v2 theo `specific_node`

Chọn node test:

- `specific_node = "dag_id: task_id"` (an toàn hơn)
- hoặc `specific_node = path` (phải `shorting_node()` đúng)

Validate:

- `dl_v2.get_lineage_df(specific_node=...)` trả ít nhất 1 record
- `dl_v2.trace_paths(specific_node=..., trace_type="all")` trả ít nhất 1 tuple
- `dl_v2.draw_group(specific_node=...)` render graph không lỗi
- `distance` hợp lý (không bị "nhảy" xa ngoài kỳ vọng)

### 7.5 Test trace graph v3 theo `specific_node`

Chọn node test:

- `specific_node = "dag_id: task_id"` (an toàn hơn)
- hoặc `specific_node = path` (phải `create_node()` đúng)

Validate:

- `dl_v3.get_lineage_df(specific_node=..., trace_type="all")` trả ít nhất 1 record
- `dl_v3.trace_path(specific_node=..., trace_type="all")` trả ít nhất 1 tuple
- `distance` hợp lý
- Test `airflow_env` filter:
  - `airflow_env="prod"` chỉ trả DAGs không có `/dev ` prefix
  - `airflow_env="dev"` chỉ trả DAGs có `/dev ` prefix
  - `airflow_env=None` trả tất cả

### 7.6 Checklist hồi quy tổng hợp

| # | Test | Expected | Pass? |
|---|---|---|---|
| 1 | `dag_log.py` chạy không lỗi | Exit code 0 | |
| 2 | v2 parquet có dữ liệu | row count > 0 | |
| 3 | `dag_log_v2.py` chạy không lỗi | Exit code 0 | |
| 4 | v3 parquet có dữ liệu | row count > 0 | |
| 5 | Dev DAGs có prefix `/dev ` | Check dag_id column | |
| 6 | Parser trả I/O cho golden app_ids | paths count > 0 | |
| 7 | `clean_location()` MHTT | Path cleaned correctly | |
| 8 | DataLineagev2 build graph OK | `dl_v2.G.number_of_edges() > 0` | |
| 9 | DataLineagev3 build graph OK | `dl_v3.G.number_of_edges() > 0` | |
| 10 | v2 trace_paths trả kết quả | len(results) > 0 | |
| 11 | v3 trace_path trả kết quả | len(results) > 0 | |
| 12 | v3 airflow_env filter đúng | prod/dev separation correct | |
| 13 | v2 draw_group render OK | No matplotlib error | |

---

## 8) Troubleshooting (các lỗi thường gặp)

### 8.1 NetworkX `from_pandas_edgelist` không tồn tại

**Triệu chứng:**

- `AttributeError: module 'networkx' has no attribute 'from_pandas_edgelist'`

**Nguyên nhân:**

- `networkx` version quá cũ (< 2.0) không có hàm này.

**Hướng khắc phục:**

- Nâng version networkx, hoặc build graph bằng `DiGraph()` + `add_edges_from()`.

### 8.2 `create_using=nx.DiGraph` gây lỗi `clear() missing self`

**Triệu chứng:**

- `TypeError: clear() missing 1 required positional argument: 'self'`

**Nguyên nhân:**

- Một số version networkx, `create_using` cần là **instance** (`nx.DiGraph()`), không phải class (`nx.DiGraph`).

**Hướng khắc phục:**

- Đổi `create_using=nx.DiGraph` thành `create_using=nx.DiGraph()`.

### 8.3 Trace báo `The node <X> is not in the digraph`

**Triệu chứng:**

- `NetworkXError: The node ... is not in the digraph.`

**Nguyên nhân:**

- `specific_node` bạn truyền **không tồn tại** trong `self.G`.
- Thường do:
  - Path chưa được normalize giống `create_node()` (v3) hoặc `shorting_node()` (v2)
  - Query trong cửa sổ `execution_date` / `run_date` mà node đó không có trong graph
  - Environment mismatch: node thuộc dev nhưng graph đang filter prod (hoặc ngược lại)

**Cách xử lý:**

- Kiểm tra node tồn tại: `self.G.has_node(specific_node)`
- Liệt kê nodes tương tự: `[n for n in self.G.nodes() if 'keyword' in n]`
- Nếu trace theo path, normalize theo `create_node()` / `shorting_node()`
- Check `airflow_env` parameter

### 8.4 HDFSClient không tìm thấy Spark history file

**Triệu chứng:**

- `analyze_spark_log.py` trả về empty list cho `application_id` hợp lệ.

**Nguyên nhân:**

- File Spark history nằm trên cluster khác mà `HDFSClient` chưa check.
- File owner = `'jupyter'` → bị skip do ownership check.
- File đã bị xóa hoặc chưa được flush.

**Cách xử lý:**

- Kiểm tra thủ công file tồn tại trên từng cluster: `cicdata-consumer`, `datanest-ha`, `cicdataha`
- Check file ownership: `hdfs dfs -ls <path>` xem owner
- Nếu owner = `'jupyter'`, cần chuyển ownership hoặc bỏ check

### 8.5 Thiếu lineage cho dev DAGs

**Triệu chứng:**

- `dag_log_v2.py` không thu thập lineage cho dev DAGs.

**Nguyên nhân:**

- DAG không nằm trong danh sách dev whitelist.
- Log dev nằm ở `AIRFLOW_DEV_LOG_PATH` nhưng scanner không cover.
- DB `airflow_dev_db` connection lỗi.

**Cách xử lý:**

- Kiểm tra danh sách dev DAGs trong config/code
- Verify `airflow_dev_db` connection
- Check log files tồn tại ở `/apps/airflow/logs_dev/{dag_id}/...`

### 8.6 `clean_location()` xử lý sai path `/rawdata/MHTT`

**Triệu chứng:**

- Path output bị cắt sai hoặc không được clean đúng cách.

**Nguyên nhân:**

- Logic đặc biệt trong `clean_location()` cho `/rawdata/MHTT` không cover edge case.

**Cách xử lý:**

- Debug `clean_location()` với path cụ thể
- Thêm test case cho pattern `/rawdata/MHTT` variants

### 8.7 v2 `draw_group()` lỗi graphviz

**Triệu chứng:**

- `ImportError: ... graphviz_layout ...` hoặc graph render rỗng.

**Nguyên nhân:**

- Package `pygraphviz` hoặc `pydot` chưa cài.
- Graph quá lớn (quá nhiều nodes trong `max_distance`).

**Cách xử lý:**

- Cài `pygraphviz`: `pip install pygraphviz`
- Giảm `max_distance` (bắt đầu từ 2-3)
- Nếu vẫn lỗi, dùng `nx.spring_layout()` thay `graphviz_layout()`

---

## 9) Best practice & Enhance ideas (hướng cải tiến)

### Nâng chất lượng lineage

- Định nghĩa "lineage completeness KPI" theo DAG/task cho cả v2 và v3
- Theo dõi tỷ lệ:
  - Run thiếu input/output (v2: thiếu markers; v3: thiếu Spark history)
  - Path bị trim/normalize sai
- So sánh output v2 vs v3 cho cùng DAG/task để phát hiện gaps

### Nâng tính bền vững của parser

- Thay hard-code rule/whitelist bằng config-driven
- Chuẩn hóa "golden set" `application_id` để chạy hồi quy khi thay parser
- Xử lý `HDFSClient` multi-cluster lookup robust hơn (retry, fallback)
- Mở rộng `clean_location()` cho nhiều pattern hơn (không chỉ `/rawdata/MHTT`)

### Chuẩn hóa serving/query

- Formal hóa contract của `specific_node`:
  - v2: node phải qua `shorting_node()`
  - v3: node phải qua `create_node()`
- Thống nhất API giữa v2 (`get_lineage_df` nhận dag_id/task_id/specific_node) và v3 (`get_lineage_df` chỉ nhận specific_node)
- Cung cấp helper function: `normalize_node(path)` để user dễ dùng

### Hợp nhất v2 và v3

- Cân nhắc deprecate v2 hoàn toàn khi v3 đã stable
- Migration path: chạy song song v2 + v3 → so sánh coverage → chuyển hoàn toàn sang v3
- Thêm visualization cho v3 (port `draw_group` logic)

### Quản lý prod/dev environment

- Chuẩn hóa prefix `/dev ` — đảm bảo consistent across code
- Tách biệt rõ ràng prod/dev lineage trong storage (hiện chung 1 parquet path)
- Thêm metadata column `environment` thay vì dùng prefix trong `dag_id`

### Governance & tích hợp hệ khác

- Cân nhắc mapping sang OpenLineage-like model để dễ tích hợp catalog/lineage UI/API
- Expose lineage qua REST API cho self-service query
- Tích hợp alerting khi lineage completeness drop

---

## 10) Roadmap thiết kế (không code)

### Giai đoạn 1 (2-4 tuần): Stabilize v3 + measure baseline

- Chạy v3 ingestion (`dag_log_v2.py`) hàng ngày, monitor quality
- Metadata contract v1: xác định required columns, expected row counts
- Đo lineage completeness baseline: bao nhiêu % DAG/task có lineage
- Xác định danh sách DAG critical cần đảm bảo completeness
- So sánh output v2 vs v3 cho 20-30 DAGs chính

### Giai đoạn 2 (4-8 tuần): Harden parser + deprecate v2

- Tách parser thành plugin (spark_sql/delta_merge/airflow_fallback)
- Chuyển hard-code sang config-driven + warning taxonomy
- Mở rộng `clean_location()` cho tất cả special patterns
- Cải thiện HDFSClient multi-cluster lookup (retry, logging)
- Lên kế hoạch deprecate v2 khi v3 coverage >= 95%
- Port `draw_group()` từ v2 sang v3

### Giai đoạn 3 (6-10 tuần): Hợp nhất + serving layer

- Deprecate v2 hoàn toàn
- Tách biệt prod/dev lineage (thêm `environment` column thay prefix)
- Mapping sang model mở (OpenLineage) để dễ tích hợp lineage/catalog
- REST API cho lineage query (không cần SparkSession)

### Giai đoạn 4 (liên tục): Column lineage + governance

- Column lineage (parse `ReadSchema` từ Spark plan)
- Governance: retention/masking/access control
- Runbook incident cho "không có lineage", "lineage lệch", "schema drift"
- Dashboard monitoring: lineage completeness, freshness, quality metrics

---

## Phụ lục: Constants từ `lineage_params.py`

| Constant | Value | Mô tả |
|---|---|---|
| `AIRFLOW_LOG_PATH` | `/apps/airflow/logs` | Thư mục log Airflow prod trên HDFS |
| `AIRFLOW_DEV_LOG_PATH` | `/apps/airflow/logs_dev` | Thư mục log Airflow dev trên HDFS |
| `LINEAGE_PATH` | `hdfs://cicdataha/project/data_lineage/execution_date=*` | Path parquet v2 (legacy) |
| `LINEAGE_V3_PATH` | `hdfs://cicdataha/project/data_lineage/v3` | Path parquet v3 (current) |
| `LOG_OUT_PATH` | `hdfs://cicdataha/project/data_lineage` | Base output path cho dag_log.py |
| `NON_DATE` | `non-date` | Giá trị mặc định khi không parse được date |
| **HDFS clusters** | `cicdata-consumer`, `datanest-ha`, `cicdataha` | Danh sách clusters mà HDFSClient check khi tìm Spark history |
