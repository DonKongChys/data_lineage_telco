# VNPT Data Lineage (All-in-One)

Tài liệu này mô tả end-to-end hệ thống data lineage cho telco `vnpt` trong repo.

**Mục lục:**

1. Mục tiêu & cách hệ thống trả lời câu hỏi
2. Hai thế hệ lineage trong VNPT: Legacy vs V3
3. Kiến trúc chi tiết: Input/Output & Schema từng step
4. Flow chart end-to-end (V3 pipeline)
5. Flow chart cho phần query/trace
6. Cách dùng (usage) cho VNPT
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
- Với một số task "merge feature", cột nào được đọc (column-level lineage ở feature store)?

Lineage hiện tại là **log-driven**, thiên về **path-level** (và feature-store có thêm `column`).

---

## 2) Hai thế hệ lineage trong VNPT: Legacy vs V3

Repo VNPT có **2 module lineage** khác nhau. Hiểu quan hệ giữa chúng giúp bạn biết nên dùng cái nào và vì sao.

### So sánh nhanh: `data_lineage.py` (Legacy) vs `data_lineage_v3.py` (V3)

```mermaid
flowchart LR
  subgraph LEGACY["data_lineage.py - Legacy"]
    direction TB
    L1[Script ETL gọi log_io] --> L2[Ghi edge vào 2 bảng SQL]
    L2 --> L3[Load SQL thành 2 DiGraph]
    L3 --> L4[trace_outputs / trace_inputs]
  end

  subgraph V3["data_lineage_v3.py - V3"]
    direction TB
    V1[dag_log.py quét Airflow + Spark] --> V2[Ghi parquet theo run_date]
    V2 --> V3a[Load parquet thành 1 DiGraph]
    V3a --> V4[trace_path / get_lineage_df]
  end

  LEGACY -.->|evolution| V3
```

Chi tiết bên trong mỗi pipeline:

- **Legacy**: 2 bảng SQL (`lineage_path_script`, `lineage_script_dag`) -> 2 graph (`gA`: path<->script, `gB`: script<->dag) -> trace bằng `shortest_path_length`
- **V3**: parquet trên HDFS (`LINEAGE_LOG_PATH/run_date=...`) -> 1 graph (`start_node` -> `end_node`) -> trace bằng `predecessors/successors` + distance

| | `data_lineage.py` (Legacy) | `data_lineage_v3.py` (V3) |
|---|---|---|
| **Thu thập lineage** | Script ETL **tự gọi** `log_io(input, output, script)` trong code | `dag_log.py` **tự động** quét Airflow log + Spark history |
| **Lưu trữ** | 2 bảng SQL: `lineage_path_script`, `lineage_script_dag` | Parquet trên HDFS theo `run_date` |
| **Graph model** | **2 graph riêng**: `gA` (path <-> script), `gB` (script <-> dag) | **1 graph duy nhất**: `start_node` -> `end_node` (path hoặc `dag:task`) |
| **Node types** | path, script (.py), dag_name | path (đã trim), `"dag_id: task_id"` |
| **Trace method** | `nx.shortest_path_length` (source/target) | Custom `get_predecessors/get_successors` recursive |
| **Ưu điểm** | Chính xác (developer tự khai báo I/O) | Tự động (không cần developer thêm code) |
| **Nhược điểm** | Phụ thuộc developer nhớ gọi `log_io`; dễ thiếu | Phụ thuộc parser Spark log; có thể miss edge case |
| **Khi nào dùng** | Khi cần lineage "chủ động" cho script cụ thể | Khi cần lineage "toàn bộ hệ thống" theo batch hàng ngày |

### Flow diagram cho Legacy pipeline

```mermaid
flowchart TD
  A[Script ETL chạy] --> B[log_io: ghi input/output paths]
  B --> C[SQL: lineage_path_script]
  A --> D[log_dag: ghi script/dag mapping]
  D --> E[SQL: lineage_script_dag]

  C --> F[load_db_into_graph]
  E --> F

  F --> G[gA: path - script]
  F --> H[gB: script - dag]

  G --> I[trace_outputs / trace_inputs]
  H --> I
  I --> J[Kết quả: upstream/downstream]
```

### Legacy: Schema SQL tables

**Bảng `lineage_path_script`** (ghi bởi `log_io`):

| Column | Type | Mô tả |
|---|---|---|
| `pair` | string | Key = `"start_node -> end_node"` |
| `time` | string | Timestamp ghi (format `%Y%m%d%H%M%S`) |
| `start_node` | string | HDFS path hoặc script path |
| `end_node` | string | Script path hoặc HDFS path |
| `start_node_type` | string | `"hdfs"`, `"sql"`, hoặc `"script"` |
| `end_node_type` | string | `"hdfs"`, `"sql"`, hoặc `"script"` |

**Bảng `lineage_script_dag`** (ghi bởi `log_dag`):

| Column | Type | Mô tả |
|---|---|---|
| `pair` | string | Key = `"script_path -> dag_name"` |
| `time` | string | Timestamp ghi |
| `start_node` | string | Script path |
| `end_node` | string | DAG name |

### Legacy: Hàm I/O chi tiết

| Hàm | Input | Output |
|---|---|---|
| `log_io(input_paths, output_paths, script)` | List paths + script string | Ghi edges vào SQL `lineage_path_script` |
| `log_dag(scripts, dag_name)` | List scripts + dag string | Ghi edges vào SQL `lineage_script_dag` |
| `load_db_into_graph()` | (đọc 2 bảng SQL) | `(gA: DiGraph, gB: DiGraph)` |
| `trace_outputs(path, distance)` | HDFS path string | `{scripts: {node: dist}, paths: {node: dist}, dags: {node: dist}}` |
| `trace_inputs(path, distance)` | HDFS path string | `{scripts: {node: dist}, paths: {node: dist}, dags: {node: dist}}` |
| `remove_log(node)` | node string | DELETE từ SQL |

### Khi nào nên dùng cái nào?

- **Legacy** (`data_lineage.py`): khi bạn viết script ETL mới và muốn **chủ động khai báo** I/O lineage ngay trong code. Ưu: chính xác tuyệt đối. Nhược: phải nhớ gọi.
- **V3** (`data_lineage_v3.py`): khi bạn muốn **xem lineage toàn bộ hệ thống** mà không cần sửa từng script. Ưu: tự động. Nhược: phụ thuộc parser.
- **Kết hợp**: lý tưởng nhất là dùng V3 làm baseline, và dùng Legacy để bổ sung lineage cho các script/job mà parser không cover được.

---

## 3) Kiến trúc chi tiết: Input/Output & Schema từng step

### A) `dag_log.py` — Ingestion pipeline (5 step)

#### Step A1: Query Airflow metadata DB

```
Input:  Airflow MySQL (mysql+pymysql://airflow:***@10.144.32.130/airflow)
        Bảng: rendered_task_instance_fields, log
        Filter: execution_date trong [begin_date, curdate+1]
Output: pandas DataFrame "airflow_runs"
```

| Column | Type | Mô tả |
|---|---|---|
| `dag_id` | string | ID của DAG |
| `task_id` | string | ID của task |
| `execution_time` | datetime | Thời điểm execution (= execution_date) |
| `rendered_fields` | string | JSON rendered fields |
| `bash_command` | string | Lệnh bash trích từ rendered_fields |
| `run_time` | long | Timestamp chạy gần nhất (từ bảng `log`, lấy `dttm` desc, `rn=1`) |
| `script` | string | Derived: parse bash_command (`cd dir && python -m module params`) ra script path |

#### Step A2: Scan Airflow log directories trên HDFS

```
Input:  HDFS: /apps/airflow/logs/{dag_id}/{task_id}/{execution_date}/
        Filter: file created_time == curdate_str
        Loại bỏ: /scheduler/, feature_psi, daily_bi_score_metric, daily_log_dag, daily_etl_bi_v2
Output: List[str] log_dirs — danh sách thư mục log cần xử lý
```

#### Step A3: Extract application_id từ Airflow log files

```
Input:  Từng file trong log_dirs (1.log, 2.log — mỗi file = 1 attempt)
        Tìm dòng chứa "applicationId" + dòng "Marking task as SUCCESS"
Output: application_id (string, e.g. "application_1688445091483_48400")
        try_ordinal (int, e.g. 1, 2)
```

#### Step A4: Parse Spark history log (gọi analyze_spark_log.py)

```
Input:  Spark history JSON: hdfs://master01.cicdata.io/spark2-history/{application_id}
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

Logic extract chi tiết:

| Loại | Hàm | Cách detect |
|---|---|---|
| **Input** | `get_filescan_paths(event)` | Tìm `Scan parquet/text/csv` trong spark plan -> lấy `Location` + `PartitionFilters` |
| **Output (Delta)** | `get_deltamerge_paths(event)` | Detect `MergeIntoCommand` trong details + `Scan ExistingRDD Delta Table State` -> lấy path trước `/_delta_log` |
| **Output (Insert)** | `get_inserthadoop_paths(event)` | Detect `Execute InsertIntoHadoopFsRelationCommand` trong root node -> lấy path từ simpleString |
| **Filter** | `is_io_job(description)` | Chỉ giữ job chứa: `DatabricksLogging.scala:77`, `parquet at NativeMethod`, `csv at NativeMethod`, `save at NativeMethod` |

Nếu task thuộc `MERGE_FEATURE_TASKS`, gọi thêm `get_application_input_paths_and_schema()`:

| Key | Type | Mô tả |
|---|---|---|
| `application_id` | string | Spark application ID |
| `job_description` | string | SQL execution event description |
| `type` | string | `"input"` |
| `path` | string | HDFS path |
| `column` | string | Tên column parse từ `ReadSchema` (e.g. `"msisdn"`, `"amount"`) |

#### Step A5: Write parquet output

Sau khi collect xong, `dag_log.py` tạo Spark DataFrame và ghi parquet.

**Lineage parquet** -> `/project/data_lineage/v3/run_date=YYYY-MM-DD`:

| Column | Type | Nullable | Mô tả |
|---|---|---|---|
| `dag_id` | string | No | |
| `task_id` | string | No | |
| `execution_time` | timestamp | No | Cast từ string |
| `try_ordinal` | int | No | Số attempt (1, 2, ...) |
| `bash_command` | string | Yes | Lệnh bash gốc |
| `script` | string | Yes | Parsed từ bash_command |
| `application_id` | string | No | Spark app ID |
| `job_description` | string | No | SQL event description |
| `type` | string | No | `"input"` hoặc `"output"` |
| `path` | string | No | HDFS path |
| `latest_run_time` | timestamp | Yes | `round(run_time / 1e9, 0).cast(timestamp)` |
| `execution_date` | date | No | `to_date(execution_time)` |
| `run_date` | string | No | Partition key = curdate_str |

**Feature store parquet** -> `project/data_lineage/feature_store/run_date=YYYY-MM-DD`:

| Column | Type | Nullable | Mô tả |
|---|---|---|---|
| `dag_id` | string | No | |
| `task_id` | string | No | |
| `execution_time` | timestamp | No | |
| `type` | string | No | Luôn = `"production"` |
| `path` | string | No | HDFS path |
| `column` | string | No | Tên column |
| `execution_date` | date | No | `to_date(execution_time)` |
| `run_date` | string | No | Partition key |

---

### B) `analyze_spark_log.py` — Parser chi tiết

```
Input:  Spark history JSON: hdfs://master01.cicdata.io/spark2-history/{application_id}
Output: Xem Step A4 ở trên
```

Bảng tổng hợp tất cả hàm, input/output:

| Hàm | Input | Output | Mô tả |
|---|---|---|---|
| `get_apllication_io(spark, app_id)` | SparkSession + app_id string | `List[dict]` `{application_id, job_description, type, path}` | Entry point chính: đọc log, parse events, trả I/O |
| `get_application_input_paths_and_schema(spark, app_id)` | SparkSession + app_id string | `List[dict]` `{application_id, job_description, type, path, column}` | Như trên nhưng thêm column từ ReadSchema |
| `get_filescan_paths(event)` | 1 SQL event dict | `List[str]` HDFS paths | Combine kết quả từ plan + string parsing |
| `get_filescan_paths_from_plan(event)` | 1 SQL event dict | `List[str]` HDFS paths | Parse từ sparkPlanInfo tree (metadata.Location) |
| `get_filescan_paths_from_string(event)` | 1 SQL event dict | `List[str]` HDFS paths | Parse từ physicalPlanDescription string |
| `get_filescan_and_readschema(event)` | 1 SQL event dict | `List[dict]` `{path, column}` | Lấy path + column từ plan tree |
| `get_deltamerge_paths(event)` | 1 SQL event dict | `List[str]` HDFS paths | Detect Delta merge output |
| `get_inserthadoop_paths(event)` | 1 SQL event dict | `List[str]` HDFS paths | Detect InsertIntoHadoop output |
| `clean_partition(partition_filters)` | string | `List[str]` partition suffixes | Parse partition filter thành date suffixes |
| `is_io_job(job_description)` | string | `bool` | Filter: có phải I/O job không |

---

### C) `data_lineage_v3.py` — Query/trace bằng graph

#### Step C1: `__init__` — Load parquet + build graph

```
Input:  Parquet tại /project/data_lineage/v3 (tất cả run_date partitions)
        Filter: execution_date trong (curdate - look_back_date, curdate]
Output: self.df, self.latest_run_df, self.G
```

**`self.df`** (pandas DataFrame sau khi load + derive):

| Column | Type | Mô tả |
|---|---|---|
| (tất cả columns từ lineage parquet) | | dag_id, task_id, execution_time, path, type, ... |
| `start_node` | string | Nếu `type='input'`: `shorten_path(path)`. Nếu không: `"dag_id: task_id"` |
| `end_node` | string | Nếu `type='output'`: `shorten_path(path)`. Nếu không: `"dag_id: task_id"` |
| `latest_execution_time` | timestamp | `max(execution_time)` per `(dag_id, task_id)` |

`shorten_path(path)` = `trim_date(re.sub(HDFS_FIND_RE, '', path))`:
- Bỏ prefix `hdfs://cicdata`
- Cắt sau `/date=`, `/send_date=`, `/msc_cdr=`, `/castdate=` hoặc regex date pattern

**`self.latest_run_df`** = subset của `self.df` chỉ giữ rows có `execution_time == latest_execution_time` và `start_node/end_node` not null.

**`self.G`** = `networkx.DiGraph` với edges `start_node -> end_node` từ `latest_run_df`.

#### Step C2: `get_lineage_df(specific_node, ...)` — Query lineage

```
Input:  specific_node (string) — phải khớp label trong self.G
        trace_type: "all" | "input" | "output"
        order_by: "dag" | "distance"
        include_date: bool (giữ date trong path hay không)
        max_distance: int hoặc None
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
| `type` | string | `"input"` / `"output"` |
| `path` | string | HDFS path (trimmed nếu `include_date=False`) |

#### Step C3: `trace_path(specific_node, ...)` — In kết quả ra console

```
Input:  specific_node + trace_type + info (string: "dag, script, input_path, output_path")
        order_by: "dag" | "distance"
Output: Print ra console, grouped by DAG hoặc distance
        Mỗi group hiện: distance, task, script, input paths, output paths
```

#### Step C4: `draw_graph(specific_node, trace_type, max_distance)` — Vẽ graph

```
Input:  specific_node (string), trace_type ("all"/"input"/"output"), max_distance (int hoặc None)
Output: matplotlib figure hiển thị trong Jupyter
        - Xanh lục hexagon = dag:task nodes
        - Vàng tròn = path nodes
        - Đỏ bold = specific_node
```

#### Step C5: `get_dag_runs_df(dag_id, only_latest_runs)` — Xem runs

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

## 4) Flow chart end-to-end (V3 pipeline)

```mermaid
flowchart TD
  A[Airflow Scheduler + Tasks] --> B[Airflow Metadata DB]
  A --> C[Airflow Log Files trên HDFS]

  B --> D[dag_log.py Step A1: query airflow_runs]
  C --> E[dag_log.py Step A2+A3: scan logs, extract app_id]

  E --> F[analyze_spark_log.py Step A4: parse Spark history]
  F --> G[Extract I/O paths + column schema]
  G --> H{Loại output}
  H --> I[input: FileScan paths]
  H --> J[output: Delta merge / InsertIntoHadoop paths]
  G --> K[column schema nếu MERGE_FEATURE_TASKS]

  D --> L[Step A5: tổng hợp lineage records]
  I --> L
  J --> L
  K --> L

  L --> M[Write Parquet to HDFS]
  M --> N[/project/data_lineage/v3/run_date=.../]
  M --> O[project/data_lineage/feature_store/run_date=.../]

  N --> P[data_lineage_v3.py Step C1: load + build DiGraph]
  O --> P

  P --> Q[Step C2-C3: trace_path / get_lineage_df]
  Q --> R[Output: upstream/downstream + distance]
```

---

## 5) Flow chart cho phần query/trace

```mermaid
flowchart LR
  A[DataLineageV3 init] --> B[Load parquet + filter execution_date]
  B --> C[Derive start_node/end_node]
  C --> D[Keep latest run per dag_id+task_id]
  D --> E[Build DiGraph edges]
  E --> F[get_related_nodes: predecessors/successors]
  F --> G[Group by dag_id + task_id + compute distance]
  G --> H[get_lineage_df / trace_path output]
```

---

## 6) Cách dùng (usage) cho VNPT

### 6.0 Dùng Legacy (`data_lineage.py`)

Tạo object:

```python
from data_lineage import DataLineage
dl = DataLineage()
```

Ghi lineage trong script ETL:

```python
dl.log_io(
    input_paths=['/path/to/input1', '/path/to/input2'],
    output_paths=['/path/to/output'],
    script='my_etl_script.py'
)
dl.log_dag(scripts=['my_etl_script.py'], dag_name='my_dag')
```

Truy vấn lineage:

```python
dl.load_db_into_graph()

# Trace downstream: từ path -> ra output paths, scripts, dags
dl.trace_outputs('/path/to/input1')
# Return: {'scripts': {'script.py': 1}, 'paths': {'/output': 1}, 'dags': {'my_dag': 1}}

# Trace upstream: từ path -> ngược về input paths, scripts, dags
dl.trace_inputs('/path/to/output')

# Shortcut cho từng loại
dl.trace_output_paths('/path/to/input1')     # chỉ lấy paths
dl.trace_output_scripts('/path/to/input1')   # chỉ lấy scripts
dl.trace_output_dags('/path/to/input1')      # chỉ lấy dags
```

### 6.1 Build lineage V3 (chạy ingestion)

Chạy entrypoint:

- `vnpt/src/dag_log.py`

Quan tâm:

- `curdate_str` (arg[1]): `YYYY-MM-DD`
- `x_date` (arg[2]): số ngày (chưa dùng trực tiếp, lookback hardcode 30 ngày)

Sau khi chạy:

- kiểm tra parquet có dữ liệu ở `LINEAGE_LOG_PATH/run_date=curdate_str`
- kiểm tra feature store (nếu chạy xong task merge feature): `FEATURE_STORE_PATH/run_date=curdate_str`

### 6.2 Test parser Spark log

Chạy entrypoint:

- `vnpt/src/analyze_spark_log.py`

Input:

- `application_id` (arg[1])

Quan sát:

- output in ra bảng I/O records theo `type=input/output` và `path`
- nếu bạn cần schema/column lineage: dùng hàm `get_application_input_paths_and_schema` bên trong (logic đã có)

### 6.3 Query/trace lineage V3 bằng graph

Tạo object:

- `dl_v3 = DataLineageV3(spark, curdate_str="YYYY-MM-DD", look_back_date=30)`

Các hàm bạn dùng chính:

- `dl_v3.get_lineage_df(specific_node, trace_type="all", order_by="dag", include_date=False, max_distance=None)`
- `dl_v3.trace_path(specific_node, trace_type="all", info="dag, script, input_path, output_path", order_by="dag", include_date=False, max_distance=None)`
- `dl_v3.get_dag_runs_df(dag_id, only_latest_runs=True)`
- `dl_v3.draw_graph(specific_node, trace_type="all", max_distance=None)`

`trace_type`:

- `all`: upstream + downstream
- `input`: upstream (cái tạo ra node hiện tại)
- `output`: downstream (node hiện tại tạo ra cái gì)

`specific_node` phải **khớp label trong graph**:

- nếu bạn trace theo path: đảm bảo path đã bị trim/normalize đúng style của code (xem mục troubleshooting)
- nếu trace theo task: node phải dạng `"dag_id: task_id"`

---

### 6.4 Vẽ graph (draw_graph) - MỚI

Visualize lineage graph quanh một node bằng matplotlib + graphviz (giống VT):

```python
# Vẽ toàn bộ upstream + downstream
dl_v3.draw_graph(specific_node='/project/some_dataset', trace_type='all')

# Giới hạn 3 bước
dl_v3.draw_graph(specific_node='/project/some_dataset', trace_type='all', max_distance=3)

# Trace theo dag:task
dl_v3.draw_graph(specific_node='my_dag: my_task', trace_type='input', max_distance=2)
```

Quy ước màu trong graph:

- **Lục (hexagon)**: node `dag_id: task_id` (task xử lý)
- **Vàng (circle)**: node path (dataset HDFS)
- **Đỏ bold**: node bạn đang trace (`specific_node`)

Yêu cầu: cần `graphviz` system package (`apt install graphviz` hoặc `conda install graphviz`).

---

## 7) Cách test & checklist hồi quy (DE-friendly)

### 7.1 Smoke test ingestion

- chạy `dag_log.py` cho 1 `curdate_str` gần nhất
- kiểm tra:
  - số dòng > 0 ở `LINEAGE_LOG_PATH/run_date=...`
  - có đủ cột schema cần cho query (ít nhất: `dag_id, task_id, execution_time, run_date, type, path`)

### 7.2 Test parser bằng golden `application_id`

Chọn 5-10 `application_id` thật:

- 2-3 job chỉ có input/output rõ ràng
- 2 job có Delta merge
- 1-2 job có InsertIntoHadoop

Validate:

- số lượng input/output extracted không = 0
- path có partition suffix/date đúng theo "pattern" bạn mong đợi

### 7.3 Test trace graph theo `specific_node`

Chọn một trong 2 loại:

- `specific_node = "dag_id: task_id"` (an toàn hơn)
- hoặc `specific_node = path` nhưng phải trim/normalize đúng

Validate:

- `dl_v3.trace_path(..., trace_type="all")` in ra ít nhất 1 DAG ở upstream hoặc downstream
- `distance` hợp lý (không bị "nhảy" xa ngoài kỳ vọng)

---

## 8) Troubleshooting (các lỗi bạn gặp thực tế)

### 8.1 NetworkX 1.11 không có `from_pandas_edgelist`

Triệu chứng:

- `AttributeError: module 'networkx' has no attribute 'from_pandas_edgelist'`

Nguyên nhân:

- `networkx==1.11` không có hàm này.

Hướng khắc phục (design-level):

- build graph bằng `from_edgelist` hoặc `DiGraph()+add_edges_from`.

### 8.2 `create_using=nx.DiGraph` gây lỗi `clear() missing self`

Triệu chứng:

- `TypeError: clear() missing 1 required positional argument: 'self'`

Nguyên nhân:

- ở một số version networkx, `create_using` cần là **instance** đồ thị (`nx.DiGraph()`), không phải class (`nx.DiGraph`).

### 8.3 Trace báo `The node <X> is not in the digraph`

Triệu chứng:

- `NetworkXError: The node ... is not in the digraph.`

Nguyên nhân:

- `specific_node` bạn truyền **không tồn tại** trong `dl_v3.G`
- thường do:
  - path bạn truyền chưa được trim/normalize giống `create_node()/trim_date()`
  - bạn query trong cửa sổ `execution_date` mà node đó không có trong graph

Cách xử lý nhanh:

- kiểm tra node tồn tại bằng `dl_v3.G.has_node(specific_node)`
- nếu trace theo path, hãy trim theo rules bạn thấy trong code `trim_date()` và `create_node()`

---

## 9) Best practice & Enhance ideas (hướng cải tiến)

### Nâng chất lượng lineage

- định nghĩa "lineage completeness KPI" theo DAG/task
- theo dõi tỷ lệ:
  - run thiếu input/output
  - path bị trim/correct

### Nâng tính bền vững của parser

- thay hard-code rule/whitelist bằng config-driven
- chuẩn hóa "golden set" `application_id` để chạy hồi quy khi thay parser

### Chuẩn hóa serving/query

- formal hóa contract của `specific_node`:
  - node nào là path đã trim?
  - node nào là `"dag_id: task_id"`?

### Governance & tích hợp hệ khác

- cân nhắc mapping sang OpenLineage-like model để dễ tích hợp catalog/lineage UI/API

---

## 10) Roadmap thiết kế (không code)

Giai đoạn 1 (2-4 tuần):

- metadata contract v1 + đo quality baseline
- xác định danh sách DAG critical cần đảm bảo completeness

Giai đoạn 2 (4-8 tuần):

- tách parser thành plugin (spark_sql/delta_merge/airflow_fallback)
- chuyển hard-code sang config-driven + warning taxonomy

Giai đoạn 3 (6-10 tuần):

- mapping sang model mở và tích hợp lineage/catalog

Giai đoạn 4 (liên tục):

- column lineage + governance (retention/masking/access control)
- runbook incident cho "không có lineage", "lineage lệch", "schema drift"
