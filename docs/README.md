# Tai lieu nhanh — `docs` va `src`

Repo chua pipeline **data lineage** cho hai nhanh **VNPT** va **VT**: thu thap log Airflow + Spark history, ghi parquet, roi truy vet bang graph/bang.

---

## Thu muc `docs/` (doc ngan)

| File | Noi dung |
|------|----------|
| [data_lineage_telco_overview.md](data_lineage_telco_overview.md) | **English** overview: VNPT + VT ingest, schema, diagrams, usage. |
| [data_lineage_usage.md](data_lineage_usage.md) | Cach dung **VNPT v3** trong Jupyter: `DataLineageV3`, `trace_path`, `draw_graph`. |
| [fake_lineage_quickstart.md](fake_lineage_quickstart.md) | Chay Docker + tao parquet gia + bien moi truong `VNPT_LINEAGE_LOG_PATH`. |
| [vnpt_vs_vt_comparison.md](vnpt_vs_vt_comparison.md) | So sanh kien truc VNPT vs VT (legacy, v2, v3). |

---

## Thu muc `src` trong repo

### `vnpt/src/` (VNPT)

| File | Vai tro ngan |
|------|----------------|
| `dag_log.py` | Doc log Airflow, goi parser Spark history, ghi **lineage parquet** (+ feature store neu cau hinh). |
| `analyze_spark_log.py` | Doc file event Spark (`spark2-history`), tach path input/output tu SQL plan. |
| `data_lineage_v3.py` | **API chinh v3**: doc parquet, do thi huong `DiGraph`, `trace_path`, `get_lineage_df`, `draw_graph`. |
| `lineage_plot_helpers.py` | Ve graph matplotlib (layout, mau canh, legend). |
| `lineage_params.py` | Schema, URL, path HDFS/parquet, bien moi truong `VNPT_*`. |
| `data_lineage.py` | Legacy (the he cu). |

### `vt/src/` (VT)

| File | Vai tro ngan |
|------|----------------|
| `dag_log.py` / `dag_log_v2.py` | Thu thap lineage theo phien ban VT. |
| `analyze_spark_log.py` | Tuong tu VNPT: doc Spark history. |
| `data_lineage.py` | Lineage v2/v3 VT (`trace_paths`, `draw_group` o v2, v.v.). |
| `linage_params.py` | Cau hinh VT (chu y ten file). |

Chi tiet hon: [vnpt/docs/data_lineage_all_in_one.md](../vnpt/docs/data_lineage_all_in_one.md) va [vt/docs/data_lineage_all_in_one.md](../vt/docs/data_lineage_all_in_one.md).

---

## Luong dien hinh (VNPT v3)

1. **Thu thap:** chay `dag_log.py` (tren cluster co Airflow log + quyen doc Spark history) → parquet lineage.
2. **Phan tich:** trong notebook, `DataLineageV3(spark)` doc parquet (xem [data_lineage_usage.md](data_lineage_usage.md)).
3. **Hien thi:** `trace_path` / `get_lineage_df` hoac `draw_graph`.

---

## Bien moi truong thuong dung

- `VNPT_LINEAGE_LOG_PATH` — duong parquet lineage (local: `file:///...`).
- `VNPT_FEATURE_STORE_PATH` — parquet feature store (neu dung).

Xem gia tri mac dinh trong `vnpt/src/lineage_params.py`.
