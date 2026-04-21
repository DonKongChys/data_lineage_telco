from datetime import datetime, timedelta
from pyspark.sql import SparkSession


def build_rows(prefix, base_date):
    date_str = base_date.strftime("%Y-%m-%d")
    exec_time = base_date.strftime("%Y-%m-%d %H:%M:%S")
    latest_run_time = base_date.strftime("%Y-%m-%d %H:%M:%S")

    return [
        {
            "dag_id": f"{prefix}_daily_ingest",
            "task_id": "extract_raw",
            "execution_time": exec_time,
            "try_ordinal": 1,
            "run_time": 75,
            "bash_command": f"python /jobs/{prefix}/extract_raw.py",
            "script": f"/jobs/{prefix}/extract_raw.py",
            "application_id": f"app-{prefix}-001",
            "job_description": "extract raw source to bronze",
            "type": "input",
            "path": f"/data/{prefix}/source/raw_call_logs/date={date_str}",
            "run_date": date_str,
            "latest_run_time": latest_run_time,
            "execution_date": date_str,
        },
        {
            "dag_id": f"{prefix}_daily_ingest",
            "task_id": "extract_raw",
            "execution_time": exec_time,
            "try_ordinal": 1,
            "run_time": 75,
            "bash_command": f"python /jobs/{prefix}/extract_raw.py",
            "script": f"/jobs/{prefix}/extract_raw.py",
            "application_id": f"app-{prefix}-001",
            "job_description": "extract raw source to bronze",
            "type": "output",
            "path": f"/data/{prefix}/bronze/call_logs/date={date_str}",
            "run_date": date_str,
            "latest_run_time": latest_run_time,
            "execution_date": date_str,
        },
        {
            "dag_id": f"{prefix}_daily_transform",
            "task_id": "clean_calls",
            "execution_time": exec_time,
            "try_ordinal": 1,
            "run_time": 103,
            "bash_command": f"python /jobs/{prefix}/clean_calls.py",
            "script": f"/jobs/{prefix}/clean_calls.py",
            "application_id": f"app-{prefix}-002",
            "job_description": "clean and normalize call logs",
            "type": "input",
            "path": f"/data/{prefix}/bronze/call_logs/date={date_str}",
            "run_date": date_str,
            "latest_run_time": latest_run_time,
            "execution_date": date_str,
        },
        {
            "dag_id": f"{prefix}_daily_transform",
            "task_id": "clean_calls",
            "execution_time": exec_time,
            "try_ordinal": 1,
            "run_time": 103,
            "bash_command": f"python /jobs/{prefix}/clean_calls.py",
            "script": f"/jobs/{prefix}/clean_calls.py",
            "application_id": f"app-{prefix}-002",
            "job_description": "clean and normalize call logs",
            "type": "output",
            "path": f"/data/{prefix}/silver/call_events/date={date_str}",
            "run_date": date_str,
            "latest_run_time": latest_run_time,
            "execution_date": date_str,
        },
        {
            "dag_id": f"{prefix}_weekly_feature",
            "task_id": "build_features",
            "execution_time": exec_time,
            "try_ordinal": 1,
            "run_time": 128,
            "bash_command": f"python /jobs/{prefix}/build_features.py",
            "script": f"/jobs/{prefix}/build_features.py",
            "application_id": f"app-{prefix}-003",
            "job_description": "aggregate weekly customer features",
            "type": "input",
            "path": f"/data/{prefix}/silver/call_events/date={date_str}",
            "run_date": date_str,
            "latest_run_time": latest_run_time,
            "execution_date": date_str,
        },
        {
            "dag_id": f"{prefix}_weekly_feature",
            "task_id": "build_features",
            "execution_time": exec_time,
            "try_ordinal": 1,
            "run_time": 128,
            "bash_command": f"python /jobs/{prefix}/build_features.py",
            "script": f"/jobs/{prefix}/build_features.py",
            "application_id": f"app-{prefix}-003",
            "job_description": "aggregate weekly customer features",
            "type": "output",
            "path": f"/data/{prefix}/gold/customer_features/date={date_str}",
            "run_date": date_str,
            "latest_run_time": latest_run_time,
            "execution_date": date_str,
        },
    ]


def main():
    spark = SparkSession.builder.appName("fake-lineage-data-generator").getOrCreate()
    today = datetime.now().date()

    rows = []
    for day_offset in range(0, 5):
        current_date = datetime.combine(today - timedelta(days=day_offset), datetime.min.time())
        rows.extend(build_rows("vt", current_date))
        rows.extend(build_rows("vnpt", current_date))

    df = spark.createDataFrame(rows)

    df.filter("dag_id like 'vt_%'").write.mode("overwrite").partitionBy("run_date").parquet(
        "/opt/spark-data/lineage/vt_v3"
    )
    df.filter("dag_id like 'vnpt_%'").write.mode("overwrite").partitionBy("run_date").parquet(
        "/opt/spark-data/lineage/vnpt_v3"
    )

    print("Fake lineage data generated:")
    print("- /opt/spark-data/lineage/vt_v3")
    print("- /opt/spark-data/lineage/vnpt_v3")
    spark.stop()


if __name__ == "__main__":
    main()
