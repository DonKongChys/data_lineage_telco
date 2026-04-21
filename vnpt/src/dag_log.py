import regex as re
import os
import sys
sys.path.insert(0, 'apps/jupyter/airflow')
from datetime import datetime, timedelta
from dateutil.parser import isoparse
import pandas as pd
import sqlalchemy
import time
from pprint import PrettyPrinter
from pyspark.sql import functions as F, window as W, types as T
from etl.common.init_spark3 import setup, small_config, medium_config
from etl.common.data_lineage.analyze_spark_log import get_apllication_io, get_application_input_paths_and_schema
from etl.common.data_lineage.lineage_param import *


def strip_datetime(_variable: str):
    _variable = _variable.replace('"', "")
    if _variable.find('/date=') != -1:
        return _variable[:_variable.find('/date=')]
    for datetime_template in DATETIME_TEMPLATES:
        try:
            datetime.strptime(_variable, datetime_template)
            return ''
        except:
            continue
    return _variable


def get_script_execution_from_bash_command(bash_command: str):
    re_search = re.search(pattern='cd +(.*) +&& +(.*) +-m +(.*)', string=bash_command)
    if re_search is None: return None;

    _, home_dir, _, python_path, _, script_relative_path, *params = tuple(filter(None, bash_command.split(' ')))
    script_relative_path = script_relative_path.replace('.', '/') + '.py'
    params_no_date = [strip_datetime(param) for param in params]

    return f"{os.path.join(home_dir, script_relative_path)} {' '.join(params_no_date)}".strip()


def get_airflow_runs(connection_string: str, begin_date_str: str, curdate_str: str):

    extract_bash = ("""mid(json_extract(rendered_fields, '$.bash_command'),2, 
                       length(json_extract(rendered_fields, '$.bash_command'))-2)""" if 'mysql' in connection_string else
                    "rendered_fields->>'bash_command'")
    task_query = f"""
        select a.dag_id, a.task_id, a.execution_time, a.rendered_fields, a.bash_command, b.run_time
        from 
            (select dag_id, task_id, execution_date execution_time, rendered_fields, 
                    {extract_bash} as bash_command
            from rendered_task_instance_fields 
            where date(execution_date) >= '{begin_date_str}' and date(execution_date) <= '{curdate_str}') a
        left join 
        (select * from 
            (select dag_id, task_id, execution_date execution_time, dttm run_time,
                    row_number() over (partition by dag_id, task_id, execution_date order by dttm desc) rn
            from log 
            where date(execution_date) >= '{begin_date_str}' and date(execution_date) <= '{curdate_str}'
            order by dttm desc
            ) b where rn = 1
        ) b on a.dag_id = b.dag_id and a.task_id = b.task_id and a.execution_time = b.execution_time
    """
    
    engine = sqlalchemy.create_engine(connection_string)
    airflow_tasks = pd.read_sql(con=engine, sql=task_query)
    airflow_tasks = airflow_tasks[~airflow_tasks['bash_command'].isnull()]
    airflow_tasks[SCRIPT] = airflow_tasks[BASH_COMMAND].map(get_script_execution_from_bash_command)
    return airflow_tasks


def get_log_dirs(curdate_str: str):
    log_dir = []
    for x in os.walk(HDFS_LOG_PATH):
        created_time_str = datetime.strftime(datetime.fromtimestamp(int(os.path.getctime(x[0]))), '%Y-%m-%d')
        if (created_time_str == curdate_str) & ('/apps/airflow/logs/scheduler' not in x[0]) \
                                             & (re.search(DATE_FIND_RE, x[0]) is not None):
            log_dir += [x[0]]
    return log_dir


def get_dag_run_components(_dir, airflow_runs):
    
    def get_info(_info):
        _list = airflow_runs.query(query_cond)[_info].values.tolist()
        return None if (_list == [None]) | (_list == []) else _list[0]

    dag_id, task_id, execution_time = _dir.replace(f'{HDFS_LOG_PATH}/', '').split('/')
    execution_time = datetime.strftime(isoparse(execution_time) + timedelta(hours=7), '%Y-%m-%d %H:%M:%S')
    query_cond = f"dag_id == '{dag_id}' and task_id == '{task_id}' and execution_time == '{execution_time}'"
    bash_command, script, run_time = get_info(BASH_COMMAND), get_info(SCRIPT), get_info('run_time')
    return dag_id, task_id, execution_time, bash_command, script, run_time


def have_trimmed_input(app_paths):
    return any('...' in path['path'] for path in app_paths)


def correct_input_paths(file, application_id, app_paths):
    airflow_input_paths, indicator = [], ''
    with open(file.path, 'r') as f:
        for line in f.readlines():
            indicator = 'input' if INPUT_INDICATOR in line \
                        else 'output' if OUTPUT_INDICATOR in line \
                        else 'done' if END_LOG_INDICATOR in line else indicator
            if (indicator == 'input') & ('input_path' in line):
                airflow_input_paths += [line[line.find('input_path'):].replace(f'input_path: ', '').strip()]
            elif (indicator == 'output') | (indicator == 'done'):
                break
        if airflow_input_paths == []: return app_paths;

        # print('check check')
        # print(airflow_input_paths)

        for path in app_paths:

            _path = path['path'].split('...')
            # print(_path)

            if (_path[0] != '') & (path['type'] == 'input') & ('/date' not in _path[0]):
                # print(_path[0])
                correct_paths = [airflow_path for airflow_path in airflow_input_paths
                                              if re.sub(HDFS_FIND_RE, '', _path[0]) in airflow_path]
                # print(correct_paths, '\n')
                if len(correct_paths) == 1:
                    path['path'] = correct_paths[0] + ''.join(_path[1:])
                else:
                    print(f"WARNING: {application_id}: Can't correct input {path['path']}, "
                          f"cause there're none/multiple paths to correct: {correct_paths}")
        return app_paths


if __name__ == "__main__":
    curdate_str = sys.argv[1]
    x_date = int(sys.argv[2])
    curdate = datetime.strptime(curdate_str, '%Y-%m-%d')
    begin_date_str = (curdate - timedelta(days=30)).strftime('%Y-%m-%d')
    tomorrow_date_str = (curdate + timedelta(days=1)).strftime('%Y-%m-%d')
    spark = setup(job_cfg=medium_config(), script_name='log_dag_run')


    # Get airflow runs
    airflow_runs = get_airflow_runs(URL, begin_date_str, tomorrow_date_str)
    log_dirs = [_dir for _dir in get_log_dirs(curdate_str)
                    if not (('feature_psi' in _dir) | ('daily_bi_score_metric' in _dir) |
                            ('daily_log_dag' in _dir) | ('daily_etl_bi_v2' in _dir))]
    warn_tasks = {'cant_access': {}, 'no_sql_tasks': {}, 'no_path': {}, 'path_not_full': {}, 'path_corrected': {}}

    # log_dirs = ['/apps/airflow/logs/weekly_credit_scoring_v1_2/air/2024-01-30T17:30:00+00:00']
    # Log data
    data = []
    feature_store = []
    for _dir in log_dirs:
        dag_id, task_id, execution_time, bash_command, script, run_time = get_dag_run_components(_dir, airflow_runs)
        for file in os.scandir(_dir):
            with open(file.path, "r") as f:
                line = next((l for l in f if 'applicationId' in l), None)
                success_mark = next((l for l in f if ('Marking task as SUCCESS' in l)), None)
            if (success_mark or line) is None: continue;

            # Get path from application log
            application_id = line[line.find('application_'):].replace('\n','')
            try_ordinal = int(file.path.split('/')[-1].split('.')[0])
            try:
                app_paths = get_apllication_io(spark, application_id)
            except Exception as exc:
                if 'Permission denied' in str(exc):
                    print(f"WARN: skip applicationId={application_id} due to permission error: {exc}")
                    if f"{dag_id}: {task_id}" not in EXPORT_DB_AND_METRIC_TASKS:
                        warn_tasks['cant_access'].setdefault(f"{dag_id}: {task_id}", []).append(execution_time)
                    continue
                raise

            # Mark the application where we can't trace any paths
            warn_id = ('cant_access' if app_paths == [-1] else
                       'no_sql_tasks' if app_paths == [0] else
                       'no_path' if app_paths == [] else None)
            if warn_id is not None:
                if f"{dag_id}: {task_id}" not in EXPORT_DB_AND_METRIC_TASKS:
                    warn_tasks[warn_id].setdefault(f"{dag_id}: {task_id}", []).append(execution_time)

            # Clean application paths (in case of bug in spark log)
            if have_trimmed_input(app_paths):
                app_paths = correct_input_paths(file, application_id, app_paths)
                warn_id = 'path_not_full' if have_trimmed_input(app_paths) else 'path_corrected'
                warn_tasks[warn_id].setdefault(f"{dag_id}: {task_id}", []).append(execution_time)

            # Log data
            for path in app_paths:
                path.update({'dag_id': dag_id, 'task_id': task_id, 'execution_time': execution_time,
                             'try_ordinal': try_ordinal, 'bash_command': bash_command, 'script': script, 'run_time': run_time})
            data += app_paths

            # Log feature store
            if f"{dag_id}: {task_id}" in MERGE_FEATURE_TASKS:
                try:
                    infos = get_application_input_paths_and_schema(spark, application_id)
                except Exception as exc:
                    if 'Permission denied' in str(exc):
                        print(f"WARN: skip feature_store applicationId={application_id} due to permission error: {exc}")
                        infos = []
                    else:
                        raise
                for info in infos:
                    info.update({'dag_id': dag_id, 'task_id': task_id, 'execution_time': execution_time, 'type': 'production'})
                feature_store += infos


    print('Done collecting!\n')

    # Collect information
    pp = PrettyPrinter(width=200, compact=True)
    print("\nCan't access to these applications:")
    pp.pprint(warn_tasks['cant_access'])
    print("\nCan access, but application have no SQLExecution tasks:")
    pp.pprint(warn_tasks['no_sql_tasks'])
    print("\nCan access, have SQLExecution tasks, but can't retrieve any paths:")
    pp.pprint(warn_tasks['no_path'])
    print("\nCan access, can retrieve paths, can't get full FileScan paths, but cleaned afterward:")
    pp.pprint(warn_tasks['path_corrected'])
    print("\nCan access, can retrieve paths, can't get full FileScan paths (unable to clean):")
    pp.pprint(warn_tasks['path_not_full'])


    # Write lineage df
    df = (spark.createDataFrame(data, LINEAGE_DF_SCHEMA).drop_duplicates()
          .withColumn('latest_run_time', F.round(F.col('run_time') / 1e9, 0).cast('timestamp')).drop('run_time')
          .withColumn('execution_time', F.to_timestamp(F.col('execution_time')))
          .withColumn('execution_date', F.to_date(F.col('execution_time')))
          .withColumn('run_date', F.lit(curdate_str)))
    df.printSchema()
    df.write.mode('overwrite').parquet("{}/run_date={}".format(LINEAGE_LOG_PATH, curdate_str))

    # Write feature store df
    df = (spark.createDataFrame(feature_store, FEATURE_STORE_SCHEMA).drop_duplicates()
          .withColumn('execution_time', F.to_timestamp(F.col('execution_time')))
          .withColumn('execution_date', F.to_date(F.col('execution_time')))
          .withColumn('run_date', F.lit(curdate_str)).drop('application_id', 'job_description').drop_duplicates())
    df.printSchema()
    df.write.mode('overwrite').parquet("{}/run_date={}".format(FEATURE_STORE_PATH, curdate_str))

    spark.stop()