from pprint import PrettyPrinter
import regex as re
import os
import sys
from datetime import datetime, timedelta
import pandas as pd
import sqlalchemy
from pyspark.sql import functions as F, window as W, types as T
from etl.common import init_spark3
from etl.common.spark_config import small_config, medium_config
import time
from dateutil.parser import isoparse
from etl.common.utils import get_credentials

from etl.common.data_lineage.analyze_spark_log import get_application_io
from etl.common.data_lineage.lineage_param import *
# from analyze_spark_log import get_application_io
# from dag_log_param import *


def strip_datetime(_variable: str):
    """Remove datetime parameter (both in paths and input date)"""
    _variable = _variable.replace("'", "")
    if _variable.find('/date=') != -1:
        return _variable[:_variable.find('/date=')]

    _templates = ['%Y-%m-%d', '%H:%M:%S', '%Y-%m-%d-%H-%M', '%Y-%m-%d %H:%M:%S', '%Y-%m-%d-%H-%M-%S', '%Y-%m-%dT%H']
    for datetime_template in _templates:
        try:
            datetime.strptime(_variable, datetime_template)
            return ''
        except:
            continue

    return _variable


def get_script_execution_from_bash_command(bash_command: str):
    """Get script path & parameter from bash command"""
    pattern = 'cd +(.*) +&& +(.*) +-m +(.*)'
    result = re.search(pattern=pattern, string=bash_command)
    if result is None: return None;

    _, home_dir, _, python_path, _, script_relative_path, *params = tuple(filter(None, bash_command.split(' ')))
    script_relative_path = script_relative_path.replace('.', '/') + '.py'
    params_no_date = [strip_datetime(param) for param in params]

    return f"{os.path.join(home_dir, script_relative_path)} {' '.join(params_no_date)}".strip()


def get_airflow_runs(credential, begin_date_str: str, curdate_str: str):
    get_task_query = f"""
        select a.dag_id, a.task_id, a.execution_time, a.rendered_fields, a.bash_command, b.run_time
        from
            (select dag_id, task_id, execution_date as execution_time, rendered_fields,
                    rendered_fields->>'bash_command' as bash_command
             from rendered_task_instance_fields
             where execution_date >= '{begin_date_str}' and execution_date <= '{curdate_str}') a
        left join
            (select * from
                (SELECT dag_id, task_id, execution_date execution_time, event, dttm run_time,
                        row_number() over (partition by dag_id, task_id, execution_date order by dttm desc) rn
                 FROM log
                 where execution_date >= '{begin_date_str}' and execution_date <= '{curdate_str}'
                 order by dttm desc
                ) b where rn = 1
            ) b on a.dag_id = b.dag_id and a.task_id = b.task_id and a.execution_time = b.execution_time
    """
    host, port, db, username, password = get_credentials(credential)
    engine = sqlalchemy.create_engine(f'postgresql+psycopg2://{username}:{password}@{host}/{db}')
    airflow_tasks = pd.read_sql(con=engine, sql=get_task_query)
    airflow_tasks = airflow_tasks[~airflow_tasks['bash_command'].isnull()]
    airflow_tasks[SCRIPT] = airflow_tasks[BASH_COMMAND].map(get_script_execution_from_bash_command)
    return airflow_tasks


def get_log_dirs(curdate_str: str):
    log_dir = []
    for x in os.walk(AIRFLOW_LOG_PATH):
        created_time_str = datetime.strftime(datetime.fromtimestamp(int(os.path.getctime(x[0]))), '%Y-%m-%d')
        if (created_time_str == curdate_str) & (f'{AIRFLOW_LOG_PATH}/scheduler' not in x[0]) \
                                             & (re.search(DATE_FIND_RE, x[0]) is not None):
            log_dir += [x[0]]

    list_dag_dev = ['backfill_daily_voice_feature',
                    'backfill_metric_vt_cs_hc_generic_v5',
                    'backfill_qt_fts_cs_kv_v2_from_202306',
                    'backfill_weekly_cs_performance_metric',
                    'backfill_weekly_gen_vt_cs_hc_generic_v5',
                    'backfill_weekly_voice_feature',
                    'daily_backfill_location_cell_id_voice_voice_charge_fix_volte',
                    'daily_location_v3_hc_v5_202008',
                    'gen_bs_v5_202312',
                    'url_processing',
                    'weekly_cs_v5_calibration',
                    'weekly_device_current_fts_2',
                    'weekly_gen_cs_kv_v2',
                    'weekly_historical_score_v2_fix_volte',
                    'weekly_location_v3_hc_v5_3']

    for dag_id in list_dag_dev:
        for x in os.walk(f"{AIRFLOW_DEV_LOG_PATH}/{dag_id}"):
            created_time_str = datetime.strftime(datetime.fromtimestamp(int(os.path.getctime(x[0]))), '%Y-%m-%d')
            if (created_time_str == curdate_str) & (re.search(DATE_FIND_RE, x[0]) is not None):
                log_dir += [x[0]]

    return log_dir


def get_dag_run_components(_dir, airflow_runs):
    def get_info(info):
        _list = airflow_runs.query(query_cond)[info].values.tolist()
        return None if (_list == [None]) | (_list == []) else _list[0]
    try:
        dag_id, task_id, execution_time = _dir.replace(f'{AIRFLOW_LOG_PATH}/', '').split('/')
    except:
        dag_id, task_id, execution_time = _dir.replace(f'{AIRFLOW_DEV_LOG_PATH}/', '').split('/')
    query_cond = f"dag_id == '{dag_id}' and task_id == '{task_id}' and execution_time == '{execution_time}'"
    bash_command, script, run_time = get_info(BASH_COMMAND), get_info(SCRIPT), get_info('run_time')
    return dag_id, task_id, execution_time, bash_command, script, run_time


def is_having_trimmed_input(app_paths):
    return any('...' in path['path'] for path in app_paths)


def correct_input_paths(file, application_id, app_paths):
    airflow_input_paths, indicator = [], ''
    with open(file.path, "r") as f:
        for line in f.readlines():
            indicator = 'input' if INPUT_INDICATOR in line \
                        else 'output' if OUTPUT_INDICATOR in line \
                        else 'done' if END_LOG_INDICATOR in line else indicator
            if (indicator == 'input') & ('input_path' in line):
                airflow_input_paths += [line[line.find('input_path'):].replace(f'input_path: ', '').strip()]
            elif (indicator == 'output') | (indicator == 'done'):
                break

    if airflow_input_paths == []:
        return app_paths

    for path in app_paths:
        if (path['path'] != '...') & ('...' in path['path']) & ('/date=' not in path['path']) & (path['type'] == 'input'):
            correct_paths = [airflow_path for airflow_path in airflow_input_paths
                             if path['path'].strip('...') in airflow_path]
            if len(correct_paths) == 1:
                path['path'] = correct_paths[0]
            else:
                print(f"WARNING: {application_id}: Can't correct input {path['path']}, "
                      f"cause there're none/multiple confusing paths to correct: {correct_paths}")
    return app_paths


if __name__ == "__main__":
    curdate_str = sys.argv[1]
    x_date = int(sys.argv[2])
    curdate = datetime.strptime(curdate_str, '%Y-%m-%d')
    begin_date_str = (curdate - timedelta(days=30)).strftime('%Y-%m-%d')
    tomorrow_date_str = (curdate + timedelta(days=1)).strftime('%Y-%m-%d')
    spark = init_spark3.setup(job_cfg=medium_config(), script_name='dag_log')

    # Get airflow runs
    airflow_runs = get_airflow_runs('airflow_db',      begin_date_str, tomorrow_date_str).append(
                   get_airflow_runs('airflow_dev_db',  begin_date_str, tomorrow_date_str))
    log_dirs = [_dir for _dir in get_log_dirs(curdate_str) if not (('fraud_speed' in _dir) |
                                                                   ('hourly_data_gov' in _dir) |
                                                                   ('metric_kafka' in _dir))]

    t, data = time.time(), []
    warn_tasks = {'cant_access': {}, 'no_sql_tasks': {}, 'no_path': {}, 'path_not_full': {}, 'path_corrected': {}, 'error': {}}

    # Log data
    for _dir in log_dirs:
        dag_id, task_id, execution_time, bash_command, script, run_time = get_dag_run_components(_dir, airflow_runs)
        dag_id = f"/dev {dag_id}" if (AIRFLOW_DEV_LOG_PATH in _dir) & ('url_processing' not in _dir) else dag_id

        for file in os.scandir(_dir):
            with open(file.path, "r") as f:
                line = next((l for l in f if ('applicationId' in l) | ('sparkUI' in l)), None)
                marking_success = next((l for l in f if ('Marking task as SUCCESS' in l)), None)

            if (marking_success is None) | (line is None): continue;

            # Get path from application log
            application_id = line[line.rfind('application_'):].replace('\n', '')
            try_ordinal = int(file.path.split('/')[-1].split('.')[0])
            if '***' in application_id:
                print(application_id, dag_id, task_id, run_time, execution_time)
            try:
                app_paths = get_application_io(spark, application_id)
            except Exception as e:
                import traceback
                print(f"error get_application_io app={application_id}")
                traceback.print_exc()
                warn_tasks['error'].setdefault(f"{dag_id}: {task_id}", []).append(execution_time)

            # Identify the application where we can't trace any paths
            _warn_id = ('cant_access' if app_paths == [-1] else
                        'no_sql_tasks' if app_paths == [0] else
                        'no_path' if app_paths == [] else None)
            if (_warn_id is not None):
                if (dag_id not in EXPORT_AND_METRIC_DAGS) & (f"{dag_id}: {task_id}" not in EXPORT_AND_METRIC_TASKS):
                    warn_tasks[_warn_id].setdefault(f"{dag_id}: {task_id}", []).append(execution_time)
                continue

            # Clean application paths (in case of bug in spark logging), then log data
            if is_having_trimmed_input(app_paths):
                app_paths = correct_input_paths(file, application_id, app_paths)
                _warn_id = 'path_not_full' if is_having_trimmed_input(app_paths) else 'path_corrected'
                warn_tasks[_warn_id].setdefault(f"{dag_id}: {task_id}", []).append(execution_time)

            for path in app_paths:
                path.update({'dag_id': dag_id, 'task_id': task_id,
                             'execution_time': execution_time, 'try_ordinal': try_ordinal,
                             'bash_command': bash_command, 'script': script, 'run_time': run_time})

            data += app_paths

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
    print("\nCan access, can retrieve paths, can't get full FileScan paths:")
    pp.pprint(warn_tasks['path_not_full'])
    print("\nErrors:")
    pp.pprint(warn_tasks['error'])

    # Write df
    df = (spark.createDataFrame(data, DF_SCHEMA).drop_duplicates()
          .withColumn('latest_run_time', F.round(F.col('run_time') / 1e9, 0).cast('timestamp')).drop('run_time')
          .withColumn('execution_time', F.to_timestamp(F.col('execution_time')))
          .withColumn('execution_date', F.to_date(F.col('execution_time')))
          .withColumn('run_date', F.lit(curdate_str)))
    df.printSchema()
    df.write.mode("overwrite").parquet("{}/run_date={}".format(LINEAGE_V3_PATH, curdate_str))

    spark.stop()