import regex as re
import os
import sys
from datetime import datetime, timedelta
import pandas as pd
import sqlalchemy
from etl.common.utils import log_io_file_path
from pyspark.sql import functions as F, window as W
from etl.common import init_spark3
from etl.common.spark_config import small_config, medium_config
from etl.common.utils import log_io_file_path

# PARAMETER
###################################################################
DAG_ID = 'dag_id'
TASK_ID = 'task_id'
RENDER = 'rendered_fields'
BASH_COMMAND = 'bash_command'
SCRIPT = 'script'
URL = 'postgresql+psycopg2://airflow:123@localhost/airflow'
HDFS_LOG_PATH = '/apps/airflow/logs'
INPUT_INDICATOR = '======================== LOG input paths'
OUTPUT_INDICATOR = '======================== LOG output paths'
END_LOG_INDICATOR = '======================== LOG input output done'
LOG_OUT_PATH = 'hdfs://cicdataha/project/data_lineage'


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


def get_airflow_runs(begin_date_str: str, curdate_str: str):
    get_task_query = f"""
        select dag_id, task_id, execution_date as execution_time, rendered_fields,
               rendered_fields->>'bash_command' as bash_command
        from rendered_task_instance_fields
        where execution_date >= '{begin_date_str}' and execution_date <= '{curdate_str}'
    """
    engine = sqlalchemy.create_engine(URL)
    airflow_tasks = pd.read_sql(con=engine, sql=get_task_query)
    airflow_tasks = airflow_tasks[~airflow_tasks['bash_command'].isnull()]
    airflow_tasks[SCRIPT] = airflow_tasks[BASH_COMMAND].map(get_script_execution_from_bash_command)
    return airflow_tasks


def get_log_dirs(begin_date_str: str, curdate_str: str):
    log_dir = []
    for rundate in pd.date_range(start=begin_date_str, end=curdate_str, freq='D').tolist():
        rundate_str = datetime.strftime(rundate, '%Y-%m-%d')
        log_dir += [x[0] for x in os.walk(HDFS_LOG_PATH)
                    if (rundate_str in x[0]) & ('/apps/airflow/logs/scheduler' not in x[0])]
    return log_dir


def create_log_io(dag_id, task_id, execution_time, bash_command, try_ordinal, script, input_paths, output_paths):
    def _relation(dag_id, task_id, execution_time, bash_command, try_ordinal, script, _start, _end):
        return {'dag_id': dag_id, 'task_id': task_id, 'execution_time': execution_time, 'bash_command': bash_command,
                'try_ordinal': try_ordinal, 'script': script, 'start_node': _start, 'end_node': _end}

    input_paths = list(set(input_paths))
    output_paths = list(set(output_paths))

    if input_paths == output_paths == []:
        return [_relation(dag_id, task_id, execution_time, bash_command, try_ordinal, script, '', '')]

    return \
        [_relation(dag_id, task_id, execution_time, bash_command, try_ordinal, script, _start, script) for _start in input_paths] \
      + [_relation(dag_id, task_id, execution_time, bash_command, try_ordinal, script, script, _end) for _end in output_paths]


def save_to_parquet(spark, log_io_dict, curdate_str):
    df = spark.createDataFrame(log_io_dict)
    df = df.withColumn('execution_time', F.to_timestamp(F.col('execution_time'), "yyyy-MM-dd'T'HH:mm:ss")) \
           .withColumn('try_ordinal', F.col('try_ordinal').cast('int')) \
           .withColumn('execution_date', F.to_date(F.col('execution_time')))

    for _col in ['bash_command', 'script', 'start_node', 'end_node']:
        df = df.withColumn(_col, F.when(F.col(_col) == F.lit(''), None).otherwise(F.col(_col)))

    for rundate in df.select('execution_date').distinct().rdd.flatMap(lambda x: x).collect():
        if datetime.strftime(rundate, '%Y-%m-%d') <= curdate_str:
            out_path = os.path.join(LOG_OUT_PATH, f'execution_date={rundate}')
            df.filter(F.expr(f"execution_date = '{rundate}'")).write.mode('overwrite').parquet(out_path)


if __name__ == "__main__":
    curdate_str = sys.argv[1]
    curdate = datetime.strptime(curdate_str, '%Y-%m-%d')
    # if curdate.weekday() != 6:
    #     print('Not Sunday, no need to run!')
    #     exit(0)
    begin_date_str = (curdate - timedelta(days=14)).strftime('%Y-%m-%d')
    tomorrow_date_str = (curdate + timedelta(days=1)).strftime('%Y-%m-%d')
    spark = init_spark3.setup(job_cfg=small_config(), script_name='dag_log')

    airflow_runs = get_airflow_runs(begin_date_str, tomorrow_date_str)
    log_dirs = get_log_dirs(begin_date_str, curdate_str)
    log_io_dict = []

    for _dir in log_dirs:
        dag_id, task_id, execution_time = _dir.replace(f'{HDFS_LOG_PATH}/', '').split('/')

        query_cond = f"dag_id == '{dag_id}' and task_id == '{task_id}' and execution_time == '{execution_time}'"
        bash_ = airflow_runs.query(query_cond)[BASH_COMMAND].values.tolist()
        script_ = airflow_runs.query(query_cond)[SCRIPT].values.tolist()
        script_str = '' if (script_ == [None]) | (script_ == []) else script_[0]
        bash_command = '' if (bash_ == [None]) | (bash_ == []) else bash_[0]

        for file in os.scandir(_dir):
            indicator, input_paths, output_paths, try_ordinal = '', [], [], file.path.split('/')[-1].split('.')[0]

            with open(file.path, "r") as f:
                for line in f.readlines():
                    indicator = 'input' if INPUT_INDICATOR in line \
                                else 'output' if OUTPUT_INDICATOR in line \
                                else 'done' if END_LOG_INDICATOR in line else indicator

                    if (indicator == 'input') & ('input_path' in line):
                        input_paths += [line[line.find('input_path'):].replace(f'input_path: ', '').strip()]
                    if (indicator == 'output') & ('output_path' in line):
                        output_paths += [line[line.find('output_path'):].replace(f'output_path: ', '').strip()]
                    if indicator == 'done': break;

            log_io_dict += create_log_io(dag_id, task_id, execution_time, bash_command,
                                         try_ordinal, script_str, input_paths, output_paths)

    save_to_parquet(spark, log_io_dict, curdate_str)

    log_io_file_path([HDFS_LOG_PATH], [LOG_OUT_PATH])