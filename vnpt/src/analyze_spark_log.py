import sys

sys.path.insert(0, '/apps/jupyter/airflow')
import pandas as pd
import json
import re
import sys
from etl.common.init_spark3 import small_config, setup
from datetime import datetime, timedelta, timezone
from pprint import PrettyPrinter
pd.set_option('display.max_columns', None)
pd.set_option('display.max_rows', None)
pd.set_option('display.max_colwidth', None)

SPARK2_HISTORY = 'hdfs://master01.cicdata.io/spark2-history'


def is_io_job(job_description: str):
    return ('$anonfun$run$1 at DatabricksLogging.scala:77' in job_description) | \
           ('parquet at NativeMethodAccessorImpl.java:0' in job_description) | \
           ('csv at NativeMethodAccessorImpl.java:0' in job_description) | \
           ('save at NativeMethodAccessorImpl.java:0' in job_description)


def get_event_components(event: dict):
    return event['details'], event['physicalPlanDescription'], event['sparkPlanInfo']


def clean_partition(partition_filters):
    
    def convert_to_date(x: int, is_timestamp):
        if is_timestamp:
            _date = datetime.fromtimestamp(int(str(x)[:10]), tz=timezone(timedelta(hours=7)))
        else:
            _date = datetime(1970, 1, 1) + timedelta(days=x)
        return datetime.strftime(_date, '%Y-%m-%d')

    def clean_condition(cond):
        operators = [' < ', ' <= ', ' = ', ' >= ', ' > ']
        cond = cond.replace('(', '').replace(')', '')
        if '...' in cond: return cond;
        for operator in operators:
            temp = cond.split(operator)
            if len(temp) == 2:
                temp[0] = temp[0][0:temp[0].find('#')].replace('cast', '')
                temp[1] = convert_to_date(int(temp[1]), 'timestamp' in cond)
                return '/{}{}{}'.format(temp[0], operator.strip(), temp[1])
        return ''

#   print(partition_filters)
    if partition_filters == '[]': return [''];
    partition_filters = partition_filters.replace('[', '').replace(']', '')
    all_conds = []
    sub_conds = partition_filters.split(' OR ') if 'OR' in partition_filters else [partition_filters]

    for sub_cond in sub_conds:
        conds = sub_cond.split(', ')
        clean_sub_cond = ' - '.join([clean_condition(cond) for cond in conds if clean_condition(cond) != ''])
        all_conds += [clean_sub_cond]
    return all_conds


def get_filescan_paths_from_plan(event: dict):
    
    def get_location(operation):
        result = []
        for _child in operation['children']:
            result += get_location(_child)

        if operation['nodeName'].strip() in ['Scan parquet', 'Scan text', 'Scan csv']:
            location = operation['metadata']['Location']
            partition_filters = operation['metadata']['PartitionFilters']
            result += [location[location.find('[') + 1:-1] + _partition
                       for _partition in clean_partition(partition_filters)]
        return result

    _, _, spark_plan = get_event_components(event)
    # print(spark_plan)
    return list(set(get_location(spark_plan)))


def get_filescan_paths_from_string(event: dict):
    
    def parse_plan(plan: str):
        return [substring.replace('\n', '').replace('    ', '').strip() for substring in plan.split('+-')]

    _, all_plan, _ = get_event_components(event)
    physical_plan = all_plan[all_plan.find("== Physical Plan =="):]
    paths = []
    for operation in parse_plan(physical_plan):
        if operation.startswith('FileScan'):
            location = operation[operation.find('Location'):operation.find('PartitionFilters') - 2]
            partition_filters = operation[operation.find('PartitionFilters'):operation.find('PushedFilters') - 2]

            final_path = [location[location.find('[') + 1:].replace(']', '') + _partition
                          for _partition in clean_partition(partition_filters[partition_filters.find('['):])
                          ]
            if final_path != ['']: paths += final_path;
    # print(paths)
    return list(set(paths))


def get_filescan_paths(event: dict):
    paths_from_plan = list(set(get_filescan_paths_from_plan(event)))
    paths_from_string = list(set(get_filescan_paths_from_string(event)))

    if event['description'] == '$anonfun$run$1 at DatabricksLogging.scala:77':
        filescan_paths = list(set([*paths_from_plan,
                                   *[p for p in paths_from_string if '...' not in p]]))
    else:
        filescan_paths = paths_from_plan if paths_from_plan != [] else paths_from_string

    return [path for paths in filescan_paths for path in paths.split(', ')]


def get_filescan_and_readschema(event: dict):
    
    def get_info(operation):
        result = []
        for _child in operation['children']:
            result += get_info(_child)

        if operation['nodeName'].strip() in ['Scan parquet', 'Scan text', 'Scan csv']:
            location = operation['metadata']['Location']
            partition_filters = operation['metadata']['PartitionFilters']
            paths = [location[location.find('[') + 1:-1] + _partition for _partition in clean_partition(partition_filters)]

#           print(operation['metadata']['ReadSchema'])
            read_schema = operation['metadata']['ReadSchema'].replace('struct<', '').replace('>', '')
            columns = [col.split(':')[0]
                       for col in re.split(r",(?=[a-zA-Z])", read_schema.replace('struct<','').replace('>',''))]
#           print(columns)

            result += [{'path': path, 'column': column} for path in paths for column in columns]
        return result

    _, _, spark_plan = get_event_components(event)
    return get_info(spark_plan)


def get_deltamerge_paths(event: dict):
    
    def get_deltascan(operation):
        if deltascantable in operation['nodeName']:
            return [operation['nodeName'][operation['nodeName'].find('hdfs://'):
                                          operation['nodeName'].find('/_delta_log')].strip()]
        for _child in operation['children']:
            _temp = get_deltascan(_child)
            if _temp != []: return _temp;
        return []

    deltamerge = "org.apache.spark.sql.delta.commands.MergeIntoCommand"
    deltascantable = 'Scan ExistingRDD Delta Table State'
    details, all_plan, spark_plan = get_event_components(event)
    if deltamerge in details:
        return get_deltascan(spark_plan)
    return []


def get_inserthadoop_paths(event: dict):
    inserthadoop = "Execute InsertIntoHadoopFsRelationCommand"
    _, _, spark_plan = get_event_components(event)

    if inserthadoop in spark_plan['nodeName']:
        simple_string = spark_plan['simpleString'].replace(inserthadoop, "")
        return [simple_string[:simple_string.find(',')].strip()]
    return []

def get_apllication_io(spark, application_id):
    log_df = spark.read.text(f'{SPARK2_HISTORY}/{application_id}')
    application_log = list(log_df.select('value').toPandas()['value'])
    if application_log == []:
        print(f"ERR: applicationId: {application_id} missed log!")
        return [-1]

    sql_execution = f'"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart"'
    data = []
    for line in application_log:
        if line[1:].startswith(sql_execution):
            event = json.loads(line)
            # print(event)
            description = (
                event['description'] if event['description'] == '$anonfun$run$1 at DatabricksLogging.scala:77'
                else "{}: {}".format(str(event['executionId']), event['description'])
            )
            data += [
                *[{'application_id': application_id,
                   'job_description': description,
                   'type': 'input',
                   'path': _input} for _input in get_filescan_paths(event)],
                *[{'application_id': application_id,
                   'job_description': description,
                   'type': 'output',
                   'path': _output} for _output in [*get_deltamerge_paths(event), *get_inserthadoop_paths(event)]]
            ]
    return [io for io in data if is_io_job(io['job_description'])]


def get_application_input_paths_and_schema(spark, application_id):
    log_df = spark.read.text(f'{SPARK2_HISTORY}/{application_id}')
    application_log = list(log_df.select('value').toPandas()['value'])
    if application_log == []:
        print(f"ERR: applicationId: {application_id} missed log!")
        return [-1]

    sql_execution = f'"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart"'
    data = []
    for line in application_log:
        if line[1:].startswith(sql_execution):
            event = json.loads(line)
            # print(event)
            description = (
                event['description'] if event['description'] == '$anonfun$run$1 at DatabricksLogging.scala:77'
                else "{}: {}".format(str(event['executionId']), event['description'])
            )
            data += [
                *[{'application_id': application_id,
                   'job_description': description,
                   'type': 'input',
                   'path': _info['path'],
                   'column': _info['column']} for _info in get_filescan_and_readschema(event)]
            ]
    return [io for io in data if is_io_job(io['job_description'])]


if __name__ == "__main__":
    application_id = sys.argv[1]
    spark = setup(job_cfg=small_config(), script_name='data_lineage_analyze_log')

    application_ids = [application_id]
    # application_ids = [
    #     'application_1688445091483_48400',]

    application_paths = []
    app_infos = []
    for application_id in application_ids:
        try:
            current_application_paths = get_apllication_io(spark=spark, application_id=application_id)
            current_app_infos = get_application_input_paths_and_schema(spark, application_id)
        except Exception as exc:
            print(f"WARN: skip applicationId={application_id} due to unexpected error: {exc}")
            continue

        # Skip this application_id when log read/parsing failed.
        if current_application_paths == [] and current_app_infos == []:
            print(f"WARN: applicationId={application_id} is skipped.")
            continue

        application_paths += current_application_paths
        app_infos += current_app_infos

    # pp = PrettyPrinter(width=200, compact=True)
    # pp.pprint(application_paths)
    # print('\n')
    # pp.pprint(app_infos)

    result = pd.DataFrame.from_dict(app_infos).drop_duplicates()
    print(
        (pd.DataFrame.from_dict(app_infos).drop_duplicates()
         .sort_values(by=['application_id', 'type', 'path'])
         # [['type', 'start_node', 'end_node']]
         .reset_index(drop=True).head(1000)
         )
    )

    spark.stop()