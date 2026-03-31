import pandas as pd
import json
import re
import sys
from etl.common.init_spark3 import small_config, setup
from datetime import datetime, timedelta, timezone
from etl.common.hdfs import HDFSClient
from pyspark.sql import functions as F

pd.set_option('display.max_columns', 200)
pd.set_option('display.max_rows', 200)
pd.set_option('display.max_colwidth', 200)

YEAR_RE = '(19|20)\d\d'
MONTH_RE = '(0[1-9]|1[012])'
DATE_RE = '(0[1-9]|[12][0-9]|3[01])'
DATE_FIND_RE = '{}{}{}'.format(YEAR_RE, MONTH_RE, DATE_RE)


def is_delta_io_job(job_description: str):
    return '$annonfun$run$1 at DatabricksLogging.scala:77' in job_description


def is_io_job(job_description: str):
    return ('$annonfun$run$1 at DatabricksLogging.scala:77' in job_description) | \
           ('$anonfun$run$1 at DatabricksLogging.scala:77' in job_description) | \
           ('parquet at NativeMethodAccessorImpl.java:0' in job_description) | \
           ('csv at NativeMethodAccessorImpl.java:0' in job_description) | \
           ('save at NativeMethodAccessorImpl.java:0' in job_description)


def get_event_components(event: dict):
    return event['details'], event['physicalPlanDescription'], event['sparkPlanInfo']


def clean_partition(partition_filters):
    def convert_value(x: str, value_type):
        #       if not re.match(r'^\d+$', x): return x;
        if value_type == 'timestamp':
            return datetime.strftime(datetime.fromtimestamp(int(str(x)[:10]), tz=timezone(timedelta(hours=7))),
                                     '%Y-%m-%d')
        if value_type == 'int_from_1970':
            return datetime.strftime(datetime(1970, 1, 1) + timedelta(days=int(x)), '%Y-%m-%d')
        return x

    def clean_col(_col: str):
        #       print(_col, _col[0:_col.find('#')].replace('cast(', ''))
        return re.sub('(cast\()|(#\d*)|(as timestamp\))', '', _col).strip()

    def clean_condition(cond):
        cond = re.sub('(^\\()|(\\)$)', '', cond)
        if '...' in cond: return '...';
        for operator in [' < ', ' <= ', ' = ', ' >= ', ' > ']:
            temp = cond.split(operator)
            if len(temp) == 2:
                value_type = 'other'     if not re.match(r'^\d+$', temp[1].strip()) else \
                             'timestamp' if 'timestamp' in cond else \
                             'datediff'  if 'datediff'  in cond else 'int_from_1970'
                if value_type == 'dateadd': print(cond)
                return '/{}{}{}'.format(clean_col(temp[0]),
                                        operator.strip(),
                                        convert_value(temp[1].strip(), value_type))
        return ''

    if partition_filters == '[]': return [''];
    partition_filters = partition_filters.replace('[', '').replace(']', '')
    result = []
    sub_conds = partition_filters.split(' OR ') if 'OR' in partition_filters else [partition_filters]

    for sub_cond in sub_conds:
        if 'StartsWith' in sub_cond:
            _, _, _col, _, _filter, _ = re.match("(.*)(StartsWith\()(.*)(,)(.*)(\))", sub_cond).groups()
            clean_sub_cond = f"/{clean_col(_col)}.startswith('{_filter.strip()}')"
        else:
            conds = re.split(',\s*(?![^()]*\))', sub_cond)
            clean_sub_cond = ' - '.join([clean_condition(cond) for cond in conds if clean_condition(cond) != ''])
            if '...' in clean_sub_cond: clean_sub_cond = ''
        result += [clean_sub_cond]

    return result


def clean_location(location):
    if ('/rawdata/MHTT' in location):
        if re.search(DATE_FIND_RE, location) is not None:
            return location[:re.search(DATE_FIND_RE, location).end()]
        #       if location.endswith('...'):
        #           return location + ', '
    return location


def get_filescan_paths_from_plan(event: dict):
    def get_location(operation):
        result = []
        for _child in operation['children']: result += get_location(_child);

        if operation['nodeName'].strip() in ['Scan parquet', 'Scan text', 'Scan csv']:
            location = operation['metadata']['Location']
            partition_filters = operation['metadata']['PartitionFilters']
            location = clean_location(location[location.find('[') + 1:-1])
            result += [location + _partition for _partition in clean_partition(partition_filters)]
        return result

    _, _, spark_plan = get_event_components(event)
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
            location = clean_location(location[location.find('[') + 1:].replace(']', ''))
            partition_filters = partition_filters[partition_filters.find('['):]

            final_path = [location + _partition for _partition in clean_partition(partition_filters)]
            if final_path != ['']: paths += final_path;
    return list(set(paths))


def get_filescan_paths(event: dict):
    from_plan_paths = get_filescan_paths_from_plan(event)
    from_string_paths = get_filescan_paths_from_string(event)

    filescan_paths = (
        ({*from_plan_paths, *[p for p in from_string_paths if '...' not in p]}) if is_delta_io_job(
            event['description']) else
        from_plan_paths if len(from_plan_paths) > 0 else
        from_string_paths
    )
    return [path for paths in filescan_paths for path in re.split(',\s*(?![^()]*\))', paths)]


def get_deltamerge_paths(event: dict):
    def get_deltascan(operation):
        node_name = operation['nodeName']
        if 'Scan ExistingRDD Delta Table State' in node_name:
            return [node_name[node_name.find('hdfs://'):node_name.find('/_delta_log')].strip()]

        for _child in operation['children']:
            _temp = get_deltascan(_child)
            if _temp != []: return _temp;
        return []

    deltamerge_command = "org.apache.spark.sql.delta.commands.MergeIntoCommand"
    details, _, spark_plan = get_event_components(event)
    if deltamerge_command in details:
        return get_deltascan(spark_plan)
    return []


def get_inserthadoop_paths(event: dict):
    def get_inserthadoop(operation):
        inserthadoop_command = 'Execute InsertIntoHadoopFsRelationCommand'
        if inserthadoop_command in operation['nodeName']:
            simple_string = operation['simpleString'].replace(inserthadoop_command, "")
            return [simple_string[:simple_string.find(',')].strip()]

        for _child in operation['children']:
            _temp = get_inserthadoop(_child)
            if _temp != []: return _temp;
        return []

    _, _, spark_plan = get_event_components(event)
    return get_inserthadoop(spark_plan)


def print_application_log(spark, application_id):
    hdfs_client = HDFSClient(spark)
    full_path = hdfs_client.get_dir_with_cluster(f'/spark2-history/{application_id}')
    if full_path is None:
        print(f'WARNING: No application file ({application_id})!')
        return [-1]

    owner = hdfs_client.status(full_path).owner
    if owner != 'jupyter':
        print(f"WARNING: Can't access to {application_id}: owner is {owner}!")
        return [-1]

    try:
        #       sql_execution = '{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart"'
        log_df = spark.read.text(full_path) # .filter(F.col('value').startswith(sql_execution))
        application_log = list(log_df.select('value').toPandas()['value'])
    except:
        print(f"WARNING: Can't access to {application_id} file!")
        return [-1]

    if application_log == []:
        print(f"WARNING: applicationId: {application_id} don't have SQLExecution events!")
        return [0]

    for line in application_log:
        print(line)


def get_application_io(spark, application_id):
    application_id = re.sub('\s+', '', application_id)
    hdfs_client = HDFSClient(spark)
    full_path = hdfs_client.get_dir_with_cluster(f'/spark2-history/{application_id}')
    if full_path is None:
        print(f'WARNING: No application file ({application_id})!')
        return [-1]

    owner = hdfs_client.status(full_path).owner
    if owner != 'jupyter':
        print(f"WARNING: Can't access to {application_id}: owner is {owner}!")
        return [-1]

    try:
        sql_execution = '{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart"'
        log_df = spark.read.text(full_path).filter(F.col('value').startswith(sql_execution))
        application_log = list(log_df.select('value').toPandas()['value'])
    except Exception as e:
        print(e)
        print(f"WARNING: Can't access to {application_id} file!")
        return [-1]

    if application_log == []:
        # print(f"WARNING: applicationId: {application_id} don't have SQLExecution events!")
        return [0]

    data = []
    for line in application_log:
        event = json.loads(line)
        description = event['description'] if is_delta_io_job(event['description']) else \
            "{}: {}".format(str(event['executionId']), event['description'])
        data += [
            *[{'application_id': application_id,
               'job_description': description,
               'type': 'input',
               'path': _path} for _path in get_filescan_paths(event)],
            *[{'application_id': application_id,
               'job_description': description,
               'type': 'output',
               'path': _path} for _path in [*get_deltamerge_paths(event), *get_inserthadoop_paths(event)]]
        ]

    return [io for io in data if is_io_job(io['job_description'])]


if __name__ == "__main__":
    #    application_id = sys.argv[1]
    spark = setup(job_cfg=small_config(), script_name='data_lineage_analyze_log')
    #    application_ids = [application_id]
    application_ids = [
        'application_1700801286143_34779',
        'application_1712895902755_22445'
        #       'application_1695279153037_55379',
        #       'application_1695279153037_55655',
        #       'application_1695279153037_55551'
    ]
    #    application_ids = ['application_1695279153037_36652']

    application_paths = []
    for application_id in application_ids:
        print(application_id)
        application_paths += get_application_io(spark, application_id)
    #   print_application_log(spark, application_id)

    print(application_paths)

    # result = pd.DataFrame.from_dict(application_paths).drop_duplicates()
    # print(
    #    (result[result['job_description'].str.contains('$annonfun$run$1 at DatabricksLogging.scala:77') |
    #            result['job_description'].str.contains('$annonfun$run$1 at DatabricksLogging.scala:77')]
    #    .sort_values(by=['application_id', 'job_description', 'type'])
    #    .reset_index(drop=True).head(1000)
    #    )
    # )

    spark.stop()