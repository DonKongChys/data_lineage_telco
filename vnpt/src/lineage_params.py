import os
from pyspark.sql import types as T

DAG_ID = 'dag_id'
TASK_ID = 'task_id'
RENDER = 'rendered_fields'
BASH_COMMAND = 'bash_command'
SCRIPT = 'script'
URL = 'mysql+pymysql://airflow:airflow@10.144.32.130/airflow'
URL_DEV = 'postgresql+psycopg2://airflow:7fe1e1b6c6ae653aa58a7daf7295ee670622434f@10.144.32.147/airflow'
HDFS_LOG_PATH = '/apps/airflow/logs'
INPUT_INDICATOR = '======================== LOG input paths'
OUTPUT_INDICATOR = '======================== LOG output paths'
END_LOG_INDICATOR = '======================== LOG input output done'
LINEAGE_LOG_PATH = os.getenv('VNPT_LINEAGE_LOG_PATH', '/project/data_lineage/v3')
FEATURE_STORE_PATH = os.getenv('VNPT_FEATURE_STORE_PATH', 'project/data_lineage/feature_store')
DATETIME_TEMPLATES = ['%Y-%m-%d', '%H:%M:%S', '%Y-%m-%d-%H-%M', '%Y-%m-%d-%H-%M-%S', '%Y-%m-%d %H:%M:%S', '%Y-%m-%dT%H']
LINEAGE_DF_SCHEMA = T.StructType([
    T.StructField('dag_id', T.StringType(), False),
    T.StructField('task_id', T.StringType(), False),
    T.StructField('execution_time', T.StringType(), False),
    T.StructField('try_ordinal', T.IntegerType(), False),
    T.StructField('run_time', T.LongType(), True),
    T.StructField('bash_command', T.StringType(), True),
    T.StructField('script', T.StringType(), True),
    T.StructField('application_id', T.StringType(), False),
    T.StructField('job_description', T.StringType(), False),
    T.StructField('type', T.StringType(), False),
    T.StructField('path', T.StringType(), False)
])

FEATURE_STORE_SCHEMA = T.StructType([
    T.StructField('dag_id', T.StringType(), False),
    T.StructField('task_id', T.StringType(), False),
    T.StructField('execution_time', T.StringType(), False),
    T.StructField('run_time', T.LongType(), True),
    T.StructField('application_id', T.StringType(), False),
    T.StructField('job_description', T.StringType(), False),
    T.StructField('type', T.StringType(), False),
    T.StructField('path', T.StringType(), False),
    T.StructField('column', T.StringType(), False)
])

YEAR_RE = '(19|20)\d\d'
MONTH_RE = '(0[1-9]|1[012])'
DATE_RE = '(0[1-9]|[12][0-9]|3[01])'
DATE_FIND_RE = '{}-{}-{}'.format(YEAR_RE, MONTH_RE, DATE_RE)
HDFS_FIND_RE = 'hdfs://cicdata'

EXPORT_DB_AND_METRIC_TASKS = ['bs_v4: check_feature',
                              'fraud_v4_2: export_fraud_check_db',
                              'fraud_v4_2: update_fraud_check_metrics',
                              'hourly_process_sms: metric_delay_sms',
                              'hourly_process_voice: metric_delay_voice',
                              'daily_fraud_ver1: export_fraud_db',
                              'daily_process_sms: check_hourly_sms',
                              'daily_process_voice: check_hourly_voice',
                              'fraud_rule_based: export_cf_feature',
                              'fraud_rule_based: export_rule_base_fraud',
                              'fraud_rule_based: metric_delay_cf',
                              'fraud_rule_based: metric_delay_cf_lte',
                              'hourly_bi_etl_process: run_etl_lead',
                              'weekly_credit_scoring_v1_2: export_db',
                              'weekly_credit_scoring_v1_2: metric_agg_ft',
                              'weekly_credit_scoring_v1_2: metric_daily_ft',
                              'weekly_credit_scoring_v1_2: metric_score_change_score_w_cell',
                              'weekly_credit_scoring_v1_2: metric_score_custom',
                              'weekly_credit_scoring_v1_2: metric_score_v1',
                              'weekly_credit_scoring_v1_2: metric_score_w_cell',
                              'weekly_gen_cs_kv_v1: check_feature_metrics_for_top_feature_request',
                              'weekly_gen_cs_kv_v1: export_score_to_db',
                              'weekly_gen_cs_kv_v1: metric_score',
                              'weekly_gen_cs_kv_v1: metric_score_change',
                              'weekly_gen_cs_kv_v1: metric_score_change_request_set',
                              'weekly_gen_cs_kv_v1: metric_score_count_request_set',
                              'weekly_gen_cs_kv_v1: top_feature_metric',
                              'weekly_gen_score_cs_v2_202010_phase1: check_feature_psi',
                              'weekly_gen_score_cs_v2_202010_phase1: check_fts',
                              'weekly_gen_score_cs_v2_202010_phase1: metric_score_change_cs_v2_202009',
                              'weekly_gen_score_cs_v2_202010_phase1: metric_score_change_cs_v2_202010',
                              'weekly_gen_score_cs_v2_202010_phase1: metric_score_change_cs_v2_202101',
                              'weekly_gen_score_cs_v2_202010_phase1: export_db_phase_1',
                              'weekly_gen_score_cs_v2_202010_phase1: metric_score_change_cs_v2_202011',
                              'weekly_gen_score_hc_generic_v3: metric_score_change',
                              'weekly_gen_score_hc_generic_v4: export_score_to_db',
                              'weekly_gen_score_hc_generic_v4: feature_psi',
                              'weekly_gen_score_hc_generic_v4: metric_score_change',
                              'gen_historical_proba_based_cs_v2: weekly_bin_pct_proba',
                              ]
AIRFLOW_PATH = 'http://10.144.32.130/airflow/home'

MERGE_FEATURE_TASKS = ['weekly_credit_scoring_v1_2: merging',
                       'weekly_gen_score_hc_generic_v3: merge_feature',
                       'weekly_gen_cs_kv_v1: merge_fts',
                       'weekly_gen_score_cs_v2_202010_phase1: merge_feature',
                       'weekly_gen_score_hc_generic_v4: merge_feature'
                       ]