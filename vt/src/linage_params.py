import os
from pyspark.sql import functions as F, window as W, types as T

DAG_ID = 'dag_id'
TASK_ID = 'task_id'
RENDER = 'rendered_fields'
BASH_COMMAND = 'bash_command'
SCRIPT = 'script'
AIRFLOW_LOG_PATH = '/apps/airflow/logs'
AIRFLOW_DEV_LOG_PATH = '/apps/airflow/logs_dev'
INPUT_INDICATOR = '======================== LOG input paths'
OUTPUT_INDICATOR = '======================== LOG output paths'
END_LOG_INDICATOR = '======================== LOG input output done'
LINEAGE_PATH = os.getenv('VT_LINEAGE_PATH', 'hdfs://cicdataha/project/data_lineage/execution_date=*')
LINEAGE_V3_PATH = os.getenv('VT_LINEAGE_V3_PATH', 'hdfs://cicdataha/project/data_lineage/v3')
DF_SCHEMA = T.StructType([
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

YEAR_RE = '(19|20)\d\d'
MONTH_RE = '(0[1-9]|1[012])'
DATE_RE = '(0[1-9]|[12][0-9]|3[01])'
DATE_FIND_RE = '{}-{}-{}'.format(YEAR_RE, MONTH_RE, DATE_RE)

NON_DATE = 'non-date'
KAFKA_CLUSTER, DATANEST_CLUSTER, CICDATA_CLUSTER = 'cicdata-consumer', 'datanest-ha', 'cicdataha'

EXPORT_AND_METRIC_DAGS = ['retention_policy', 'weekly_cs_performance_metric_2', 'daily_fraud_rule_based_v3']
EXPORT_AND_METRIC_TASKS = [
    'fraud_v4: fraud_v4_metric',
    'fraud_v4_v2: cassandra_drop',
    'fraud_v4_v2: cassandra_check',
    'fraud_v4_v2: fraud_v4_metric',
    'csv1_local_id: metric_score',
    'csv1_local_id: check_write_cs_to_cassandra',
    'csv1_local_id: update_model_version_config',
    'retention_policy: run_retention_policy',
    'daily_etl_bi_v2: compute_lead_cf_per_contact',
    'daily_etl_bi_v2: etl_mt_pdu_status',
    'daily_etl_bi_v2: etl_lead_clickhouse',
    'daily_etl_bi_v2: nid_credit_req_export',
    'daily_etl_bi_v2: check_score_version_request',
    'daily_etl_bi_v2: etl_lead_id_mt_id',
    'daily_etl_bi_v2: etl_lead_id_mt_id_clickhouse',
    'daily_etl_bi_v2: etl_mt_pdu_status_clickhouse',
    'daily_etl_bi_v2: nid_credit_req_cassandra_check',
    'daily_etl_bi_v2: nid_credit_req_cassandra_update_drop',
    'daily_process_mnp_2: write_mnp',
    'daily_process_mnp_2: metric_mnp',
    'daily_process_sms_1: monitor_qt_v1',
    'daily_process_do_not_call: metric',
    'daily_process_do_not_call: insert_dnc_task',
    'daily_fraud_rule_based_v2: etl_lead_db_hdfs',
    'daily_fraud_rule_based_v2: export_db_fraud_rule_base',
    'daily_fraud_rule_based_v2: export_cf_feature',
    'daily_fraud_rule_based_v2: metric_delay_speed',
    'daily_process_reject_1313: metric',
    'daily_fraud_v1_2_local_id: drop_table_cassandra_fraud_fts',
    'daily_fraud_v1_2_local_id: drop_table_cassandra_contact_fts',
    'daily_fraud_v1_2_local_id: drop_table_cassandra_active_contacts',
    'daily_fraud_v1_2_local_id: drop_table_cassandra_fraud_standalone',
    'daily_fraud_v1_2_local_id: check_write_cassandra_fraud_fts',
    'daily_fraud_v1_2_local_id: check_write_cassandra_active_contacts',
    'daily_fraud_v1_2_local_id: check_write_contact_fts_to_cassandra',
    'weekly_bsv4: bsv4_check_fts',
    'weekly_bsv5: bs_v5_check_fts',
    'weekly_fraud_v2: metric_fraud_scores_v22',
    'weekly_fraud_v2: drop_table_cassandra_fraud_score_v22',
    'weekly_fraud_v2: check_write_cassandra_fraud_score_v22',
    'weekly_gen_cs_kv_v1: metric_score_count_request_set',
    'weekly_gen_cs_kv_v1: update_model_version',
    'weekly_gen_cs_kv_v1: metric_feature_psi',
    'weekly_gen_cs_kv_v1: check_write_cassandra',
    'weekly_gen_cs_kv_v1: metrics_score_psi_and_percentile_request_set',
    'weekly_gen_cs_kv_v1: metrics_score_change',
    'weekly_gen_cs_kv_v1: metrics_score_psi_and_percentile',
    'weekly_gen_cs_kv_v1: metrics_score_change_request_set',
    'weekly_leadpool_ftp_file: daily_count_task',
    'weekly_leadpool_ftp_file: report',
    'weekly_merge_gen_income_v1: metric_score',
    'weekly_merge_gen_income_v1: metric_score_change',
    'weekly_merge_gen_income_v1: check_write_cassandra_vt_income_v1',
    'weekly_merge_gen_income_v1: update_model_version_vt_income_v1',
    'weekly_merge_gen_score_v3: check_write_cs_to_cassandra',
    'weekly_merge_gen_score_v3: metric_score_change_vt_cs_hc_tw_v3',
    'weekly_merge_gen_score_v3: metric_vt_cs_hc_clx_v3',
    'weekly_merge_gen_score_v3: metric_score_change_vt_cs_hc_clx_v3',
    'weekly_merge_gen_score_v3: metric_score',
    'weekly_merge_gen_score_v3: check_write_cassandra_vt_cs_hc_tw_v3',
    'weekly_merge_gen_score_v3: metric_vt_cs_hc_tw_v3',
    'weekly_merge_gen_score_v3: update_model_version_vt_cs_hc_tw_v3',
    'weekly_merge_gen_score_v3: update_model_version_config',
    'weekly_gen_cs_hc_generic_v4: update_model_version',
    'weekly_gen_cs_hc_generic_v4: metric_feature_psi',
    'weekly_gen_cs_hc_generic_v4: check_write_cassandra',
    'weekly_gen_cs_hc_generic_v4: metrics_score_change',
    'weekly_gen_cs_hc_generic_v4: metrics_score_psi_and_percentile',
    #
    'daily_fraud_rule_based_v3: metric_delay_speed',
    'hourly_url_processing: daily_netify_lookup_metric',
    'hourly_url_processing: run_metric',
    'weekly_bs_v5: bs_v5_202312_check_fts',
    'weekly_gen_cs_kv_v2: check_write_cassandra',
    'weekly_gen_cs_kv_v2: update_model_version',
    'weekly_gen_vt_cs_hc_generic_v5: check_write_cassandra',
    'fraud_v4_v2: merge_fraud_check_db',
    'weekly_gen_vt_cs_hc_generic_v5: update_model_version'
]