import networkx as nx
from datetime import date, datetime, timedelta
import pandas as pd
import subprocess
import matplotlib.pyplot as plt
from networkx.drawing.nx_pydot import graphviz_layout
from pyspark.sql import functions as F
import os, sys
from collections import Counter
import re
from typing import List, Tuple
from etl.common.hdfs import HDFSClient
from etl.common.data_lineage.lineage_param import *

sys.path.insert(0, '/apps/jupyter/airflow')

FIGURE_SIZE_H, NODE_STEP_H, FIGURE_SIZE_W, NODE_STEP_W, Y_OFF = 10, 5, 10, 17, 3
IGNORE_NODES = {'/fraud_v1/temporary_shockproof_active_set.py'}
DATE_FIND_1 = 'date='
DATE_FIND_1_RE = 'date={}[- /.]{}[- /.]{}'.format(YEAR_RE, MONTH_RE, DATE_RE)
DATE_FIND_2_RE = '{}{}{}$'.format(YEAR_RE, MONTH_RE, DATE_RE)
PARTITION_FIND_RE = '/([^/]*)(DATE|date)(><=|(\.startswith))'
HDFS_FIND_RE = f'hdfs://(({KAFKA_CLUSTER})|({DATANEST_CLUSTER})|({CICDATA_CLUSTER}))'


# --------------------------------------------------------------------------------    UTILS
def is_script(node):
    return None if node is None else '.py' in node


def shorting_node(node: str = None):
    if node is None:
        return None
    if is_script(node):
        return node[node.rfind('/', 0, node.rfind('/')):]

    node = re.sub(HDFS_FIND_RE, '', node)

    if DATE_FIND_1 in node:
        return node[:node.find(DATE_FIND_1)]
    elif re.search(DATE_FIND_2_RE, node) is not None:
        return re.sub(DATE_FIND_2_RE, '', node).strip()

    if node[-1] == '/': node = node[:-1];
    return node


def get_predecessors(group, node, distance=0):
    parent_list, children_list, result = list(group.predecessors(node)), list(group.successors(node)), {}
    for _parent in parent_list:
        if (_parent not in IGNORE_NODES) & (_parent not in children_list):
            new_distance = distance - 1 if is_script(_parent) else distance
            result.update({_parent: distance})
            result.update(get_predecessors(group, _parent, new_distance))
    return result


def get_successors(group, node, distance=0):
    parent_list, children_list, result = list(group.predecessors(node)), list(group.successors(node)), {}
    for _child in children_list:
        if (_child not in IGNORE_NODES) & (_child not in parent_list):
            new_distance = distance + 1 if is_script(_child) else distance
            result.update({_child: new_distance})
            result.update(get_successors(group, _child, new_distance))
    return result


def get_related_nodes(group, node):
    return {node: 0, **get_predecessors(group, node), **get_successors(group, node)}


def get_last_partition_from_hdfs(hdfs_client, directory: str):
    def get_last_partition(filestatus_list):
        for subdir in sorted([filestatus.name for filestatus in filestatus_list], reverse=True):
            for _find in [DATE_FIND_1_RE, DATE_FIND_2_RE]:
                if re.match(_find, subdir):
                    return subdir
        return None

    if directory is None:
        return None

    base_path = self.get_base_path(directory)
    path_cic = URI_CICDATA + base_path
    path_dn = URI_DATANEST + base_path
    if hdfs_client.exist(path_cic):
        sub_directory = get_last_partition(hdfs_client.ls(path_cic))
    elif hdfs_client.exist(path_dn):
        sub_directory = get_last_partition(hdfs_client.ls(path_dn))
    else:
        sub_directory = None

    if sub_directory is None:
        return None
    return "{}, {:.1f}G".format(sub_directory, hdfs_client.du(f'{directory}/{sub_directory}').length / 1024 ** 3)


def get_group_info(hdfs_client, nodes_distances, mode=NON_DATE):
    nodes_distances = {node: distance for node, distance in nodes_distances.items() if 'cassandra' not in node}
    nodes = list(set(nodes_distances.keys()))
    if mode == NON_DATE:
        labels_mapping = {node: node for node in nodes}
    else:
        labels_mapping = {node: (node if is_script(node)
                                 else "{0}\n{1}".format(node, get_last_partition_from_hdfs(hdfs_client, node)))
                          for node in nodes}

    script_nodes = list(filter(None, [node if is_script(node) else None for node in nodes]))
    path_nodes = list(filter(None, [node if not is_script(node) else None for node in nodes]))
    heights = max(nodes_distances.values()) - min(nodes_distances.values())
    _, widths = Counter(nodes_distances.values()).most_common(1)[0]

    return nodes_distances, nodes, labels_mapping, script_nodes, path_nodes, heights, widths


class DataLineage:
    def __init__(self, db_type: str = 'sql', always_reload_db: bool = True) -> None:
        pass

    def log_io(self, input_paths: list = [], output_paths: list = [], script: str = None):
        pass


class DataLineagev2:
    def __init__(self, spark, curdate_str: str = datetime.strftime(date.today() - timedelta(days=1), '%Y-%m-%d')):
        last_14d = (datetime.strptime(curdate_str, '%Y-%m-%d') - timedelta(days=14))
        last_14d_str = datetime.strftime(last_14d, '%Y-%m-%d')
        print(f'Get data_lineage log in recent 2 weeks, up to {curdate_str}!')

        self.df = spark.read.parquet(LINEAGE_PATH) \
            .filter(F.expr(f"execution_date > '{last_14d_str}' and execution_date <= '{curdate_str}'")).toPandas()
        self.df['short_script'] = self.df['script'].apply(shorting_node)
        self.df['short_start_node'] = self.df['start_node'].apply(shorting_node)
        self.df['short_end_node'] = self.df['end_node'].apply(shorting_node)

        self.G = nx.from_pandas_edgelist(
            df=self.df[self.df['short_start_node'].notnull() & self.df['short_end_node'].notnull()],
            source='short_start_node',
            target='short_end_node',
            create_using=nx.DiGraph,
        )
        self.hdfs_client = HDFSClient(spark)

    def get_lineage_df(self, dag_id=None, task_id=None, specific_node=None, date_mode=NON_DATE, max_distance=None):
        def get_distance(row, distance_dict):
            script = row['short_start_node'] if is_script(row['short_start_node']) else row['short_end_node']
            for _node, _distance in distance_dict.items():
                if script == _node: return _distance;
            return None

        def get_partition(row, partition_dict):
            return partition_dict.get(row['path'])

        def get_row_type(row):
            return '1. input->path' if is_script(row['short_end_node']) else '2. path->output'

        def get_path(row):
            return row['short_start_node'] if is_script(row['short_end_node']) else row['short_end_node']

        if (specific_node is None) & (dag_id is None) & (task_id is None):
            print("Don't have necessary parameters, put in dag_id, task_id or path!")
            return None

        if specific_node is None:
            df = (self.df[self.df['task_id'] == task_id] if task_id is not None else
                  self.df[self.df['dag_id'] == dag_id] if dag_id is not None else None)
            df['distance'] = None
            print(f"DataFrame with scripts & paths of dag_id: {dag_id}, task_id: {task_id}")
        else:
            nodes_distances = get_related_nodes(self.G, specific_node)
            if max_distance is not None:
                nodes_distances = {node: distance for node, distance in nodes_distances.items() if
                                   (abs(distance) <= max_distance)}
            nodes_distances, nodes, _, script_nodes, _, _, _ = get_group_info(self.hdfs_client, nodes_distances,
                                                                              date_mode)

            df = self.df[
                self.df['short_start_node'].isin(script_nodes) | self.df['short_end_node'].isin(script_nodes)].copy()
            df['distance'] = df.apply(get_distance, distance_dict=nodes_distances, axis=1)
            print(f"DataFrame with scripts & paths relating to {specific_node}")

        df['type'] = df.apply(get_row_type, axis=1)
        df['path'] = df.apply(get_path, axis=1)
        select_cols = ['distance', 'dag_id', 'task_id', 'type', 'script', 'path']
        df = df.sort_values(by=[*select_cols, 'execution_date']) \
            .drop_duplicates(subset=select_cols, keep='last').reset_index()

        if date_mode == NON_DATE:
            return df[select_cols]

        path_list = df['path'].drop_duplicates().values.tolist()
        paths_partitions_dict = {path: get_last_partition_from_hdfs(self.hdfs_client, path) for path in path_list}
        df['last_partition'] = df.apply(get_partition, partition_dict=paths_partitions_dict, axis=1)
        return df[[*select_cols, 'last_partition']]

    def trace_paths(
        self, specific_node,
        trace_type='all', trace_mode='dag, script, input_path, output_path',
        order_by='dag',
        date_mode=NON_DATE,
        max_distance=None
    ) -> List[Tuple[str, str, int]]:
        return_paths = []
        scripts = {
            node: distance for node, distance in (get_predecessors(self.G, specific_node) if trace_type == 'input' else
                                                  get_successors(self.G, specific_node) if trace_type == 'output' else
                                                  get_related_nodes(self.G, specific_node)).items()
            if is_script(node)
        }
        if max_distance is not None:
            scripts = {node: distance for node, distance in scripts.items() if abs(distance) <= max_distance}
        print(f"All information relating to {specific_node}:")
        if len(scripts) == 0: return;

        pd_df = pd.DataFrame(scripts.items(), columns=['short_script', 'distance'])
        pd_df = pd_df.merge(self.df[['short_script', 'script', 'dag_id', 'task_id']], on='short_script',
                            how='left').drop_duplicates()
        pd_df['least_distance'] = pd_df.groupby(['dag_id'])['distance'].transform('min')
        pd_df['most_distance'] = pd_df.groupby(['dag_id'])['distance'].transform('max')

        if order_by == 'dag':
            pd_df.sort_values(by=['least_distance', 'most_distance', 'dag_id', 'distance', 'task_id'], inplace=True)
        else:
            pd_df.sort_values(by=['distance', 'dag_id', 'task_id'], inplace=True)

        pre_index = ''
        for _d in pd_df.to_dict('records'):
            dag_id, task_id, short_script, script, distance = _d['dag_id'], _d['task_id'], _d['short_script'], _d['script'], _d['distance']
            if order_by == 'dag':
                if dag_id != pre_index:
                    pre_index = dag_id
                    print("------------------------------------------------------------------------------------------------------------------------")
                    print(f"DAG: {dag_id}")
                elif 'path' in trace_mode:
                    print('-----')
                print("distance: {}, task: {}".format(distance, task_id))
            else:
                if distance != pre_index:
                    pre_index = distance
                    print("------------------------------------------------------------------------------------------------------------------------")
                    print(f"distance: {distance}")
                elif 'path' in trace_mode:
                    print('-----')
                if 'dag' in trace_mode:
                    print("dag: {}, task: {}".format(dag_id, task_id))

            if 'script' in trace_mode:
                print(f"script: {script}")

            if 'input_path' in trace_mode:
                input_paths = (self.df[self.df['short_end_node'] == short_script][['short_start_node']]
                               .drop_duplicates().values.flatten().tolist())
                for i, path in enumerate(input_paths):
                    _temp = path
                    if date_mode != NON_DATE: _temp += ('/' + get_last_partition_from_hdfs(self.hdfs_client, path))
                    print("{}{}".format("input:  " if (i == 0) else "        ", _temp))
                    return_paths.append((_temp, 'input', distance))

            if 'output_path' in trace_mode:
                output_paths = (self.df[self.df['short_start_node'] == short_script][['short_end_node']]
                                .drop_duplicates().values.flatten().tolist())
                for i, path in enumerate(output_paths):
                    _temp = path
                    if date_mode != NON_DATE: _temp += ('/' + get_last_partition_from_hdfs(self.hdfs_client, path))
                    print("{}{}".format("output: " if (i == 0) else "        ", _temp))
                    return_paths.append((_temp, 'output', distance))
        return return_paths

    def draw_graph(self, specific_node, date_mode=NON_DATE, max_distance=None):
        nodes_distances = get_related_nodes(self.G, specific_node)
        if max_distance is not None:
            nodes_distances = {node: distance for node, distance in nodes_distances.items() if abs(distance) <= max_distance}

        nodes_distances, nodes, labels_map, script_nodes, path_nodes, width, height = (
            get_group_info(self.hdfs_client, nodes_distances, date_mode)
        )
        height = min(height, max_distance) if max_distance is not None else height

        group = self.G.subgraph(nodes)

        # Define nodes' layout
        pos = graphviz_layout(group, prog='dot')
        pos_labels = {k: (v[0], v[1] + Y_OFF) for k, v in pos.items()}
        # Draw edges
        nx.draw_networkx_edges(group, pos, width=1.5, alpha=0.8, edge_color='#7d7f7c', arrowsize=25)
        # Draw nodes
        nx.draw_networkx_nodes(group, pos, nodelist=script_nodes, edgecolors='#7d7f7c', node_color='#1A5D1A',
                               node_shape='h', node_size=300)
        nx.draw_networkx_nodes(group, pos, nodelist=path_nodes, edgecolors='#7d7f7c', node_color='#F1C93B',
                               node_shape='o', node_size=300)

        # Draw labels
        for node, (x, y) in pos_labels.items():
            _fontweight = 'demibold' if node == specific_node else 'normal'
            _fontcolor = '#EF6262' if node == specific_node else '#03012d'
            plt.text(x, y, labels_map[node], fontsize=17, fontweight=_fontweight, color=_fontcolor, zorder=5,
                     rotation=15, rotation_mode='anchor', linespacing=1.5, ha='center', va='bottom')

        # Add margins & display
        print(f"groups of nodes relating to {specific_node}:")
        plt.gca().margins(0.05, 0)
        fig = plt.gcf()
        fig.set_size_inches(FIGURE_SIZE_W + width * NODE_STEP_W, FIGURE_SIZE_H + height * NODE_STEP_H)
        plt.show()

# ------------------------------------------------------------------------------------------------------------------------
# Data Lineage v3

def is_dag_task(node):
    return None if node is None else ': ' in node


def trim_date(path):
    if re.search(PARTITION_FIND_RE, path) is not None:
        return path[:re.search(PARTITION_FIND_RE, path).start()]

    if re.search(f'/{DATE_FIND_2_RE}', path) is not None:
        return re.sub(f'/{DATE_FIND_2_RE}', '', path).strip()

    if re.search('\/[0-9][0-9]\.(.*)\/', path) is not None:
        return path[:re.search('\/[0-9][0-9]\.(.*)\/', path).end() - 1]
    return path


def create_node(row, node_type):

    def shorten_path(path):
        path = re.sub(HDFS_FIND_RE, '', path)
        return trim_date(path)

    if node_type == 'start_node':
        return shorten_path(row['path']) if row['type'] == 'input' else '{}: {}'.format(row['dag_id'], row['task_id'])
    else:
        return shorten_path(row['path']) if row['type'] == 'output' else '{}: {}'.format(row['dag_id'], row['task_id'])


def get_predecessors_v3(group, node, distance=0):
    parent_list, children_list, result = list(group.predecessors(node)), list(group.successors(node)), {node: distance}
    for _parent in parent_list:
        if not ((_parent in children_list) & is_dag_task(node)):
            new_distance = distance - 1 if is_dag_task(_parent) else distance
            result.update(get_predecessors_v3(group, _parent, new_distance))
    return result


def get_successors_v3(group, node, distance=0):
    parent_list, children_list, result = list(group.predecessors(node)), list(group.successors(node)), {node: distance}
    for _child in children_list:
        if not ((_child in parent_list) & is_dag_task(_child)):
            new_distance = distance + 1 if is_dag_task(_child) else distance
            result.update(get_successors_v3(group, _child, new_distance))
    return result


def get_related_nodes_v3(group, node, trace_type='all'):
    if trace_type == 'input':
        return get_predecessors_v3(group, node, 0 if is_dag_task(node) else 1)
    if trace_type == 'output':
        return get_successors_v3(group, node)

    result = get_predecessors_v3(group, node, 0 if is_dag_task(node) else 1)
    result.update(get_successors_v3(group, node))
    return result


class DataLineagev3:

    def __init__(self, spark, curdate_str: str = datetime.strftime(date.today() - timedelta(days=1), '%Y-%m-%d')):
        """
        :param spark: SparkSession
        :param curdate_str: current date (in string format) - default: yesterday date
        :return Class with logs dataframe and Graph of data lineage scripts
        """
        spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true") # speedup loading
        last_14d = (datetime.strptime(curdate_str, '%Y-%m-%d') - timedelta(days=14))
        last_14d_str = datetime.strftime(last_14d, '%Y-%m-%d')
        print(f'Get data_lineage log in recent 2 weeks, up to {curdate_str}!')

        self.df = (spark.read.parquet(LINEAGE_V3_PATH)
                   .filter(F.expr(f"run_date > '{last_14d_str}' and run_date <= '{curdate_str}'"))
                   .toPandas())
        self.df['start_node'] = self.df.apply(lambda row: create_node(row, node_type='start_node'), axis=1)
        self.df['end_node'] = self.df.apply(lambda row: create_node(row, node_type='end_node'), axis=1)
        self.df['latest_execution_time'] = self.df.groupby(['dag_id', 'task_id'])['execution_time'].transform('max')

        self.latest_run_df = self.df[self.df['start_node'].notnull() & self.df['end_node'].notnull() &
                                     (self.df['execution_time'] == self.df['latest_execution_time'])].drop_duplicates()
        self.G = nx.from_pandas_edgelist(
            df=self.latest_run_df[['start_node', 'end_node']],
            source='start_node',
            target='end_node',
            create_using=nx.DiGraph,
        )
        self.hdfs_client = HDFSClient(spark)

    def get_lineage_df(self, specific_node, trace_type='all', order_by='dag', max_distance=None, airflow_env='prod'):
        dag_task_list = {
            node: distance for node, distance in get_related_nodes_v3(self.G, specific_node, trace_type).items()
            if is_dag_task(node)
        }
        if 'prod' in airflow_env:
            dag_task_list = {node: distance for node, distance in dag_task_list.items() if '/dev' not in node}
        elif airflow_env == 'dev':
            dag_task_list = {node: distance for node, distance in dag_task_list.items() if '/dev' in node}
        if max_distance is not None:
            dag_task_list = {node: distance for node, distance in dag_task_list.items() if abs(distance) <= max_distance}
        if len(dag_task_list) == 0: return;

        pd_df = pd.DataFrame(dag_task_list.items(), columns=['dag_task', 'distance'])
        pd_df[['dag_id', 'task_id']] = pd_df['dag_task'].str.split(': ', expand=True)
        pd_df['least_distance'] = pd_df.groupby(['dag_id'])['distance'].transform('min')
        pd_df['most_distance'] = pd_df.groupby(['dag_id'])['distance'].transform('max')

        select_cols = ['latest_run_time', 'dag_id', 'task_id', 'execution_time', 'script', 'type', 'path']
        pd_df = pd_df.drop(columns=['dag_task'])\
            .merge(self.latest_run_df[select_cols].drop_duplicates(), on=['dag_id', 'task_id'], how='left')

        sort_order = (['least_distance', 'most_distance', 'dag_id', 'distance', 'latest_run_time']
                      if order_by == 'dag' else
                      ['distance', 'latest_run_time'])
        return pd_df.sort_values(by=sort_order, ignore_index=True).drop(columns=['least_distance', 'most_distance'])

    def trace_path(
        self, specific_node,
        trace_type='all', info='dag, script, input_path, output_path',
        include_date=False, order_by='dag',
        max_distance=None, airflow_env='prod'
    ) -> List[Tuple[str, str, int]]:
        return_paths = []
        pd_df = self.get_lineage_df(specific_node, trace_type, order_by, max_distance, airflow_env)
        if pd_df is None: return;
        print(f'All information relating to: {specific_node}')

        if not include_date:
            pd_df['path'] = pd_df['path'].apply(trim_date)

        pre_index = ''
        for _d in pd_df[['dag_id', 'task_id', 'distance']].drop_duplicates().to_dict('records'):
            dag_id, task_id, distance = _d['dag_id'], _d['task_id'], str(_d['distance'])

            if order_by == 'dag':
                if dag_id != pre_index:
                    pre_index = dag_id
                    print("\n------------------------------------------------------------------------------------------------------------------------\n"
                          f"DAG: {dag_id}")
                elif 'path' in info:
                    print('-----')
                print("distance: {}, task: {}".format(distance, task_id))
            else:
                if distance != pre_index:
                    pre_index = distance
                    print("\n------------------------------------------------------------------------------------------------------------------------\n"
                          f"distance: {distance}")
                elif 'path' in info:
                    print('-----')
                if 'dag' in info:
                    print("dag: {}, task: {}".format(dag_id, task_id))

            current_df = pd_df[(pd_df['dag_id'] == dag_id) & (pd_df['task_id'] == task_id)]
            if 'script' in info:
                script = list(set(current_df['script'].tolist()))[0]
                print(f'script: {script}')

            if 'input_path' in info:
                input_paths = list(set(current_df[current_df['type'] == 'input']['path']
                                       .drop_duplicates().sort_values(by='path')['path'].tolist()))
                for i, path in enumerate(input_paths):
                    print("{}{}".format("input:  " if (i == 0) else "        ", path))
                    return_paths.append((path, 'input', distance))

            if 'output_path' in info:
                output_paths = list(set(current_df[current_df['type'] == 'output']['path']
                                        .drop_duplicates().sort_values(by='path')['path'].tolist()))
                for i, path in enumerate(output_paths):
                    print("{}{}".format("output: " if (i == 0) else "        ", path))
                    return_paths.append((path, 'output', distance))
        return return_paths

    def get_dag_run_df(self, dag_id, only_latest_runs=True):
        pd_df = self.latest_run_df[(self.latest_run_df['dag_id'] == dag_id)] if only_latest_runs else \
                self.df[(self.df['dag_id'] == dag_id)]

        select_cols = ['run_date', 'latest_run_time', 'dag_id', 'task_id', 'execution_date', 'type', 'path']
        return pd_df[select_cols].sort_values(by=select_cols).reset_index(drop=True)