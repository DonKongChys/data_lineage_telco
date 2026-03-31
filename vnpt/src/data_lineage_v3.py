import networkx as nx
import pandas as pd
import subprocess
import matplotlib.pyplot as plt
from pyspark.sql import functions as F
import os
from datetime import date, datetime, timedelta
from collections import Counter
import re
# from etl.common.hdfs_client import HDFSClient
from etl.common.data_lineage.lineage_param import LINEAGE_LOG_PATH, HDFS_FIND_RE

FIGURE_SIZE_H, NODE_STEP_H, FIGURE_SIZE_W, NODE_STEP_W, Y_OFF = 10, 5, 10, 17, 3


# -------------------------------------------------------------     UTILS

def is_dag_task(node):
    return None if node is None else ': ' in node


def trim_date(path):
    for date_find in ['/date', '/send_date', '/msc_cdr', '/castdate']:
        if date_find in path:
            return path[:path.find(date_find)]
    date_search = '\/[0-9][0-9].(.*)\/'
    if re.search(date_search, path) is not None:
        return path[:re.search(date_search, path).end() - 1]
    return path


def create_node(row, node_type):
    
    def shorten_path(path):
        path = re.sub(HDFS_FIND_RE, '', path)
        return trim_date(path)

    if node_type == 'start_node':
        return shorten_path(row['path']) if row['type'] == 'input' else "{}: {}".format(row['dag_id'], row['task_id'])
    else:
        return shorten_path(row['path']) if row['type'] == 'output' else "{}: {}".format(row['dag_id'], row['task_id'])


def get_predecessors(graph, node, distance=0):
    parent_list, children_list, result = list(graph.predecessors(node)), list(graph.successors(node)), {node: distance}
    for _parent in parent_list:
        if not ((_parent in children_list) & is_dag_task(node)):
            new_distance = distance - 1 if is_dag_task(_parent) else distance
            result.update(get_predecessors(graph, _parent, new_distance))
    return result


def get_successors(graph, node, distance=0):
    parent_list, children_list, result = list(graph.predecessors(node)), list(graph.successors(node)), {node: distance}
    for _child in children_list:
        if not ((_child in parent_list) & is_dag_task(_child)):
            new_distance = distance + 1 if is_dag_task(_child) else distance
            result.update(get_successors(graph, _child, new_distance))
    return result


def get_related_nodes(graph, node, trace_type='all'):
    if trace_type == 'input':
        return get_predecessors(graph, node, 0 if is_dag_task(node) else 1)
    if trace_type == 'output':
        return get_successors(graph, node)

    result = get_predecessors(graph, node, 0 if is_dag_task(node) else 1)
    result.update(get_successors(graph, node))
    return result


def get_graph_info(nodes_distances):
    nodes_distances = {node: distance for node, distance in nodes_distances.items() if 'cassandra' not in node}
    if len(nodes_distances) == 0:
        return {}, [], {}, [], [], 0, 0
    nodes = list(set(nodes_distances.keys()))
    labels_mapping = {node: node for node in nodes}

    task_nodes = [node for node in nodes if is_dag_task(node)]
    path_nodes = [node for node in nodes if not is_dag_task(node)]
    heights = max(nodes_distances.values()) - min(nodes_distances.values())
    _, widths = Counter(nodes_distances.values()).most_common(1)[0]

    return nodes_distances, nodes, labels_mapping, task_nodes, path_nodes, heights, widths


def build_lineage_layout(nodes_distances, task_nodes, path_nodes, x_step=7.0, y_step=2.2, lane_gap=0.9):
    """Deterministic layout optimized for lineage readability."""
    pos = {}
    task_set = set(task_nodes)
    path_set = set(path_nodes)
    all_distances = sorted(set(nodes_distances.values()))

    for dist in all_distances:
        layer_nodes = [node for node, d in nodes_distances.items() if d == dist]
        layer_tasks = sorted([n for n in layer_nodes if n in task_set])
        layer_paths = sorted([n for n in layer_nodes if n in path_set])

        layer_size = max(len(layer_tasks), len(layer_paths), 1)
        if layer_size == 1:
            base_ys = [0.0]
        else:
            center = (layer_size - 1) / 2.0
            base_ys = [(center - i) * y_step for i in range(layer_size)]

        for i, node in enumerate(layer_tasks):
            pos[node] = (dist * x_step, base_ys[i] + lane_gap)
        for i, node in enumerate(layer_paths):
            pos[node] = (dist * x_step, base_ys[i] - lane_gap)

    return pos


def format_node_label(node, label_mode='short'):
    if label_mode == 'full':
        return node
    if is_dag_task(node):
        dag_id, task_id = node.split(': ', 1)
        return f"{task_id}\n({dag_id})"
    parts = [p for p in node.split('/') if p]
    if len(parts) >= 2:
        return f".../{parts[-2]}/{parts[-1]}"
    return node


class DataLineageV3:
    
    def __init__(
        self, 
        spark, 
        curdate_str: str = datetime.strftime(date.today() - timedelta(days=1), '%Y-%m-%d'), 
        look_back_date: int = 30,
    ):
        startdate_str = datetime.strftime(datetime.strptime(curdate_str, '%Y-%m-%d') - timedelta(days=look_back_date), '%Y-%m-%d')
        self.df = (spark.read.parquet(LINEAGE_LOG_PATH)
                   .filter(F.expr(f"execution_date > '{startdate_str}' and execution_date <= '{curdate_str}'"))
                   .toPandas())
        self.df['start_node'] = self.df.apply(lambda row: create_node(row, node_type='start_node'), axis=1)
        self.df['end_node'] = self.df.apply(lambda row: create_node(row, node_type='end_node'), axis=1)
        self.df['latest_execution_time'] = self.df.groupby(['dag_id', 'task_id'])['execution_time'].transform('max')

        self.latest_run_df = self.df[self.df['start_node'].notnull() &
                                     self.df['end_node'].notnull() &
                                     (self.df['execution_time'] == self.df['latest_execution_time'])].drop_duplicates()
        self.G = nx.from_pandas_dataframe(
            df=self.latest_run_df[['start_node', 'end_node']],
            source='start_node',
            target='end_node',
            create_using=nx.DiGraph,
        )
        # self.hdfs_client = HDFSClient(spark)


    def get_lineage_df(self, specific_node, trace_type='all', order_by='dag', include_date=False, max_distance=None):
        dag_task_list = {
            node: distance for node, distance in get_related_nodes(self.G, specific_node, trace_type).items()
            if is_dag_task(node)
        }
        if max_distance is not None:
            dag_task_list = {node: distance for node, distance in dag_task_list.items() if abs(distance) <= max_distance}
        if len(dag_task_list) == 0: return;

        pd_df = pd.DataFrame(dag_task_list.items(), columns=['dag_task', 'distance'])
        pd_df[['dag_id', 'task_id']] = pd_df['dag_task'].str.split(': ', expand=True)
        pd_df['least_distance'] = pd_df.groupby(['dag_id'])['distance'].transform('min')
        pd_df['most_distance'] = pd_df.groupby(['dag_id'])['distance'].transform('max')

        select_cols = ['run_date', 'latest_run_time', 'dag_id', 'task_id', 'execution_time', 'script', 'type', 'path']
        pd_df = pd_df.drop(columns=['dag_task']) \
                     .merge(self.latest_run_df[select_cols].drop_duplicates(), on=['dag_id', 'task_id'], how='left')

        sort_order = (['least_distance', 'most_distance', 'dag_id', 'distance', 'latest_run_time']
                      if order_by == 'dag' else 
                      ['distance', 'latest_run_time'])
        pd_df = pd_df.sort_values(by=sort_order).drop(columns=['least_distance', 'most_distance'])

        pd_df['path'] = pd_df['path'].apply(trim_date) if not include_date else pd_df['path']
        return pd_df


    def trace_path(self, specific_node, 
                   trace_type='all', info='dag, script, input_path, output_path', order_by='dag',
                   include_date=False, max_distance=None):
        pd_df = self.get_lineage_df(specific_node, trace_type, order_by, include_date, max_distance)
        if pd_df is None: return;

        pre_index = ''
        for _d in pd_df[['dag_id', 'task_id', 'distance']].drop_duplicates().to_dict('records'):
            dag_id, task_id, distance = _d['dag_id'], _d['task_id'], str(_d['distance'])
            if order_by == 'dag':
                if dag_id != pre_index:
                    pre_index = dag_id
                    print("\n----------------------------------------------------------------------------------------------------------------------\n"
                          f"DAG: {dag_id}")
                elif 'path' in info:
                    print('-----')
                print("distance: {}, task: {}".format(distance, task_id))
            else:
                if distance != pre_index:
                    pre_index = distance
                    print("\n----------------------------------------------------------------------------------------------------------------------\n"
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
                input_paths = (current_df[current_df['type'] == 'input'][['path']]
                               .drop_duplicates().sort_values(by='path')['path'].tolist())
                for i, path in enumerate(input_paths):
                    print("{} {}".format("input: " if (i == 0) else "       ", path))

            if 'output_path' in info:
                output_paths = (current_df[current_df['type'] == 'output'][['path']]
                               .drop_duplicates().sort_values(by='path')['path'].tolist())
                for i, path in enumerate(output_paths):
                    print("{} {}".format("output: " if (i == 0) else "        ", path))


    def get_dag_runs_df(self, dag_id, only_latest_runs=True):
        pd_df = self.latest_run_df[self.latest_run_df['dag_id'] == dag_id] if only_latest_runs else \
                self.df[self.df['dag_id'] == dag_id]

        return pd_df[['run_date', 'latest_run_time', 'dag_id', 'task_id', 'execution_date', 'type', 'path']] \
                .sort_values('run_date').reset_index(drop=True)

    def draw_graph(self, specific_node, trace_type='all', view_mode='all', label_mode='short', max_distance=None, figsize=None):
        """Draw a lineage graph centered around a specific node.

        Args:
            specific_node (str): Node label to trace from. Can be:
                - data path (e.g. '/data/vnpt_v2/sms')
                - dag-task node (e.g. 'daily_process_sms: convert_sms')
            trace_type (str): Which direction to traverse:
                - 'all': upstream + downstream
                - 'input': upstream only
                - 'output': downstream only
            view_mode (str): Which node group to display:
                - 'all': show both task nodes and path nodes
                - 'dag': show only dag-task nodes
                - 'path': show only path nodes
            label_mode (str): Label verbosity:
                - 'short': compact labels for readability
                - 'full': original full node labels
            max_distance (int|None): Limit number of hops from specific_node.
                If None, show full reachable subgraph.
            figsize (tuple|None): Matplotlib figure size (width, height).
                If None, auto-size based on graph shape.

        Notes:
            - Task nodes (`dag_id: task_id`) are drawn as green hexagons.
            - Path nodes are drawn as yellow circles.
            - `specific_node` is highlighted in red.
            - Layout is custom layered by lineage distance for better readability.
        """
        if not self.G.has_node(specific_node):
            print(f"Node not found in graph: {specific_node}")
            return

        nodes_distances = get_related_nodes(self.G, specific_node, trace_type)
        if max_distance is not None:
            nodes_distances = {node: distance for node, distance in nodes_distances.items() if abs(distance) <= max_distance}

        nodes_distances, nodes, labels_map, task_nodes, path_nodes, height, width = (
            get_graph_info(nodes_distances)
        )
        if len(nodes) == 0:
            print("No nodes to draw.")
            return

        if view_mode not in ['all', 'dag', 'path']:
            print(f"Invalid view_mode={view_mode}. Use one of: all, dag, path.")
            return

        if view_mode == 'dag':
            selected_nodes = [n for n in nodes if is_dag_task(n)]
        elif view_mode == 'path':
            selected_nodes = [n for n in nodes if not is_dag_task(n)]
        else:
            selected_nodes = nodes
        if specific_node not in selected_nodes:
            selected_nodes = [specific_node, *selected_nodes]

        selected_distances = {n: d for n, d in nodes_distances.items() if n in selected_nodes}
        selected_task_nodes = [n for n in selected_nodes if is_dag_task(n)]
        selected_path_nodes = [n for n in selected_nodes if not is_dag_task(n)]

        height = min(height, max_distance) if max_distance is not None else height

        if view_mode == 'all':
            group = self.G.subgraph(selected_nodes)
        else:
            group = nx.DiGraph()
            group.add_nodes_from(selected_nodes)
            selected_set = set(selected_nodes)
            for src in selected_nodes:
                for mid in self.G.successors(src):
                    for dst in self.G.successors(mid):
                        if dst in selected_set and dst != src:
                            group.add_edge(src, dst)

        if figsize is not None:
            plt.figure(figsize=figsize)
        else:
            fig_w = max(16, min(44, FIGURE_SIZE_W + max(1, width) * (NODE_STEP_W * 0.8)))
            fig_h = max(8, min(28, FIGURE_SIZE_H + max(1, height) * (NODE_STEP_H * 0.8)))
            plt.figure(figsize=(fig_w, fig_h))

        # Define nodes' layout
        pos = build_lineage_layout(selected_distances, selected_task_nodes, selected_path_nodes, x_step=6.0, y_step=2.6, lane_gap=1.0)
        # Draw edges
        nx.draw_networkx_edges(
            group, pos, width=1.2, alpha=0.45, edge_color='#6B7280',
            arrowsize=16, connectionstyle='arc3,rad=0.06'
        )
        # Draw nodes
        nx.draw_networkx_nodes(group, pos, nodelist=selected_task_nodes, edgecolors='#4B5563', node_color='#16A34A',
                               node_shape='h', node_size=520, linewidths=1.2)
        nx.draw_networkx_nodes(group, pos, nodelist=selected_path_nodes, edgecolors='#4B5563', node_color='#FACC15',
                               node_shape='o', node_size=520, linewidths=1.2)
        nx.draw_networkx_nodes(group, pos, nodelist=[specific_node], edgecolors='#B91C1C', node_color='#FCA5A5',
                               node_shape='o' if not is_dag_task(specific_node) else 'h', node_size=760, linewidths=2.0)

        # Draw labels
        for node, (x, y) in pos.items():
            _fontweight = 'demibold' if node == specific_node else 'normal'
            _fontcolor = '#EF6262' if node == specific_node else '#03012d'
            _label = format_node_label(labels_map[node], label_mode=label_mode)
            is_task = is_dag_task(node)
            y_text = y + 0.45 if is_task else y - 0.45
            v_align = 'bottom' if is_task else 'top'
            plt.text(
                x, y_text, _label, fontsize=10, fontweight=_fontweight, color=_fontcolor, zorder=5,
                rotation=0, linespacing=1.15, ha='center', va=v_align,
                bbox=dict(boxstyle='round,pad=0.18', fc='white', ec='none', alpha=0.65)
            )

        # Add margins & display
        print(f"groups of nodes relating to {specific_node} (trace_type={trace_type}, view_mode={view_mode}):")
        plt.gca().margins(0.05, 0)
        plt.axis('off')
        plt.tight_layout()
        plt.show()