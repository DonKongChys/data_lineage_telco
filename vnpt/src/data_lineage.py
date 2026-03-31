#! follow design.md
from datetime import datetime
import json
import sys, os
from pprint import pprint
import networkx as nx
from abc import ABC, abstractmethod
from etl.common.utils import get_credentials
import sqlalchemy
import pandas as pd

DEFAULT_SQL_CREDENTIAL = 'bi_report_write'

A = 'path_script'
B = 'script_dag'
TIME = 'time'
START_NODE = 'start_node'
END_NODE = 'end_node'
SCRIPTS = 'scripts'
PATHS = 'paths'
DAGS = 'dags'
TABLE_PATH_SCRIPT = 'lineage_path_script'
TABLE_SCRIPT_DAG = 'lineage_script_dag'
START_NODE_TYPE = 'start_node_type'
END_NODE_TYPE = 'end_node_type'
SQL = 'sql'
HDFS = 'hdfs'
SCRIPT = 'script'

DB_PATH = '/apps/jupyter/data_lineage/data_lineage.db'

class SQLDatabaseInterface(ABC):
    def __init__(self, credential) -> None:
        super().__init__()
        host_mysql, port_mysql, db_mysql, username_mysql, password_mysql = get_credentials(credential)
        url = 'mysql+pymysql://{0}:{1}@{2}:{3}/{4}?charset=utf8mb4'.format(
            username_mysql, password_mysql, host_mysql, port_mysql, db_mysql
        )
        engine = sqlalchemy.create_engine(url)
        self.engine = engine

    def load(self):
        try:
            data_a = pd.read_sql(con=self.engine, sql=f'select * from {TABLE_PATH_SCRIPT}').drop_duplicates() \
                .set_index('pair').to_dict(orient='index')
            len(data_a)
            data_b = pd.read_sql(con=self.engine, sql=f'select * from {TABLE_SCRIPT_DAG}').drop_duplicates() \
                .set_index('pair').to_dict(orient='index')
            len(data_b)
            return {A: data_a, B: data_b}
        except Exception as e:
            print('can not load database SQL')
            print(e)

    def persist(self, data):
        try:
            df_data_a = pd.DataFrame.from_dict(data[A], orient='index').reset_index().rename({'index':'pair'}, axis=1)
            df_data_b = pd.DataFrame.from_dict(data[B], orient='index').reset_index().rename({'index':'pair'}, axis=1)
        except Exception as e:
            print(f'can not parse data lineage data to Pandas DataFrame')
            print(e)
        try:
            df_data_a.to_sql(con=self.engine, name=TABLE_PATH_SCRIPT, if_exists='replace', index=False)
            df_data_b.to_sql(con=self.engine, name=TABLE_SCRIPT_DAG, if_exists='replace', index=False)
        except Exception as e:
            print(f'can not write to database SQL table')
            print(e)

class DataLineage(ABC):
    def __init__(self, db_type:str='sql') -> None:
        self.db_type = db_type
        if self.db_type == 'sql':
            self.db_interface = SQLDatabaseInterface(credential=DEFAULT_SQL_CREDENTIAL)
        else:
            raise Exception('only accept db_type sql')

    def _load_db(self):
        self._db = self.db_interface.load()

    def _persist_db(self):
        self.db_interface.persist(self._db)

    def _clean_path(self, path:str):
        try:
            process_path = path
            process_path = process_path.strip()
            process_path = os.path.normpath(process_path)
            process_path = os.path.realpath(process_path)
            return process_path
        except Exception as e:
            print(f"failed to clean_path {path}")
            print(e)

    def _make_edge_key(self, start_node, end_node):
        assert start_node is not None, f'start node is None'
        assert end_node is not None, f'start node is None'
        return f'{start_node} -> {end_node}'

    def _check_node_type(self, clean_node_string:str):
        if clean_node_string.startswith('/sql'):
            return SQL
        return HDFS

    def log_io(self, input_paths:list=[], output_paths:list=[], script:str=None):
        '''log edge between multiple input paths, multiple output paths, and the executed script
        
        Args:
            scripts (list): script path, if None, use
            dag_name (str): Airflow DAG id
        '''
        try:
            if script is None:
                script = self._clean_path(str(os.path.realpath(__file__)))
            
            self._load_db()
            time_format = '%Y%m%d%H%M%S'
            now = datetime.now().strftime(time_format)

            clean_input_paths = [self._clean_path(str(path)) for path in input_paths]
            clean_output_paths = [self._clean_path(str(path)) for path in output_paths]

            if len(set(clean_input_paths).intersection(set(clean_output_paths))) == 0:
                for input_str in clean_input_paths:
                    input_key = self._make_edge_key(input_str, script)
                    start_node_type = self._check_node_type(input_str)
                    self._db[A][input_key] = {TIME: now, START_NODE: input_str, END_NODE: script, START_NODE_TYPE: start_node_type, END_NODE_TYPE: SCRIPT}

                for output_str in clean_output_paths:
                    output_key = self._make_edge_key(script, output_str)
                    end_node_type = self._check_node_type(output_str)
                    self._db[A][output_key] = {TIME: now, START_NODE: script, END_NODE: output_str, START_NODE_TYPE: SCRIPT, END_NODE_TYPE: end_node_type}

                self._persist_db()
            else:
                print(f'overlap paths between {input_paths} and {output_paths}')

        except Exception as e:
            print(f"failed to log edge between {input_paths}, {output_paths} and {script}")
            print(e)

    def log_dag(self, scripts:list, dag_name:str):
        '''log edge between multiple scripts and a DAG
        
        Args:
            scripts (list): list of scripts location
            dag_name (str): Airflow DAG id
        '''
        try:
            self._load_db()
            time_format = '%Y%m%d%H%M%S'
            now = datetime.now().strftime(time_format)

            for script in scripts:
                script_str = self._clean_path(str(script))
                key = self._make_edge_key(script_str, dag_name)
                self._db[B][key] = {TIME: now, START_NODE: script_str, END_NODE: dag_name}

            self._persist_db()

        except Exception as e:
            print(f"failed to log edge between {scripts} and {dag_name}")
            print(e)

    def _remove_edge(self, start_node, end_node):
        self._load_db()
        key = self._make_edge_key(self._clean_path(start_node), self._clean_path(end_node))
        if key in self._db[A].keys():
            del self._db[A][key]
            self._persist_db()
        else:
            print(f'node {key} does not exist in lineage database')

    def load_db_into_graph(self):
        '''load data lineage data into 2 networkX graph, and return them in list
        
        Returns:
            list of two networkX graph, first is graph paths-scripts, second is graph scripts-dags
        '''
        self._load_db()
        gA = nx.DiGraph()
        gB = nx.DiGraph()
        for _, pair in list(self._db[A].items()):
            gA.add_edge(pair[START_NODE], pair[END_NODE])

        for _, pair in list(self._db[B].items()):
            gB.add_edge(pair[START_NODE], pair[END_NODE])

        return gA, gB

    def trace_outputs(self, path:str, distance:int=None) -> dict:
        '''generate all output paths, scripts and dags that might be produced by `path`
        
        Args:
            path (str): OS path-like
            distance (int, optional): distance from path in lineage
            
        Returns:
            dict: dictionary hold 3 keys: 'scripts', 'paths' and 'dags' to contains output dependencies of said path
            each value is a dict, with key is script/path/dag, and value is length from source
        '''
        gA, gB = self.load_db_into_graph()
        clean_path = self._clean_path(path)
        try:
            desc_dict:dict = nx.shortest_path_length(gA, source=clean_path)
        except Exception as e:
            print(f'do not have node {path} in graph')
            return {SCRIPTS: None, PATHS: None, DAGS: None}

        desc_paths = {node:int(length/2) for node, length in desc_dict.items() if '.py' not in node and node!=clean_path}
        desc_scripts = {node:int((length+1)/2) for node, length in desc_dict.items() if '.py' in node}

        desc_dags = {}
        for script, length in desc_scripts.items():
            if script in list(gB.nodes()):
                dags = list(set(nx.descendants(gB, source=script)))
                for dag in dags:
                    if dag in desc_dags.keys():
                        desc_dags[dag] = min(length, desc_dags[dag])
                    else:
                        desc_dags[dag] = length
            else:
                print(f'script {script} not registered in DAG data')

        if distance is not None:
            distance = int(distance)
            assert distance > 0, 'distance must be positive'
            desc_paths = {k:v for k,v in desc_paths.items() if v==distance}
            desc_scripts = {k:v for k,v in desc_scripts.items() if v==distance}
            desc_dags = {k:v for k,v in desc_dags.items() if v==distance}

        return {SCRIPTS: desc_scripts, PATHS: desc_paths, DAGS: desc_dags}

    def trace_output_scripts(self, path:str) -> list:
            '''generate all scripts that might be produced by `path`
            
            Args:
                path (str): OS path-like
                
            Returns:
                dict of scripts absolute path, with key is script path, value is incremental length
            '''
            return self.trace_outputs(path=path)[SCRIPTS]

    def trace_output_paths(self, path:str) -> list:
        '''generate all paths that might be produced by `path`
        
        Args:
            path (str): OS path-like
            
        Returns:
            dict of paths, with key is data path, value is incremental length
        '''
        return self.trace_outputs(path=path)[PATHS]

    def trace_output_dags(self, path:str) -> list:
        return self.trace_outputs(path=path)[DAGS]

    def trace_inputs(self, path:str, distance:int=None) -> dict:
        '''generate all DAGs that might be impacted by `path`
        
        Args:
            path (str): OS path-like
            distance (int, optional): distance from path in lineage
            
        Returns:
            dict of dag ids, with key is dag ID, value is incremental length
            each value is a dict, with key is script/path/dag, and value is length from source
        '''
        gA, gB = self.load_db_into_graph()
        clean_path = self._clean_path(path)
        try:
            ancestor_dict:dict = nx.shortest_path_length(gA, target=clean_path)
        except Exception as e:
            print(f'do not have node {path} in graph')
            return {SCRIPTS: None, PATHS: None, DAGS: None}

        ancestor_paths = {node:int(length/2) for node, length in ancestor_dict.items() if '.py' not in node and node!=clean_path}
        ancestor_scripts = {node:int((length+1)/2) for node, length in ancestor_dict.items() if '.py' in node}

        ancenstor_dags = {}
        for script, length in ancestor_scripts.items():
            if script in list(gB.nodes()):
                dags = list(set(nx.descendants(gB, source=script)))
                for dag in dags:
                    if dag in ancenstor_dags.keys():
                        ancenstor_dags[dag] = min(length, ancenstor_dags[dag])
                    else:
                        ancenstor_dags[dag] = length
            else:
                print(f'script {script} not registered in DAG data')

        if distance is not None:
            distance = int(distance)
            assert distance > 0, 'distance must be positive'
            ancestor_paths = {k:v for k,v in ancestor_paths.items() if v==distance}
            ancestor_scripts = {k:v for k,v in ancestor_scripts.items() if v==distance}
            ancenstor_dags = {k:v for k,v in ancenstor_dags.items() if v==distance}

        return {SCRIPTS: ancestor_scripts, PATHS: ancestor_paths, DAGS: ancenstor_dags}

    def trace_input_scripts(self, path:str) -> dict:
        '''generate all inputs scripts that might be in the way to produce `path`
        
        Args:
            path (str): OS path-like
            
        Returns:
            dict of script absolute location, with key is script location, value is incremental length
        '''
        return self.trace_inputs(path=path)[SCRIPTS]

    def trace_input_paths(self, path:str) -> dict:
        '''generate all inputs paths that might be in the way to produce `path`
        
        Args:
            path (str): OS path-like
            
        Returns:
            dict of paths, with key is path, value is incremental length
        '''
        return self.trace_inputs(path=path)[PATHS]

    def trace_input_dags(self, path:str) -> dict:
        '''generate all inputs dags that are in the way to produce `path`
        
        Args:
            path (str): OS path-like
            
        Returns:
            dict of dags ID, with key is dag ID, value is incremental length
        '''
        return self.trace_inputs(path=path)[DAGS]

    def remove_log(self, node):
        clean_node = self._clean_path(node)
        self.engine.execute(f"DELETE FROM lineage_path_script where end_node = '{clean_node}' OR start_node = '{clean_node}'")
        print(f'remove all edges begin or end with {clean_node}')