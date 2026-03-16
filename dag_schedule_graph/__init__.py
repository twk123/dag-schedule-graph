from airflow.plugins_manager import AirflowPlugin

from dag_schedule_graph.dag_schedule_graph_view import app as dag_schedule_graph_app
from dag_schedule_graph.log import logger

logger.info('Loading dag-schedule-graph plugin')


class DAGScheduleGraphPlugin(AirflowPlugin):
    name = 'dag_schedule_graph'
    fastapi_apps = [{
        'app': dag_schedule_graph_app,
        'url_prefix': '/dag-schedule-graph',
        'name': 'DAG Schedule Graph',
    }]
