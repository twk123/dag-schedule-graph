import json
import traceback
from pathlib import Path

import pendulum
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from dag_schedule_graph.log import logger
from dag_schedule_graph.dag_schedule import get_dag_schedules, timestamp_ms

app = FastAPI()

PLUGIN_DIR = Path(__file__).resolve().parent
TEMPLATE_PATH = PLUGIN_DIR / 'templates' / 'dag_schedule_graph' / 'index.html'
STATIC_DIR = PLUGIN_DIR / 'static'

if STATIC_DIR.exists():
    app.mount('/static', StaticFiles(directory=str(STATIC_DIR)), name='dag_schedule_graph_static')
else:
    logger.warning(f'Static directory not found: {STATIC_DIR}')


@app.get('/', response_class=HTMLResponse)
async def dag_schedule_graph_view():
    try:
        utc = pendulum.timezone('UTC')
        from_dttm = pendulum.today(tz=utc)
        to_dttm = from_dttm.add(days=1)
        logger.info(f'Getting DAG schedules - from: {from_dttm} and to: {to_dttm}')
        dag_schedules = get_dag_schedules(from_dttm, to_dttm)

        from_ts = int(timestamp_ms(from_dttm))
        to_ts = int(timestamp_ms(to_dttm))

        template = TEMPLATE_PATH.read_text()
        html = template.replace('{{ from_timestamp }}', str(from_ts))
        html = html.replace('{{ to_timestamp }}', str(to_ts))
        html = html.replace('{{ dag_schedules }}', json.dumps(dag_schedules))

        return HTMLResponse(content=html)
    except Exception as e:
        logger.error(f'Error rendering DAG schedule graph: {e}')
        logger.error(traceback.format_exc())
        return HTMLResponse(
            content='<h1>DAG Schedule Graph - Error</h1><p>Check Airflow logs for details.</p>',
            status_code=500)
