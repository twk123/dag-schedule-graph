FROM node:16-alpine as ui-assets-builder

WORKDIR /opt/dag-schedule-graph

COPY ./package.json ./
COPY ./package-lock.json ./
RUN npm install
COPY ./ ./
RUN npm run build:production

FROM apache/airflow:3.1.7-python3.11

WORKDIR /opt/dag-schedule-graph

COPY --chown=airflow:0 ./ ./
COPY --chown=airflow:0 --from=ui-assets-builder /opt/dag-schedule-graph/dag_schedule_graph/static/dist ./dag_schedule_graph/static/dist
RUN pip install .

ENTRYPOINT ["./scripts/docker/airflow-entrypoint.sh"]
