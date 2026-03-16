# DAG Schedule Graph

Airflow plugin for visualising DAG schedules within 24 hour window of a day.

![Airflow dag-schedule-graph plugin screenshot](./images/screenshot-1.png)

Each bubble indicates the number of DAGs that will run at that instant. Bubble radius is relative to the DAG count.

**Requires Apache Airflow 3.1 or higher.**

## Install

```shell
pip install dag-schedule-graph
```

## Trying it out using Docker

```shell
# Start the services
docker-compose up

# Access the webserver
open http://localhost:8082/dag-schedule-graph/

# Cleanup containers, networks and volumes
docker-compose down -v
```

## Development

```shell
# Create virtual environment using conda
conda create -n dag-schedule-graph python=3.11

# Activate the environment
conda activate dag-schedule-graph

# Load environment variables
source .env

# Create Postgres database and user
createuser airflow
createdb -O airflow airflow

# Install plugin and all dependencies
pip install -e '.[dev]'

# Running tests
pytest tests

# Initialize Airflow
airflow db migrate

# Create Airflow user
airflow users create -u admin -e admin@gmail.com -p admin -f admin -l admin -r Admin

# Build static assets
npm run build

# Start Airflow Webserver
airflow webserver

# Access webserver
open http://localhost:8080/dag-schedule-graph/
```
