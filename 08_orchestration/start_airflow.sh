#!/bin/bash
# start_airflow.sh
# Starts Airflow 3 on the EMR primary node for faers_pipeline_dag.py.
# Run it as the hadoop user, with the scripts and the DAG already in ~/faers:
#   bash start_airflow.sh
# Then on the laptop: ssh -L 8086:localhost:8085 <primary node> and open http://localhost:8086

# install Airflow the first time (same as the course lab, Hadoop IV)
if ! command -v airflow > /dev/null; then
    pip3 install --user --upgrade python-dateutil
    pip3 install --user apache-airflow
    echo 'export PATH=$PATH:/home/hadoop/.local/bin' >> ~/.bashrc
fi
export PATH=$PATH:/home/hadoop/.local/bin

# temp folder used by download_faers.py
sudo mkdir -p /mnt/tmp/faers
sudo chown hadoop /mnt/tmp/faers

# Airflow reads DAGs from ~/airflow/dags
mkdir -p ~/airflow/dags
cp ~/faers/faers_pipeline_dag.py ~/airflow/dags/

export AIRFLOW__CORE__LOAD_EXAMPLES=False
# no login page; the UI is only reachable through the SSH tunnel
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True

# EMR already uses 8080, so Airflow runs on 8085 and the tasks report there
export AIRFLOW__API__PORT=8085
export AIRFLOW__API__BASE_URL=http://localhost:8085
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://localhost:8085/execution/

# the PyJWT version from pip rejects tokens without an issuer
export AIRFLOW__API_AUTH__JWT_ISSUER=airflow

# build_silver runs about 16 min; with the default 10 min token Airflow started a second copy
export AIRFLOW__EXECUTION_API__JWT_EXPIRATION_TIME=7200
export AIRFLOW__SCHEDULER__TASK_INSTANCE_HEARTBEAT_TIMEOUT=1800

# run in the background so it keeps going if the SSH session drops
nohup airflow standalone > ~/airflow_standalone.log 2>&1 &
echo "[INFO] Airflow is starting. Wait about a minute, then open the UI. Log: ~/airflow_standalone.log"
