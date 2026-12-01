
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

from pipeline import extract, transform, quality_checks, load

# ---- Task functions (ஒவ்வொண்ணும் தனி task) ----
def task_extract(**ctx):
    a, p, r = extract()
    a.to_pickle("/tmp/a.pkl"); p.to_pickle("/tmp/p.pkl"); r.to_pickle("/tmp/r.pkl")

def task_transform(**ctx):
    import pandas as pd
    a, p, r = (pd.read_pickle(f"/tmp/{x}.pkl") for x in "apr")
    a, p, r = transform(a, p, r)
    a.to_pickle("/tmp/a2.pkl"); p.to_pickle("/tmp/p2.pkl"); r.to_pickle("/tmp/r2.pkl")

def task_quality(**ctx):
    import pandas as pd
    a, p, r = (pd.read_pickle(f"/tmp/{x}2.pkl") for x in "apr")
    quality_checks(a, p, r)

def task_load(**ctx):
    import pandas as pd
    a, p, r = (pd.read_pickle(f"/tmp/{x}2.pkl") for x in "apr")
    load(a, p, r)

# ---- DAG definition ----
default_args = {
    "owner": "data-engineer",
    "retries": 2,                          # fail ஆனா 2 தடவை retry
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="airline_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule="@daily",                     # தினமும் ஓடும்
    catchup=True,                          # BACKFILL: start_date-ல இருந்து விடுபட்ட நாட்களை ஓட்டும்
    max_active_runs=1,
) as dag:

    t1 = PythonOperator(task_id="extract", python_callable=task_extract)
    t2 = PythonOperator(task_id="transform", python_callable=task_transform)
    t3 = PythonOperator(task_id="quality_checks", python_callable=task_quality)
    t4 = PythonOperator(task_id="load", python_callable=task_load)

    # வரிசை: extract -> transform -> quality -> load
    t1 >> t2 >> t3 >> t4
