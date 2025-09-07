from datetime import datetime,timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'hao',
    'retries': 5,
    'retry_delay': timedelta(minutes=5)
}

def print_sklearn():
    import sklearn
    print(f"scikit-learn with version {sklearn.__version__}")

def print_matplotlib():
    import matplotlib
    print(f"matplotlib with version {matplotlib.__version__}")
with DAG(
    dag_id = 'dag_with_python_dependencies',
    default_args = default_args,
    description = 'This is our first dag that we write',
    start_date = datetime(2025,9,2),
    schedule_interval = '@daily'
 ) as dag:
    get_sklearn = PythonOperator(
        task_id = 'get_sklearn',
        python_callable= print_sklearn
    )
    get_matplotlib = PythonOperator(
        task_id = 'get_matplotlib',
        python_callable= print_matplotlib
    )
    get_sklearn >> get_matplotlib