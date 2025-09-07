
from datetime import timedelta, datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner' : 'hao',
    'retries' : 5,
    'retry_delay': timedelta(minutes =5 )
}

def greet(ti):
    first_name = ti.xcom_pull(task_ids = 'get_name',key = 'first_name')
    last_name = ti.xcom_pull(task_ids = 'get_name',key = 'last_name')
    name = f"{first_name} {last_name}"
    age = ti.xcom_pull(task_ids = 'get_age',key = 'age')
    print(f"Hello world! My name is {name},"
    f"I am {age} years old")

def get_name(ti):
    ti.xcom_push(key = 'first_name',value = 'Hao')
    ti.xcom_push(key = 'last_name',value = 'Tang') 

def get_age(ti):
    ti.xcom_push(key = 'age',value = 19)


with DAG(
    default_args = default_args,
    dag_id = 'our_dag_with_python_operator1',
    description = 'Our first dag with python ', 
    start_date = datetime(2025,8,23),
    schedule_interval = '@daily'
) as dag:
    task1 = PythonOperator(
    task_id  = 'greet',
    python_callable = greet
    # op_kwargs = {'age':22}
)
    task2 = PythonOperator(
         task_id = 'get_name',
         python_callable = get_name
    )
    task3 = PythonOperator(
         task_id = 'get_age',
         python_callable = get_age
    )

[task2, task3] >> task1