from datetime import datetime

from airflow.sdk import dag, task


@dag(start_date=datetime(2026, 12, 1), schedule=None, catchup=False)
def hello_dag():
    @task
    def say_hello():
        print("Hello from Airflow")

    say_hello()


hello_dag()