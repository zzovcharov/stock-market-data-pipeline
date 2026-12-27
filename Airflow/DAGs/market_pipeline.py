from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator


@dag(start_date=None, schedule=None, catchup=False)
def market_pipeline():
    load_bars = BashOperator(
        task_id="load_bars",
        bash_command="python /opt/airflow/project/src/load.py",
    )
    load_quotes = BashOperator(
        task_id="load_quotes",
        bash_command="python /opt/airflow/project/src/load_quotes.py",
    )
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/project/market_dbt && dbt run --profiles-dir .",
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/airflow/project/market_dbt && dbt test --profiles-dir .",
    )

    load_bars >> load_quotes >> dbt_run >> dbt_test


market_pipeline()