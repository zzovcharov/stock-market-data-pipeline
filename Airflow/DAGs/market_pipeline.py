import pendulum
from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator


@dag(
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule="0 22 * * 1-5",
    catchup=False,
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=5)},
)
def market_pipeline():
    backfill = BashOperator(
        task_id="backfill_bars",
        bash_command="cd /opt/airflow/project && python -m src.backfill",
    )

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

    backfill >> load_bars >> load_quotes >> dbt_run >> dbt_test


market_pipeline()