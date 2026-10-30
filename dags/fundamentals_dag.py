"""DEPI Fundamentals DAG, adapted from the Apache Airflow tutorial."""

from datetime import timedelta
from textwrap import dedent

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    dag_id="fundamentals_dag",
    description="DEPI Airflow Fundamentals Assignment",
    default_args={
        "owner": "mahmoud",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=timedelta(days=1),
    catchup=False,
    tags=["depi", "fundamentals"],
) as fundamentals_dag:

    print_date = BashOperator(
        task_id="print_date",
        bash_command="date",
    )

    sleep = BashOperator(
        task_id="sleep",
        bash_command="sleep 5",
        retries=3,
    )

    templated = BashOperator(
        task_id="templated",
        bash_command=dedent(
            """
            {% set run_date = ds if ds is defined else dag_run.run_after.strftime("%Y-%m-%d") %}
            {% for i in range(5) %}
                echo "Run date: {{ run_date }}"
                echo "Seven days later: {{ macros.ds_add(run_date, 7) }}"
            {% endfor %}
            """
        ),
    )

    print_date >> [sleep, templated]