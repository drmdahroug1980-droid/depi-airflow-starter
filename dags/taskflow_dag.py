"""DEPI TaskFlow DAG: extract, transform, and load."""

import json
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="taskflow_dag",
    description="DEPI TaskFlow Assignment",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "mahmoud",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["depi", "taskflow"],
)
def taskflow_pipeline():

    @task()
    def extract() -> dict[str, float]:
        data = '{"1001": 301.27, "1002": 433.21, "1003": 502.22}'
        return json.loads(data)

    @task(multiple_outputs=True)
    def transform(order_data: dict[str, float]) -> dict[str, float]:
        return {
            "total_order_value": sum(order_data.values())
        }

    @task()
    def load(total_order_value: float) -> None:
        print(f"Total order value is: {total_order_value:.2f}")

    orders = extract()
    summary = transform(orders)
    load(summary["total_order_value"])


taskflow_dag = taskflow_pipeline()