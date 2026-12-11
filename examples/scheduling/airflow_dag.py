"""Optional Airflow 3 DAG. Install DuckBridge alongside the submitting task."""

from datetime import UTC, datetime
from subprocess import run

from airflow.sdk import dag, get_current_context, task


@dag(schedule="@daily", start_date=datetime(2025, 1, 1, tzinfo=UTC), catchup=False)
def duckbridge_synthetic_upstream():
    @task
    def synthetic_extract() -> str:
        return "synthetic extract complete"

    @task
    def synthetic_quality(message: str) -> None:
        assert message == "synthetic extract complete"

    @task(trigger_rule="all_success", retries=2)
    def submit_duckbridge() -> None:
        context = get_current_context()
        correlation = f"{context['dag'].dag_id}:{context['run_id']}"
        common = ["duckbridge", "metadata"]
        run(
            [
                *common,
                "event",
                "--pipeline",
                "synthetic",
                "--dependency",
                "airflow_upstream",
                "--event-id",
                correlation,
                "--correlation",
                correlation,
                "--outcome",
                "success",
            ],
            check=True,
            timeout=30,
        )
        run(
            [
                *common,
                "submit",
                "--pipeline",
                "synthetic",
                "--request-key",
                correlation,
                "--correlation",
                correlation,
            ],
            check=True,
            timeout=30,
        )

    extracted = synthetic_extract()
    quality = synthetic_quality(extracted)
    [extracted, quality] >> submit_duckbridge()


pipeline = duckbridge_synthetic_upstream()
