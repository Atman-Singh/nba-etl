from airflow.sdk import DAG
from airflow.providers.docker.operators.docker import DockerOperator
import pendulum
from datetime import timedelta
from docker.types import Mount

with DAG (
    dag_id="daily_box_score_etl",
    start_date=pendulum.datetime(2026, 12, 18),
    schedule="0 6 * * *",
    catchup=False,
    default_args = {
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15)
}
) as dag:

    extract = DockerOperator(
        task_id="extract_box_scores",
        image="nba-extract:1.0",
        command=["--start-date", 
                 "{{ data_interval_end.in_timezone('America/New_York').subtract(days=1).strftime('%Y%m%d') }}"
                 ],
        docker_url="unix:///var/run/docker.sock",
        mount_tmp_dir=False,
        environment={
            "AWS_PROFILE": "nba-pipeline",
            "AWS_DEFAULT_REGION": "us-east-1",
            "S3_BUCKET": "nba-data-846252102365-us-east-1-an",
            "DATE_FORMAT": "%Y%m%d",
        },
        mounts=[
            Mount(
                source="C:/Users/atman/.aws",
                target="/root/.aws",
                type="bind",
                read_only=True
            )
        ]
         
    )

    extract