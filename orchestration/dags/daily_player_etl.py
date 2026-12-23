from airflow.sdk import DAG
from airflow.providers.docker.operators.docker import DockerOperator
import pendulum
from datetime import timedelta
from docker.types import Mount

today = "{{ data_interval_end.in_timezone('America/New_York').strftime('%Y%m%d') }}"
aws_environment = {
    "AWS_PROFILE": "nba-pipeline",
    "AWS_DEFAULT_REGION": "us-east-1",
    "S3_BUCKET": "nba-data-846252102365-us-east-1-an",
    "DATE_FORMAT": "%Y%m%d",
}
aws_mounts = [
    Mount(
        source="C:/Users/atman/.aws",
        target="/root/.aws",
        type="bind",
        read_only=True,
    )
]

with DAG (
    dag_id="daily_player_etl",
    start_date=pendulum.datetime(2026, 12, 18),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    default_args = {
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15)
}
) as dag:

    extract = DockerOperator(
        task_id="extract_players",
        image="nba-extract:1.0",
        command=["--players", "--start-date", today],
        docker_url="unix:///var/run/docker.sock",
        mount_tmp_dir=False,
        auto_remove="success",
        environment=aws_environment,
        mounts=aws_mounts,
    )

    load = DockerOperator(
        task_id="load_players",
        image="nba-load:1.0",
        command=["--players", "--start-date", today],
        docker_url="unix:///var/run/docker.sock",
        mount_tmp_dir=False,
        auto_remove="success",
        environment={
            **aws_environment,
            "DB_HOST": "{{ conn.nba_rds.host }}",
            "DB_PORT": "{{ conn.nba_rds.port }}",
            "DB_NAME": "{{ conn.nba_rds.schema }}",
            "DB_USER": "{{ conn.nba_rds.login }}",
            "DB_PASSWORD": "{{ conn.nba_rds.password }}",
        },
        mounts=aws_mounts,
    )

    extract >> load
