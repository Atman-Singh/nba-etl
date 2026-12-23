from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG, Param
from docker.types import Mount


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
date_range_command = [
    "--players",
    "--start-date", "{{ params.start_date }}",
    "--end-date", "{{ params.end_date }}",
]

with DAG(
    dag_id="historical_player_etl",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2},
    params={
        "start_date": Param(type="string", pattern=r"^\d{8}$"),
        "end_date": Param(type="string", pattern=r"^\d{8}$"),
    },
) as dag:
    extract = DockerOperator(
        task_id="extract_players",
        image="nba-extract:1.0",
        command=date_range_command.copy(),
        docker_url="unix:///var/run/docker.sock",
        mount_tmp_dir=False,
        auto_remove="success",
        environment=aws_environment,
        mounts=aws_mounts,
    )

    load = DockerOperator(
        task_id="load_players",
        image="nba-load:1.0",
        command=date_range_command.copy(),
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
