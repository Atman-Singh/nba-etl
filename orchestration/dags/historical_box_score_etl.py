from airflow.sdk import DAG, Param
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

with DAG (
    dag_id="historical_box_score_etl",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args = {
    "retries": 2
    },
    params = {
        "start_date": Param(type="string", pattern=r"^\d{8}$"),
        "end_date": Param(type="string", pattern=r"^\d{8}$")
    }
) as dag:

    docker_url="unix:///var/run/docker.sock",

    extract = DockerOperator(
        task_id="extract_box_scores",
        image="nba-extract:1.0",
        command=["--start-date", "{{ params.start_date }}", "--end-date", "{{ params.end_date }}"],
        docker_url=docker_url,
        mount_tmp_dir=False,
        auto_remove="success",
        environment={
            "AWS_PROFILE": "nba-pipeline",
            "AWS_DEFAULT_REGION": "us-east-1",
            "S3_BUCKET": "nba-data-846252102365-us-east-1-an",
            "DATE_FORMAT": "%Y%m%d"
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

    transform = DockerOperator(
        task_id="transform_box_scores",
        image="nba-transform:1.0",
        port_bindings={
            4040: ("127.0.0.1", 4040)
        },
        command=["--start-date", "{{ params.start_date }}", "--end-date", "{{ params.end_date }}"],
        docker_url=docker_url,
        mount_tmp_dir=False,
        auto_remove="success",
        environment={
            "AWS_PROFILE": "nba-pipeline",
            "AWS_DEFAULT_REGION": "us-east-1",
            "S3_BUCKET": "nba-data-846252102365-us-east-1-an",
            "DATE_FORMAT": "%Y%m%d",
            "DATE_FORMAT_SPARK": "yyyy-MM-dd'T'HH:mmX"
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

    load = DockerOperator(
        task_id="load_box_scores",
        image="nba-load:1.0",
        command=["--start-date", "{{ params.start_date }}", "--end-date", "{{ params.end_date }}"],
        docker_url=docker_url,
        mount_tmp_dir=False,
        auto_remove="success",
        # network_mode="nba-network",
        environment={
            "AWS_PROFILE": "nba-pipeline",
            "AWS_DEFAULT_REGION": "us-east-1",
            "S3_BUCKET": "nba-data-846252102365-us-east-1-an",
            "DATE_FORMAT": "%Y%m%d",
            "BATCH_SIZE": "100",
            "DB_HOST": "{{ conn.nba_rds.host }}",
            "DB_PORT": "{{ conn.nba_rds.port }}",
            "DB_NAME": "{{ conn.nba_rds.schema }}",
            "DB_USER": "{{ conn.nba_rds.login }}",
            "DB_PASSWORD": "{{ conn.nba_rds.password }}"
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

    extract >> transform >> load