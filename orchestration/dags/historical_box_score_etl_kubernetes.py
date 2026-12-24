from airflow.sdk import DAG, Param
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s
from airflow.providers.cncf.kubernetes.secret import Secret

with DAG (
    dag_id="historical_box_score_etl_kubernetes",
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

    COMMON_ENV = {
        "AWS_DEFAULT_REGION": "us-east-1",
        "S3_BUCKET": "nba-data-846252102365-us-east-1-an",
        "DATE_FORMAT": "%Y%m%d"
    }

    ARGUMENTS = ["--start-date", "{{ params.start_date }}", "--end-date", "{{ params.end_date }}"]

    COMMON_CONFIG = {
        "namespace": "airflow",
        "in_cluster": True,
        "service_account_name": "nba-pipeline",
        "image_pull_policy": "Always",
        "get_logs": True,
        "on_finish_action": "delete_pod",
        "arguments": ARGUMENTS
    }

    extract = KubernetesPodOperator(
        task_id="extract_box_scores",
        name="nba-extract-box-scores",
        image="846252102365.dkr.ecr.us-east-1.amazonaws.com/nba-extract:1.0",
        env_vars={
            **COMMON_ENV
        },
        **COMMON_CONFIG
    )

    transform = KubernetesPodOperator(
        task_id="transform_box_scores",
        name="nba-transform-box-scores",
        image="846252102365.dkr.ecr.us-east-1.amazonaws.com/nba-transform:1.0",
        env_vars={
            **COMMON_ENV,
            "DATE_FORMAT_SPARK": "yyyy-MM-dd'T'HH:mmX"
        },
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu":"1",
                      "memory":"3Gi"},
            limits={"cpu":"2",
                    "memory":"5Gi"}
        ),
        **COMMON_CONFIG
    )

    load = KubernetesPodOperator(
        task_id="load_box_scores",
        name="load-box-scores",
        image="846252102365.dkr.ecr.us-east-1.amazonaws.com/nba-load:1.0",
        env_vars={
            **COMMON_ENV,
            "BATCH_SIZE": "100"
        },
        secrets=[
            Secret("env",None,"nba-rds")
        ],
        **COMMON_CONFIG
    )

    extract >> transform >> load