# docker/airflow/dags/lakehouse_etl.py

import os
import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

# Host project dir + network (override via .env if you like)
PROJECT_DIR = os.environ.get("PROJECT_DIR", "/Users/tareeshmuluguru/Developer/nyc-demand-lakehouse")
DOCKER_NETWORK = os.environ.get("DOCKER_NETWORK", "docker_default")

with DAG(
    dag_id="lakehouse_etl",
    start_date=pendulum.datetime(2025, 9, 1, tz="UTC"),  # single start_date
    schedule="0 3 * * *",                                # daily at 03:00 UTC
    catchup=False,
    tags=["lakehouse", "nyc"],
) as dag:

    # 1) Bronze ingest (runs inside Airflow container)
    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command="python /opt/pipelines/python/ingest_tlc.py",
        env={
            "S3_BUCKET": "nyc-lakehouse",
            "AWS_ACCESS_KEY_ID": "minio",
            "AWS_SECRET_ACCESS_KEY": "minio123",
            "S3_ENDPOINT_URL": "http://minio:9000",
            "RUN_DATE": "{{ ds }}",
        },
    )

    # Shared pipelines mount for Spark containers
    pipelines_mount = Mount(
        source=os.path.join(PROJECT_DIR, "pipelines"),
        target="/opt/pipelines",
        type="bind",
        read_only=True,
    )

    # 2) Silver transform (runs as short-lived Spark container)
    silver_transform = DockerOperator(
        task_id="silver_transform",
        image="apache/spark:3.5.1-python3",
        command=[
            "/bin/bash", "-lc",
            " ".join([
                "/opt/spark/bin/spark-submit",
                "--master local[*]",
                "--conf spark.driver.extraJavaOptions='-Duser.home=/tmp -Divy.home=/tmp/.ivy2 -Duser.name=root'",
                "--conf spark.executor.extraJavaOptions='-Duser.home=/tmp -Divy.home=/tmp/.ivy2 -Duser.name=root'",

                # MinIO S3A
                "--conf spark.hadoop.fs.s3a.endpoint=http://minio:9000",
                "--conf spark.hadoop.fs.s3a.path.style.access=true",
                "--conf spark.hadoop.fs.s3a.access.key=minio",
                "--conf spark.hadoop.fs.s3a.secret.key=minio123",

                # Make variables visible to driver & executors
                "--conf spark.driverEnv.S3_ENDPOINT_URL=http://minio:9000",
                "--conf spark.executorEnv.S3_ENDPOINT_URL=http://minio:9000",
                "--conf spark.driverEnv.S3_BUCKET=nyc-lakehouse",
                "--conf spark.executorEnv.S3_BUCKET=nyc-lakehouse",
                "--conf spark.driverEnv.AWS_ACCESS_KEY_ID=minio",
                "--conf spark.executorEnv.AWS_ACCESS_KEY_ID=minio",
                "--conf spark.driverEnv.AWS_SECRET_ACCESS_KEY=minio123",
                "--conf spark.executorEnv.AWS_SECRET_ACCESS_KEY=minio123",

                # Partition date (Airflow templated)
                "--conf spark.driverEnv.RUN_DATE={{ ds }}",
                "--conf spark.executorEnv.RUN_DATE={{ ds }}",

                # **Dependency match that works with Spark 3.5.1**
                "--packages org.apache.hadoop:hadoop-aws:3.3.4",

                # Your script
                "/opt/pipelines/spark/bronze_to_silver.py",
            ])
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode=DOCKER_NETWORK,
        user="0",
        # >>> TINY EDIT lives here (added PYSPARK_PYTHON) <<<
        environment={"HOME": "/tmp", "PYSPARK_PYTHON": "python3"},
        auto_remove=True,
        mount_tmp_dir=False,
        mounts=[pipelines_mount],
    )

    # 3) Gold aggregation (same pattern)
    gold_aggregate = DockerOperator(
        task_id="gold_daily_metrics",
        image="apache/spark:3.5.1-python3",
        command=[
            "/bin/bash", "-lc",
            " ".join([
                "/opt/spark/bin/spark-submit",
                "--master local[*]",
                "--conf spark.driver.extraJavaOptions='-Duser.home=/tmp -Divy.home=/tmp/.ivy2 -Duser.name=root'",
                "--conf spark.executor.extraJavaOptions='-Duser.home=/tmp -Divy.home=/tmp/.ivy2 -Duser.name=root'",

                "--conf spark.hadoop.fs.s3a.endpoint=http://minio:9000",
                "--conf spark.hadoop.fs.s3a.path.style.access=true",
                "--conf spark.hadoop.fs.s3a.access.key=minio",
                "--conf spark.hadoop.fs.s3a.secret.key=minio123",

                "--conf spark.driverEnv.S3_ENDPOINT_URL=http://minio:9000",
                "--conf spark.executorEnv.S3_ENDPOINT_URL=http://minio:9000",
                "--conf spark.driverEnv.S3_BUCKET=nyc-lakehouse",
                "--conf spark.executorEnv.S3_BUCKET=nyc-lakehouse",
                "--conf spark.driverEnv.AWS_ACCESS_KEY_ID=minio",
                "--conf spark.executorEnv.AWS_ACCESS_KEY_ID=minio",
                "--conf spark.driverEnv.AWS_SECRET_ACCESS_KEY=minio123",
                "--conf spark.executorEnv.AWS_SECRET_ACCESS_KEY=minio123",

                "--conf spark.driverEnv.RUN_DATE={{ ds }}",
                "--conf spark.executorEnv.RUN_DATE={{ ds }}",

                "--packages org.apache.hadoop:hadoop-aws:3.3.4",
                "/opt/pipelines/spark/silver_to_gold.py",
            ])
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode=DOCKER_NETWORK,
        user="0",
        # >>> TINY EDIT lives here too (added PYSPARK_PYTHON) <<<
        environment={"HOME": "/tmp", "PYSPARK_PYTHON": "python3"},
        auto_remove=True,
        mount_tmp_dir=False,
        mounts=[pipelines_mount],
    )

    # 4) Quality checks (runs inside Airflow container)
    quality_checks = BashOperator(
        task_id="quality_checks",
        bash_command="python /opt/pipelines/python/quality_checks.py",
        env={
            "S3_BUCKET": "nyc-lakehouse",
            "AWS_ACCESS_KEY_ID": "minio",
            "AWS_SECRET_ACCESS_KEY": "minio123",
            "S3_ENDPOINT_URL": "http://minio:9000",
        },
    )

    ingest_bronze >> silver_transform >> gold_aggregate >> quality_checks
