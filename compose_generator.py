import json
import os
import platform
import yaml


def _create_starter_notebook(workspace_dir: str) -> None:
    """Membuat notebook uji otomatis jika belum ada di folder notebooks."""
    nb_path = os.path.join(workspace_dir, "01_Test_Spark_dan_Kafka.ipynb")
    if os.path.exists(nb_path):
        return

    notebook = {
        "cells": [
            {
                "cell_type": "markdown",
                "metadata": {},
                "source": [
                    "# Uji Koneksi Cluster Spark & Kafka\n",
                    "Notebook ini dibuat otomatis oleh **BigData Cluster Launcher**. Jalankan sel di bawah untuk memverifikasi koneksi ke seluruh Worker dan Kafka."
                ],
            },
            {
                "cell_type": "code",
                "execution_count": None,
                "metadata": {},
                "outputs": [],
                "source": [
                    "import os\n",
                    "from pyspark.sql import SparkSession\n",
                    "\n",
                    "master_url = os.environ.get('SPARK_MASTER', 'spark://localhost:7077')\n",
                    "driver_host = os.environ.get('SPARK_DRIVER_HOST', 'localhost')\n",
                    "kafka_bootstrap = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')\n",
                    "\n",
                    "spark = (\n",
                    "    SparkSession.builder\n",
                    "    .appName('ClusterQuickstartTest')\n",
                    "    .master(master_url)\n",
                    "    .config('spark.driver.host', driver_host)\n",
                    "    .config('spark.driver.bindAddress', '0.0.0.0')\n",
                    "    .config('spark.driver.port', '7001')\n",
                    "    .config('spark.blockManager.port', '7002')\n",
                    "    .getOrCreate()\n",
                    ")\n",
                    "\n",
                    "print('Terhubung ke Spark Master :', spark.sparkContext.master)\n",
                    "print('Kafka Bootstrap Servers   :', kafka_bootstrap)\n",
                    "print('Total Parallelism (Cores) :', spark.sparkContext.defaultParallelism)\n",
                    "\n",
                    "# Uji komputasi terdistribusi sederhana\n",
                    "total = spark.sparkContext.parallelize(range(1, 10001), 4).sum()\n",
                    "print('Hasil Penjumlahan 1..10000:', total)\n",
                ],
            },
            {
                "cell_type": "code",
                "execution_count": None,
                "metadata": {},
                "outputs": [],
                "source": [
                    "# Cek koneksi TCP ke broker Kafka\n",
                    "import socket\n",
                    "host, port = kafka_bootstrap.split(':')\n",
                    "with socket.create_connection((host, int(port)), timeout=3):\n",
                    "    print(f'Koneksi ke Kafka ({kafka_bootstrap}) BERHASIL!')\n",
                ],
            },
        ],
        "metadata": {
            "kernelspec": {
                "display_name": "Python 3 (ipykernel)",
                "language": "python",
                "name": "python3",
            },
            "language_info": {"name": "python"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }

    with open(nb_path, "w", encoding="utf-8") as f:
        json.dump(notebook, f, indent=2)


def generate_compose_file(
    role: str,
    local_ip: str,
    master_ip: str = "",
    jupyter_token: str = "bigdata123",
    worker_cores: str = "2",
    worker_memory: str = "2g",
    output_dir: str = ".",
) -> str:
    """
    Menghasilkan file docker-compose.yml sesuai role:
    - 'Standalone': Spark Master + Spark Worker + Kafka (KRaft) + JupyterLab (1 mesin)
    - 'Master'    : Spark Master + Kafka (KRaft) + JupyterLab (terbuka ke LAN untuk semua Worker)
    - 'Worker'    : Spark Worker yang terhubung ke IP Master
    """
    is_linux = platform.system() == "Linux"
    # Di Linux (Fedora), mode Master/Worker memakai host network agar komunikasi Spark antar-mesin tanpa kendala NAT
    use_host_network = is_linux and role in ("Master", "Worker")
    services: dict = {}

    # 1. LAYANAN MASTER & STANDALONE
    if role in ("Standalone", "Master"):
        spark_master_url = "spark://spark-master:7077" if role == "Standalone" else f"spark://{local_ip}:7077"
        kafka_internal_url = "kafka:9092" if role == "Standalone" else f"{local_ip}:9092"
        driver_host = "jupyterlab" if role == "Standalone" else local_ip

        # --- Spark Master ---
        sm_service = {
            "image": "apache/spark:3.5.3",
            "container_name": "bd_spark_master",
            "command": (
                "/opt/spark/bin/spark-class org.apache.spark.deploy.master.Master "
                "--host 0.0.0.0 --port 7077 --webui-port 8080"
            ),
            "environment": [
                f"SPARK_PUBLIC_DNS={local_ip}",
                "SPARK_NO_DAEMONIZE=true",
            ],
            "restart": "unless-stopped",
        }
        if use_host_network:
            sm_service["network_mode"] = "host"
        else:
            sm_service["ports"] = ["7077:7077", "8080:8080"]
        services["spark-master"] = sm_service

        # --- Apache Kafka (KRaft Mode, tanpa Zookeeper) ---
        kafka_listeners = "PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093"
        kafka_advertised = f"PLAINTEXT://{local_ip}:9092" if role == "Master" else f"PLAINTEXT://kafka:9092"

        kafka_service = {
            "image": "apache/kafka:3.8.0",
            "container_name": "bd_kafka",
            "environment": [
                "KAFKA_NODE_ID=1",
                "KAFKA_PROCESS_ROLES=broker,controller",
                f"KAFKA_LISTENERS={kafka_listeners}",
                f"KAFKA_ADVERTISED_LISTENERS={kafka_advertised}",
                "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
                "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
                "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
                "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
                "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
            ],
            "restart": "unless-stopped",
        }
        if use_host_network:
            kafka_service["network_mode"] = "host"
        else:
            kafka_service["ports"] = ["9092:9092"]
        services["kafka"] = kafka_service

        # --- JupyterLab (Bisa diakses dari Master maupun seluruh Worker) ---
        workspace_dir = os.path.abspath(os.path.join(output_dir, "notebooks"))
        os.makedirs(workspace_dir, exist_ok=True)
        _create_starter_notebook(workspace_dir)

        # Suffix :Z penting untuk SELinux di Linux Fedora
        volume_mount = f"{workspace_dir}:/home/jovyan/work:Z" if is_linux else f"{workspace_dir}:/home/jovyan/work"

        jupyter_service = {
            "image": "quay.io/jupyter/pyspark-notebook:spark-3.5.3",
            "container_name": "bd_jupyterlab",
            "command": (
                "start-notebook.py "
                "--ServerApp.ip=0.0.0.0 "
                "--ServerApp.port=8888 "
                f"--ServerApp.token='{jupyter_token}' "
                "--ServerApp.allow_origin='*' "
                "--ServerApp.allow_remote_access=True"
            ),
            "environment": [
                f"SPARK_MASTER={spark_master_url}",
                f"SPARK_DRIVER_HOST={driver_host}",
                f"KAFKA_BOOTSTRAP_SERVERS={kafka_internal_url}",
                "JUPYTER_ENABLE_LAB=yes",
            ],
            "volumes": [volume_mount],
            "depends_on": ["spark-master", "kafka"],
            "restart": "unless-stopped",
        }
        if use_host_network:
            jupyter_service["network_mode"] = "host"
        else:
            jupyter_service["ports"] = [
                "8888:8888",
                "4040:4040",
                "7001:7001",
                "7002:7002",
            ]
        services["jupyterlab"] = jupyter_service

    # 2. LAYANAN WORKER & STANDALONE
    if role in ("Standalone", "Worker"):
        target_master = "spark://spark-master:7077" if role == "Standalone" else f"spark://{master_ip}:7077"

        worker_service = {
            "image": "apache/spark:3.5.3",
            "container_name": "bd_spark_worker",
            "command": (
                f"/opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker "
                f"{target_master} --webui-port 8081 --port 7078"
            ),
            "environment": [
                f"SPARK_PUBLIC_DNS={local_ip}",
                f"SPARK_WORKER_CORES={worker_cores}",
                f"SPARK_WORKER_MEMORY={worker_memory}",
                "SPARK_NO_DAEMONIZE=true",
            ],
            "restart": "unless-stopped",
        }
        if role == "Standalone":
            worker_service["depends_on"] = ["spark-master"]

        if use_host_network:
            worker_service["network_mode"] = "host"
        else:
            worker_service["ports"] = ["8081:8081", "7078:7078"]
        services["spark-worker"] = worker_service

    compose_data = {
        "name": "bigdata_cluster",
        "services": services,
    }

    compose_path = os.path.join(output_dir, "docker-compose.yml")
    with open(compose_path, "w", encoding="utf-8") as f:
        yaml.dump(compose_data, f, sort_keys=False)

    return compose_path