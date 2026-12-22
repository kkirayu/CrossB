import json
import os
import platform
import re
import shutil
import subprocess
import tarfile
import zipfile
from pathlib import Path
from typing import Callable
import requests


KAFKA_VERSION = "3.8.0"
KAFKA_SCALA = "2.13"
KAFKA_URL = f"https://archive.apache.org/dist/kafka/{KAFKA_VERSION}/kafka_{KAFKA_SCALA}-{KAFKA_VERSION}.tgz"

WINUTILS_URLS = {
    "winutils.exe": "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/winutils.exe",
    "hadoop.dll": "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/hadoop.dll",
}


def get_subprocess_kwargs() -> dict:
    if os.name == "nt":
        return {"creationflags": subprocess.CREATE_NO_WINDOW}
    return {}


def get_spark_home() -> str | None:
    """Mengambil path SPARK_HOME langsung dari paket PySpark yang terinstal."""
    try:
        import pyspark

        spark_dir = Path(pyspark.__file__).resolve().parent
        if (spark_dir / "jars").is_dir():
            return str(spark_dir)
    except Exception:
        pass
    return None


def _get_java_major_version(java_exe: str) -> int | None:
    try:
        proc = subprocess.run(
            [java_exe, "-version"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=5,
            **get_subprocess_kwargs(),
        )
        match = re.search(r'version "(\d+)(?:\.(\d+))?', proc.stdout)
        if not match:
            return None
        major = int(match.group(1))
        if major == 1 and match.group(2):
            return int(match.group(2))
        return major
    except Exception:
        return None


def _find_java_in_dir(search_dir: Path) -> str | None:
    exe_name = "java.exe" if os.name == "nt" else "java"
    if not search_dir.exists():
        return None
    for path in search_dir.rglob(exe_name):
        if path.parent.name == "bin" and path.is_file():
            major = _get_java_major_version(str(path))
            if major in (11, 17):
                return str(path.parent.parent)
    return None


def find_java_home(runtime_dir: Path) -> str | None:
    """Mencari JDK 11/17 (Spark 3.5 stabil di Java 11/17, bukan Java 21+)."""
    local_jdk = _find_java_in_dir(runtime_dir / "jdk")
    if local_jdk:
        return local_jdk

    env_java = os.environ.get("JAVA_HOME")
    if env_java:
        exe = Path(env_java) / "bin" / ("java.exe" if os.name == "nt" else "java")
        if exe.is_file() and _get_java_major_version(str(exe)) in (11, 17):
            return env_java

    which_java = shutil.which("java")
    if which_java and _get_java_major_version(which_java) in (11, 17):
        return str(Path(which_java).resolve().parent.parent)

    return None


def find_kafka_home(runtime_dir: Path) -> str | None:
    kafka_root = runtime_dir / "kafka"
    if not kafka_root.exists():
        return None
    for libs_dir in kafka_root.rglob("libs"):
        if libs_dir.is_dir() and any(libs_dir.glob("kafka_*.jar")):
            return str(libs_dir.parent)
    return None


def find_hadoop_home(runtime_dir: Path) -> str | None:
    if os.name != "nt":
        return None
    hadoop_dir = runtime_dir / "hadoop"
    if (hadoop_dir / "bin" / "winutils.exe").is_file():
        return str(hadoop_dir)
    return None


def get_runtime_status(work_dir: str) -> dict:
    runtime_dir = Path(work_dir) / "runtime"
    java_home = find_java_home(runtime_dir)
    kafka_home = find_kafka_home(runtime_dir)
    spark_home = get_spark_home()
    hadoop_home = find_hadoop_home(runtime_dir)

    missing = []
    if not spark_home:
        missing.append("PySpark")
    if not java_home:
        missing.append("OpenJDK 17")
    if not kafka_home:
        missing.append("Kafka 3.8")
    if os.name == "nt" and not hadoop_home:
        missing.append("Winutils")

    ready = len(missing) == 0
    label = "Native Runtime Siap" if ready else f"Perlu Setup: {', '.join(missing)}"
    return {
        "ready": ready,
        "label": label,
        "missing": missing,
        "java_home": java_home,
        "kafka_home": kafka_home,
        "spark_home": spark_home,
        "hadoop_home": hadoop_home,
    }


def _adoptium_jdk17_url() -> tuple[str, str]:
    sys_name = platform.system().lower()
    machine = platform.machine().lower()

    if sys_name == "windows":
        os_api, ext = "windows", ".zip"
    elif sys_name == "darwin":
        os_api, ext = "mac", ".tar.gz"
    else:
        os_api, ext = "linux", ".tar.gz"

    arch_api = "aarch64" if machine in ("arm64", "aarch64") else "x64"
    url = f"https://api.adoptium.net/v3/binary/latest/17/ga/{os_api}/{arch_api}/jdk/hotspot/normal/eclipse"
    return url, ext


def _download_file(url: str, dest: Path, label: str, log_cb: Callable[[str, str], None]) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    log_cb("INFO", f"Mengunduh {label}...")
    with requests.get(url, stream=True, timeout=120, allow_redirects=True) as resp:
        resp.raise_for_status()
        total = int(resp.headers.get("content-length", 0))
        downloaded = 0
        last_pct = -1

        with open(dest, "wb") as f:
            for chunk in resp.iter_content(chunk_size=1024 * 256):
                if not chunk:
                    continue
                f.write(chunk)
                downloaded += len(chunk)
                if total > 0:
                    pct = int((downloaded * 100) / total)
                    if pct >= last_pct + 20 or pct == 100:
                        last_pct = pct
                        mb_now = downloaded / (1024 * 1024)
                        mb_all = total / (1024 * 1024)
                        log_cb("LOG", f"  ↳ {label}: {pct}% ({mb_now:.1f} / {mb_all:.1f} MB)")


def _extract_archive(archive_path: Path, target_dir: Path, log_cb: Callable[[str, str], None]) -> None:
    if target_dir.exists():
        shutil.rmtree(target_dir, ignore_errors=True)
    target_dir.mkdir(parents=True, exist_ok=True)
    log_cb("INFO", f"Mengekstrak {archive_path.name}...")

    if archive_path.suffix == ".zip":
        with zipfile.ZipFile(archive_path, "r") as zf:
            zf.extractall(target_dir)
    else:
        with tarfile.open(archive_path, "r:gz") as tf:
            tf.extractall(target_dir)

    archive_path.unlink(missing_ok=True)


def ensure_runtime_ready(work_dir: str, log_cb: Callable[[str, str], None]) -> dict:
    """Mengunduh komponen native yang belum ada (OpenJDK 17, Kafka 3.8, Winutils Windows)."""
    runtime_dir = Path(work_dir) / "runtime"
    downloads_dir = runtime_dir / "_downloads"
    runtime_dir.mkdir(parents=True, exist_ok=True)

    status = get_runtime_status(work_dir)
    if not status["spark_home"]:
        raise RuntimeError("PySpark tidak ditemukan. Jalankan 'uv add pyspark==3.5.3 jupyterlab' terlebih dahulu.")

    if not status["java_home"]:
        jdk_url, ext = _adoptium_jdk17_url()
        archive = downloads_dir / f"openjdk17{ext}"
        _download_file(jdk_url, archive, "OpenJDK 17 Portable", log_cb)
        _extract_archive(archive, runtime_dir / "jdk", log_cb)
        log_cb("SUCCESS", "OpenJDK 17 berhasil dipasang.")

    if not status["kafka_home"]:
        archive = downloads_dir / f"kafka_{KAFKA_SCALA}-{KAFKA_VERSION}.tgz"
        _download_file(KAFKA_URL, archive, f"Apache Kafka {KAFKA_VERSION}", log_cb)
        _extract_archive(archive, runtime_dir / "kafka", log_cb)
        log_cb("SUCCESS", f"Apache Kafka {KAFKA_VERSION} berhasil dipasang.")

    if os.name == "nt" and not status["hadoop_home"]:
        bin_dir = runtime_dir / "hadoop" / "bin"
        bin_dir.mkdir(parents=True, exist_ok=True)
        for fname, url in WINUTILS_URLS.items():
            try:
                _download_file(url, bin_dir / fname, f"Windows {fname}", log_cb)
            except Exception as exc:
                log_cb("WARN", f"Gagal mengunduh {fname} ({exc}). Cluster tetap dilanjutkan.")

    shutil.rmtree(downloads_dir, ignore_errors=True)
    final_status = get_runtime_status(work_dir)
    if not final_status["java_home"] or not final_status["kafka_home"]:
        raise RuntimeError("Setup runtime belum lengkap. Periksa koneksi internet dan coba lagi.")
    return final_status


def create_starter_notebook(notebooks_dir: str) -> None:
    """Membuat notebook pengujian otomatis di folder kerja JupyterLab."""
    nb_path = Path(notebooks_dir) / "01_Test_Spark_dan_Kafka.ipynb"
    if nb_path.exists():
        return

    notebook = {
        "cells": [
            {
                "cell_type": "markdown",
                "metadata": {},
                "source": [
                    "# Uji Koneksi Cluster Spark & Kafka (Native Mode)\n",
                    "Notebook ini berjalan di **JupyterLab Master** dan bisa diakses oleh seluruh **Worker** melalui browser."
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
                    "master_url = os.environ.get('SPARK_MASTER', 'spark://127.0.0.1:7077')\n",
                    "driver_host = os.environ.get('SPARK_DRIVER_HOST', '127.0.0.1')\n",
                    "kafka_bootstrap = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', '127.0.0.1:9092')\n",
                    "\n",
                    "spark = (\n",
                    "    SparkSession.builder\n",
                    "    .appName('NativeClusterTest')\n",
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

    nb_path.parent.mkdir(parents=True, exist_ok=True)
    with open(nb_path, "w", encoding="utf-8") as f:
        json.dump(notebook, f, indent=2)
