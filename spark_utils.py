"""Helper SparkSession aman untuk Big Data Native (lintas OS & anti-bentrok port).

Fitur utama:
- Membaca .env secara otomatis (tanpa wajib install python-dotenv).
- Menyetel JAVA_HOME, SPARK_HOME, HADOOP_HOME & PATH dari .env sebelum JVM Spark menyala
  (berguna bila kernel JupyterLab dibuka tanpa sourcing .venv/bin/activate).
- Menyeragamkan PYSPARK_PYTHON & PYSPARK_DRIVER_PYTHON ke Python .venv aktif.
- Otomatis memilih port kosong pada rentang SPARK_DRIVER_PORT_RANGE (default 7001-7020)
  dan SPARK_BLOCKMANAGER_PORT_RANGE (default 7021-7040) agar 2 notebook tidak saling mengunci.
- Membatasi spark.cores.max (default 1) agar 1 notebook tidak memonopoli seluruh core worker.
- Helper stop_spark_safely() dan context manager managed_spark().

Contoh di notebook:
    from spark_utils import managed_spark

    with managed_spark(app_name="NotebookTest", cores_max=1) as spark:
        print(spark.sparkContext.parallelize(range(1, 101)).sum())
"""

from __future__ import annotations

import atexit
import importlib
import os
import socket
import sys
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator
from urllib.parse import urlparse


def load_env_file(env_path: str | Path = ".env", override: bool = False) -> dict[str, str]:
    """Muat file .env ke os.environ memakai stdlib (fallback jika python-dotenv tidak ada)."""
    path = Path(env_path)
    loaded: dict[str, str] = {}
    if not path.is_file():
        return loaded
    for raw in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        k = key.strip()
        v = val.strip().strip('"').strip("'")
        loaded[k] = v
        if override or k not in os.environ or not os.environ[k]:
            os.environ[k] = v
    return loaded


def _prepend_path(dir_path: Path) -> None:
    if not dir_path.is_dir():
        return
    p_str = str(dir_path)
    current = os.environ.get("PATH", "")
    parts = current.split(os.pathsep) if current else []
    if p_str not in parts:
        os.environ["PATH"] = p_str + (os.pathsep + current if current else "")


def _apply_runtime_paths_from_env() -> None:
    """Pastikan JAVA_HOME, SPARK_HOME, HADOOP_HOME valid lalu masukkan bin ke PATH."""
    for var in ("JAVA_HOME", "SPARK_HOME", "HADOOP_HOME"):
        val = os.environ.get(var, "").strip()
        if val:
            p = Path(val)
            if p.is_dir():
                _prepend_path(p / "bin")
            else:
                print(f"[PERINGATAN] {var} menunjuk ke folder yang tidak ada: {val}")

    # Pastikan PYSPARK_PYTHON selalu valid (jika .env disalin dari OS lain, fallback ke sys.executable)
    for py_var in ("PYSPARK_PYTHON", "PYSPARK_DRIVER_PYTHON"):
        val = os.environ.get(py_var, "").strip()
        if not val or not Path(val).is_file():
            os.environ[py_var] = sys.executable


def _parse_port_range(spec: str, fallback: tuple[int, int]) -> tuple[int, int]:
    spec = (spec or "").strip()
    if not spec:
        return fallback
    if "-" in spec:
        lo_s, hi_s = spec.split("-", 1)
        lo, hi = int(lo_s.strip()), int(hi_s.strip())
        if lo > hi:
            lo, hi = hi, lo
        return lo, hi
    p = int(spec)
    return p, p


def find_free_port(bind_addr: str, start_port: int, end_port: int, exclude: set[int] | None = None) -> int:
    """Cari port TCP kosong pertama di rentang [start_port, end_port]."""
    exclude = exclude or set()
    host = bind_addr if bind_addr not in ("", "0.0.0.0", "::") else "0.0.0.0"
    for port in range(start_port, end_port + 1):
        if port in exclude:
            continue
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 0)
            try:
                sock.bind((host, port))
                return port
            except OSError:
                continue
    raise RuntimeError(
        f"Tidak ada port kosong pada rentang {start_port}-{end_port} di {host}. "
        "Jalankan `python clean_stop.py` atau perluas SPARK_DRIVER_PORT_RANGE di .env."
    )


def check_spark_master_reachable(master_url: str, timeout: float = 2.0) -> bool:
    """Cek apakah Spark Master TCP RPC dapat dijangkau (hanya untuk skema spark://)."""
    if not master_url.startswith("spark://"):
        return True
    parsed = urlparse(master_url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 7077
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _check_python312_distutils() -> None:
    if sys.version_info < (3, 12):
        return
    try:
        importlib.import_module("distutils.version")
    except ImportError:
        print(
            "[PERINGATAN] Python 3.12+ aktif tetapi modul 'distutils' tidak tersedia. "
            "Jika mapInPandas()/pandas_udf error, jalankan `python -m pip install setuptools` "
            "lalu restart kernel."
        )


def create_spark_session(
    app_name: str = "BigDataNativeApp",
    master: str | None = None,
    driver_host: str | None = None,
    driver_bind: str | None = None,
    cores_max: int | None = None,
    executor_memory: str | None = None,
    driver_memory: str | None = None,
    env_file: str | Path | None = ".env",
    extra_conf: dict[str, str] | None = None,
    auto_stop_on_exit: bool = True,
    fail_fast_master: bool = True,
):
    """Buat SparkSession dengan konfigurasi runtime .env, port dinamis, dan batas core aman."""
    if env_file is not None:
        load_env_file(env_file, override=False)

    _apply_runtime_paths_from_env()
    _check_python312_distutils()

    os.environ.setdefault("SPARK_LOCAL_IP", os.environ.get("SPARK_LOCAL_IP", "127.0.0.1"))

    master_url = master or os.environ.get("SPARK_MASTER", "spark://127.0.0.1:7077")
    drv_host = driver_host or os.environ.get("SPARK_DRIVER_HOST", "127.0.0.1")
    drv_bind = driver_bind or os.environ.get("SPARK_DRIVER_BIND", "0.0.0.0")

    if cores_max is None:
        raw_cores = os.environ.get("SPARK_CORES_MAX", "1").strip()
        cores_max = int(raw_cores) if raw_cores else 1

    exec_mem = executor_memory or os.environ.get("SPARK_EXECUTOR_MEMORY", "1g")
    drv_mem = driver_memory or os.environ.get("SPARK_DRIVER_MEMORY", "1g")

    if fail_fast_master and master_url.startswith("spark://"):
        if not check_spark_master_reachable(master_url):
            raise ConnectionError(
                f"Spark Master tidak dapat dijangkau di {master_url}. "
                "Pastikan Spark Master aktif (dan IP Tailscale/firewall benar jika lintas laptop), "
                "atau jalankan dengan master='local[*]'."
            )

    drv_lo, drv_hi = _parse_port_range(os.environ.get("SPARK_DRIVER_PORT_RANGE", "7001-7020"), (7001, 7020))
    bm_lo, bm_hi = _parse_port_range(os.environ.get("SPARK_BLOCKMANAGER_PORT_RANGE", "7021-7040"), (7021, 7040))

    drv_port = find_free_port(drv_bind, drv_lo, drv_hi)
    bm_port = find_free_port(drv_bind, bm_lo, bm_hi, exclude={drv_port})
    if drv_port != drv_lo:
        print(f"[INFO] Port driver {drv_lo} sedang dipakai; otomatis memakai port kosong {drv_port}.")

    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master_url)
        .config("spark.driver.host", drv_host)
        .config("spark.driver.bindAddress", drv_bind)
        .config("spark.driver.port", str(drv_port))
        .config("spark.blockManager.port", str(bm_port))
        .config("spark.driver.memory", drv_mem)
        .config("spark.executor.memory", exec_mem)
        .config("spark.ui.port", "4040")
    )

    if not master_url.startswith("local"):
        builder = builder.config("spark.cores.max", str(cores_max))

    for key, val in (extra_conf or {}).items():
        builder = builder.config(key, val)

    spark = builder.getOrCreate()
    if auto_stop_on_exit:
        atexit.register(stop_spark_safely, spark)

    sc = spark.sparkContext
    print("=" * 60)
    print(f"SparkSession aktif : {app_name}")
    print(f"Master             : {sc.master}")
    print(f"Driver Host:Port   : {drv_host}:{drv_port} (BM: {bm_port})")
    print(f"Cores Max / Total  : {cores_max if not master_url.startswith('local') else 'local'} / {sc.defaultParallelism}")
    print(f"JAVA_HOME          : {os.environ.get('JAVA_HOME', '(system PATH)')}")
    print(f"SPARK_HOME         : {os.environ.get('SPARK_HOME', '(pip pyspark)')}")
    print(f"Python Executable  : {os.environ.get('PYSPARK_PYTHON', sys.executable)}")
    print(f"Web UI             : {sc.uiWebUrl}")
    print("=" * 60)
    return spark


def stop_spark_safely(spark) -> None:
    """Hentikan SparkSession dengan aman untuk melepas core worker & port driver."""
    if spark is None:
        return
    try:
        sc = getattr(spark, "sparkContext", None)
        if sc is not None and not getattr(sc, "_jsc", None):
            return
        spark.stop()
        print("[INFO] SparkSession dihentikan; core worker & port driver dilepas.")
    except Exception:
        pass


@contextmanager
def managed_spark(**kwargs) -> Iterator:
    """Context manager agar spark.stop() selalu dipanggil di akhir blok."""
    spark = create_spark_session(auto_stop_on_exit=False, **kwargs)
    try:
        yield spark
    finally:
        stop_spark_safely(spark)
