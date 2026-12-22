import base64
from collections import deque
from datetime import datetime
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time
import uuid
import psutil

from native_runtime import (
    create_starter_notebook,
    ensure_runtime_ready,
    get_runtime_status,
    get_subprocess_kwargs,
)
from network_utils import (
    check_tcp_port,
    fetch_spark_master_json,
    get_local_ips,
    get_system_metrics,
)


JAVA17_OPENS = [
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/java.io=ALL-UNNAMED",
    "--add-opens=java.base/java.net=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
]

DEFAULT_CONFIG = {
    "role": "Standalone",
    "master_ip": "",
    "local_ip": "",
    "worker_cores": "2",
    "worker_memory": "2G",
    "jupyter_token": "bigdata123",
    "run_local_worker": True,
}


class NativeClusterManager:
    def __init__(self, work_dir: str | None = None):
        self.work_dir = Path(work_dir) if work_dir else (Path.home() / ".bigdata_launcher")
        self.notebooks_dir = self.work_dir / "notebooks"
        self.kafka_data_dir = self.work_dir / "kafka-data"
        self.kafka_conf_dir = self.work_dir / "kafka-config"
        self.spark_work_dir = self.work_dir / "spark-work"
        self.config_path = self.work_dir / "config.json"

        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.notebooks_dir.mkdir(parents=True, exist_ok=True)

        self._lock = threading.RLock()
        self._logs: deque[dict] = deque(maxlen=1500)
        self._log_seq = 0
        self._procs: dict[str, subprocess.Popen] = {}
        self._busy = False
        self._state = "STOPPED"  # STOPPED | STARTING | RUNNING | SETUP
        self.config = self._load_config()
        self._active_config: dict = dict(self.config)

        # Warm-up pembacaan CPU psutil
        psutil.cpu_percent(interval=None)
        self.log("INFO", f"Workspace siap di {self.work_dir}", service="system")

    # ---------------- Config ----------------
    def _load_config(self) -> dict:
        cfg = dict(DEFAULT_CONFIG)
        ips = get_local_ips()
        cfg["local_ip"] = ips[0] if ips else "127.0.0.1"
        if self.config_path.is_file():
            try:
                saved = json.loads(self.config_path.read_text(encoding="utf-8"))
                cfg.update({k: v for k, v in saved.items() if k in cfg})
            except Exception:
                pass
        if not cfg["local_ip"] or (cfg["local_ip"] not in ips and ips):
            cfg["local_ip"] = ips[0]
        return cfg

    def save_config(self, updates: dict) -> dict:
        with self._lock:
            for k in DEFAULT_CONFIG:
                if k in updates and updates[k] is not None:
                    self.config[k] = updates[k]
            self.config_path.write_text(json.dumps(self.config, indent=2), encoding="utf-8")
            return dict(self.config)

    # ---------------- Logging ----------------
    def log(self, level: str, message: str, service: str = "system") -> None:
        text = str(message).rstrip()
        if not text:
            return
        with self._lock:
            self._log_seq += 1
            self._logs.append({
                "id": self._log_seq,
                "ts": datetime.now().strftime("%H:%M:%S"),
                "level": level.upper(),
                "service": service,
                "message": text,
            })

    def get_logs(self, service: str = "all", search: str = "", limit: int = 500) -> list[dict]:
        q = (search or "").strip().lower()
        with self._lock:
            items = list(self._logs)
        if service and service != "all":
            items = [x for x in items if x["service"] == service]
        if q:
            items = [x for x in items if q in x["message"].lower() or q in x["service"].lower()]
        return items[-limit:]

    def clear_logs(self) -> None:
        with self._lock:
            self._logs.clear()
        self.log("INFO", "Log dibersihkan.", service="system")

    def export_logs_text(self, service: str = "all") -> str:
        rows = self.get_logs(service=service, limit=1500)
        return "\n".join(f"[{r['ts']}] [{r['service']}] [{r['level']}] {r['message']}" for r in rows)

    # ---------------- Process Helpers ----------------
    def _pipe_output(self, proc: subprocess.Popen, service: str) -> None:
        if not proc.stdout:
            return
        try:
            for line in iter(proc.stdout.readline, ""):
                if not line:
                    break
                clean = line.strip()
                if not clean:
                    continue
                lvl = "ERROR" if ("ERROR" in clean or "Exception" in clean) else (
                    "WARN" if "WARN" in clean else "LOG"
                )
                self.log(lvl, clean, service=service)
        except Exception:
            pass

    def _spawn(self, key: str, cmd: list[str], env: dict, cwd: str | None = None) -> subprocess.Popen:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            env=env,
            cwd=cwd,
            **get_subprocess_kwargs(),
        )
        with self._lock:
            self._procs[key] = proc
        threading.Thread(target=self._pipe_output, args=(proc, key), daemon=True).start()
        return proc

    def _kill_proc(self, key: str) -> None:
        with self._lock:
            proc = self._procs.pop(key, None)
        if not proc:
            return
        try:
            if proc.poll() is None:
                p = psutil.Process(proc.pid)
                for child in p.children(recursive=True):
                    try:
                        child.terminate()
                    except Exception:
                        pass
                p.terminate()
                try:
                    p.wait(timeout=4)
                except psutil.TimeoutExpired:
                    for child in p.children(recursive=True):
                        try:
                            child.kill()
                        except Exception:
                            pass
                    p.kill()
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass

    def get_managed_pids(self) -> set[int]:
        pids = {os.getpid()}
        with self._lock:
            procs = list(self._procs.values())
        for proc in procs:
            if proc.poll() is None:
                pids.add(proc.pid)
                try:
                    for child in psutil.Process(proc.pid).children(recursive=True):
                        pids.add(child.pid)
                except Exception:
                    pass
        return pids

    def _is_proc_alive(self, key: str) -> bool:
        with self._lock:
            proc = self._procs.get(key)
        return proc is not None and proc.poll() is None

    # ---------------- Runtime Setup ----------------
    def setup_runtime_async(self) -> tuple[bool, str]:
        with self._lock:
            if self._busy:
                return False, "Proses setup atau start cluster sedang berjalan."
            self._busy = True
            self._state = "SETUP"

        def worker():
            try:
                ensure_runtime_ready(str(self.work_dir), lambda lvl, msg: self.log(lvl, msg, "system"))
                self.log("SUCCESS", "Seluruh Native Runtime siap digunakan.", service="system")
            except Exception as exc:
                self.log("ERROR", f"Setup runtime gagal: {exc}", service="system")
            finally:
                with self._lock:
                    self._busy = False
                    if not any(p.poll() is None for p in self._procs.values()):
                        self._state = "STOPPED"

        threading.Thread(target=worker, daemon=True).start()
        return True, "Setup Native Runtime dimulai di latar belakang."

    # ---------------- Service Starters ----------------
    def _build_base_env(self, rt: dict, local_ip: str) -> dict:
        env = os.environ.copy()
        java_home = rt["java_home"]
        spark_home = rt["spark_home"]
        bin_java = str(Path(java_home) / "bin")

        # Deteksi versi Scala dari spark-core_*.jar (wajib agar Worker tidak crash di getScalaVersion)
        scala_version = "2.12"
        jars_dir = Path(spark_home) / "jars"
        if jars_dir.is_dir():
            for jar in jars_dir.glob("spark-core_*.jar"):
                parts = jar.name.split("_")
                if len(parts) > 1:
                    ver = parts[1].split("-")[0]
                    if ver in ("2.12", "2.13"):
                        scala_version = ver
                        break

        # Penanda rilis biner Spark (berjaga-jaga saat .venv dibuat ulang)
        release_file = Path(spark_home) / "RELEASE"
        if not release_file.is_file():
            try:
                release_file.write_text("Spark 3.5.3 (PySpark native runtime)\n", encoding="utf-8")
            except OSError:
                pass

        env["JAVA_HOME"] = java_home
        env["SPARK_HOME"] = spark_home
        env["SPARK_SCALA_VERSION"] = scala_version
        env["PYSPARK_PYTHON"] = sys.executable
        env["PYSPARK_DRIVER_PYTHON"] = sys.executable
        env["SPARK_LOCAL_IP"] = local_ip
        env["PATH"] = f"{bin_java}{os.pathsep}{env.get('PATH', '')}"

        if rt.get("hadoop_home"):
            env["HADOOP_HOME"] = rt["hadoop_home"]
            env["PATH"] = f"{Path(rt['hadoop_home']) / 'bin'}{os.pathsep}{env['PATH']}"
        return env
    def _java_exe(self, rt: dict) -> str:
        return str(Path(rt["java_home"]) / "bin" / ("java.exe" if os.name == "nt" else "java"))

    def _start_spark_master(self, rt: dict, cfg: dict) -> None:
        role = cfg["role"]
        bind_ip = "127.0.0.1" if role == "Standalone" else cfg["local_ip"]
        env = self._build_base_env(rt, bind_ip)
        cp = str(Path(rt["spark_home"]) / "jars" / "*")
        cmd = [
            self._java_exe(rt),
            *JAVA17_OPENS,
            "-Xmx512m",
            "-cp", cp,
            "org.apache.spark.deploy.master.Master",
            "--host", bind_ip,
            "--port", "7077",
            "--webui-port", "8080",
        ]
        self.log("INFO", f"Menyalakan Spark Master di spark://{bind_ip}:7077 (UI :8080)...", service="spark_master")
        self._spawn("spark_master", cmd, env)

    def _start_spark_worker(self, rt: dict, cfg: dict) -> None:
        role = cfg["role"]
        if role == "Standalone":
            local_ip = "127.0.0.1"
            master_ip = "127.0.0.1"
        elif role == "Master":
            local_ip = cfg["local_ip"]
            master_ip = cfg["local_ip"]
        else:
            local_ip = cfg["local_ip"]
            master_ip = cfg["master_ip"].strip()

        env = self._build_base_env(rt, local_ip)
        self.spark_work_dir.mkdir(parents=True, exist_ok=True)
        cp = str(Path(rt["spark_home"]) / "jars" / "*")
        cmd = [
            self._java_exe(rt),
            *JAVA17_OPENS,
            "-Xmx512m",
            "-cp", cp,
            "org.apache.spark.deploy.worker.Worker",
            f"spark://{master_ip}:7077",
            "--host", local_ip,
            "--port", "7078",
            "--webui-port", "8081",
            "--cores", str(cfg.get("worker_cores", "2")),
            "--memory", str(cfg.get("worker_memory", "2G")),
            "--work-dir", str(self.spark_work_dir),
        ]
        self.log("INFO", f"Menyalakan Spark Worker ({local_ip}:7078) -> spark://{master_ip}:7077 ...", service="spark_worker")
        self._spawn("spark_worker", cmd, env)

    def _start_kafka(self, rt: dict, cfg: dict) -> None:
        role = cfg["role"]
        adv_ip = "127.0.0.1" if role == "Standalone" else cfg["local_ip"]
        bind_ip = "127.0.0.1" if role == "Standalone" else "0.0.0.0"

        self.kafka_conf_dir.mkdir(parents=True, exist_ok=True)
        self.kafka_data_dir.mkdir(parents=True, exist_ok=True)
        props_path = self.kafka_conf_dir / "kraft.properties"

        log_dir_str = str(self.kafka_data_dir).replace("\\", "/")
        props_content = "\n".join([
            "process.roles=broker,controller",
            "node.id=1",
            "controller.quorum.voters=1@127.0.0.1:9093",
            f"listeners=PLAINTEXT://{bind_ip}:9092,CONTROLLER://127.0.0.1:9093",
            "inter.broker.listener.name=PLAINTEXT",
            f"advertised.listeners=PLAINTEXT://{adv_ip}:9092",
            "controller.listener.names=CONTROLLER",
            "listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
            f"log.dirs={log_dir_str}",
            "num.partitions=1",
            "offsets.topic.replication.factor=1",
            "transaction.state.log.replication.factor=1",
            "transaction.state.log.min.isr=1",
            "auto.create.topics.enable=true",
        ]) + "\n"
        props_path.write_text(props_content, encoding="utf-8")

        kafka_home = Path(rt["kafka_home"])
        cp = str(kafka_home / "libs" / "*")
        java_exe = self._java_exe(rt)
        env = self._build_base_env(rt, adv_ip)

        log4j_path = kafka_home / "config" / "log4j.properties"
        log4j_opt = [f"-Dlog4j.configuration={log4j_path.as_uri()}"] if log4j_path.is_file() else []

        meta_file = self.kafka_data_dir / "meta.properties"
        if not meta_file.is_file():
            cluster_id = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode("ascii").rstrip("=")
            self.log("INFO", f"Memformat storage Kafka KRaft (cluster_id={cluster_id})...", service="kafka")
            fmt = subprocess.run(
                [java_exe, *log4j_opt, "-cp", cp, "kafka.tools.StorageTool", "format", "-t", cluster_id, "-c", str(props_path), "--ignore-formatted"],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env=env,
                **get_subprocess_kwargs(),
            )
            if fmt.returncode != 0:
                self.log("WARN", f"Format ulang storage Kafka karena error: {fmt.stdout.strip()}", service="kafka")
                shutil.rmtree(self.kafka_data_dir, ignore_errors=True)
                self.kafka_data_dir.mkdir(parents=True, exist_ok=True)
                subprocess.run(
                    [java_exe, *log4j_opt, "-cp", cp, "kafka.tools.StorageTool", "format", "-t", cluster_id, "-c", str(props_path)],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    env=env,
                    **get_subprocess_kwargs(),
                )

        cmd = [
            java_exe,
            "-Xmx512m",
            "-Xms256m",
            f"-Dkafka.logs.dir={str(self.work_dir / 'kafka-logs').replace(chr(92), '/')}",
            *log4j_opt,
            "-cp", cp,
            "kafka.Kafka",
            str(props_path),
        ]
        self.log("INFO", f"Menyalakan Apache Kafka KRaft di {adv_ip}:9092 ...", service="kafka")
        self._spawn("kafka", cmd, env)

    def _start_jupyter(self, rt: dict, cfg: dict) -> None:
        role = cfg["role"]
        host_ip = "127.0.0.1" if role == "Standalone" else cfg["local_ip"]
        bind_ip = "127.0.0.1" if role == "Standalone" else "0.0.0.0"
        token = (cfg.get("jupyter_token") or "bigdata123").strip()

        create_starter_notebook(str(self.notebooks_dir))
        env = self._build_base_env(rt, host_ip)
        env["SPARK_MASTER"] = f"spark://{host_ip}:7077"
        env["SPARK_DRIVER_HOST"] = host_ip
        env["KAFKA_BOOTSTRAP_SERVERS"] = f"{host_ip}:9092"

        cmd = [
            sys.executable, "-m", "jupyter", "lab",
            "--no-browser",
            f"--ip={bind_ip}",
            "--port=8888",
            f"--IdentityProvider.token={token}",
            "--ServerApp.open_browser=False",
            f"--ServerApp.root_dir={str(self.notebooks_dir)}",
        ]
        self.log("INFO", f"Menyalakan JupyterLab di http://{host_ip}:8888/lab?token={token} ...", service="jupyter")
        self._spawn("jupyter", cmd, env, cwd=str(self.notebooks_dir))

    # ---------------- Cluster Controls ----------------
    def start_cluster(self, payload: dict) -> tuple[bool, str]:
        cfg = self.save_config(payload)
        role = cfg["role"]
        if role == "Worker" and not (cfg.get("master_ip") or "").strip():
            return False, "Mode Worker wajib mengisi IP Master terlebih dahulu."

        with self._lock:
            if self._busy:
                return False, "Cluster sedang dalam proses start/setup."
            self._busy = True
            self._state = "STARTING"
            self._active_config = dict(cfg)

        def worker():
            try:
                rt = get_runtime_status(str(self.work_dir))
                if not rt["ready"]:
                    self.log("INFO", "Runtime belum lengkap, menjalankan auto-download...", service="system")
                    rt = ensure_runtime_ready(str(self.work_dir), lambda lvl, msg: self.log(lvl, msg, "system"))

                # Matikan proses lama jika masih ada
                for key in list(self._procs.keys()):
                    self._kill_proc(key)

                if role == "Standalone":
                    self._start_spark_master(rt, cfg)
                    time.sleep(2.5)
                    self._start_spark_worker(rt, cfg)
                    self._start_kafka(rt, cfg)
                    self._start_jupyter(rt, cfg)
                elif role == "Master":
                    self._start_spark_master(rt, cfg)
                    time.sleep(2.5)
                    if cfg.get("run_local_worker", True):
                        self._start_spark_worker(rt, cfg)
                    self._start_kafka(rt, cfg)
                    self._start_jupyter(rt, cfg)
                elif role == "Worker":
                    self._start_spark_worker(rt, cfg)

                with self._lock:
                    self._state = "RUNNING"
                self.log("SUCCESS", f"Cluster mode {role} berhasil dijalankan.", service="system")
            except Exception as exc:
                self.log("ERROR", f"Gagal menjalankan cluster: {exc}", service="system")
                self.stop_cluster()
            finally:
                with self._lock:
                    self._busy = False

        threading.Thread(target=worker, daemon=True).start()
        return True, f"Menyalakan cluster mode {role}..."

    def stop_cluster(self) -> tuple[bool, str]:
        self.log("INFO", "Menghentikan seluruh layanan cluster...", service="system")
        for key in ("jupyter", "kafka", "spark_worker", "spark_master"):
            self._kill_proc(key)
        with self._lock:
            self._state = "STOPPED"
            self._busy = False
        self.log("SUCCESS", "Seluruh layanan cluster telah dihentikan.", service="system")
        return True, "Cluster dihentikan."

    def restart_service(self, service_key: str) -> tuple[bool, str]:
        if service_key not in ("spark_master", "spark_worker", "kafka", "jupyter"):
            return False, f"Layanan tidak dikenal: {service_key}"
        rt = get_runtime_status(str(self.work_dir))
        if not rt["ready"]:
            return False, "Runtime belum siap. Jalankan Setup Runtime terlebih dahulu."

        cfg = dict(self._active_config or self.config)
        self.log("INFO", f"Merestart layanan {service_key}...", service=service_key)
        self._kill_proc(service_key)
        time.sleep(1.0)

        starters = {
            "spark_master": self._start_spark_master,
            "spark_worker": self._start_spark_worker,
            "kafka": self._start_kafka,
            "jupyter": self._start_jupyter,
        }
        try:
            starters[service_key](rt, cfg)
            with self._lock:
                self._state = "RUNNING"
            return True, f"Layanan {service_key} berhasil direstart."
        except Exception as exc:
            self.log("ERROR", f"Gagal restart {service_key}: {exc}", service=service_key)
            return False, str(exc)

    # ---------------- Status Snapshot ----------------
    def get_status(self, role_param: str | None = None, master_ip_param: str | None = None) -> dict:
        rt = get_runtime_status(str(self.work_dir))
        local_ips = get_local_ips()
        cfg = dict(self._active_config if self._state == "RUNNING" else self.config)
        role = role_param or cfg["role"]
        local_ip = cfg.get("local_ip") or (local_ips[0] if local_ips else "127.0.0.1")
        token = cfg.get("jupyter_token") or "bigdata123"

        if role == "Standalone":
            host = "127.0.0.1"
        elif role == "Worker":
            host = (master_ip_param or cfg.get("master_ip") or "").strip() or "127.0.0.1"
        else:
            host = local_ip

        spark_ui_ok = check_tcp_port(host, 8080, 0.4)
        spark_rpc_ok = check_tcp_port(host, 7077, 0.4)
        worker_ui_ok = check_tcp_port("127.0.0.1" if role == "Standalone" else local_ip, 8081, 0.4)
        jupyter_ok = check_tcp_port(host, 8888, 0.4)
        kafka_ok = check_tcp_port(host, 9092, 0.4)

        spark_json = fetch_spark_master_json(host, 8080, 0.6) if spark_ui_ok else None
        workers = []
        total_cores = 0
        total_memory_mb = 0
        if spark_json:
            for w in spark_json.get("workers", []):
                if w.get("state") == "ALIVE":
                    total_cores += int(w.get("cores", 0))
                    total_memory_mb += int(w.get("memory", 0))
                workers.append({
                    "id": w.get("id"),
                    "host": w.get("host"),
                    "port": w.get("port"),
                    "cores": w.get("cores"),
                    "cores_used": w.get("coresused", 0),
                    "memory_mb": w.get("memory"),
                    "memory_used_mb": w.get("memoryused", 0),
                    "state": w.get("state"),
                    "webui": w.get("webuiaddress"),
                })

        any_running = any(self._is_proc_alive(k) for k in ("spark_master", "spark_worker", "kafka", "jupyter"))
        state = self._state if self._busy else ("RUNNING" if any_running else "STOPPED")

        pyspark_snippet = (
            "from pyspark.sql import SparkSession\n\n"
            "spark = (\n"
            "    SparkSession.builder\n"
            "    .appName('BigDataApp')\n"
            f"    .master('spark://{host}:7077')\n"
            f"    .config('spark.driver.host', '{host}')\n"
            "    .config('spark.driver.bindAddress', '0.0.0.0')\n"
            "    .getOrCreate()\n"
            ")\n"
            f"# Kafka Bootstrap: {host}:9092"
        )

        return {
            "state": state,
            "busy": self._busy,
            "role": role,
            "local_ips": local_ips,
            "local_ip": local_ip,
            "target_host": host,
            "config": self.config,
            "runtime": rt,
            "metrics": get_system_metrics(),
            "services": {
                "spark_master": {"running": spark_rpc_ok or self._is_proc_alive("spark_master"), "proc_alive": self._is_proc_alive("spark_master"), "ui_ok": spark_ui_ok},
                "spark_worker": {"running": worker_ui_ok or self._is_proc_alive("spark_worker"), "proc_alive": self._is_proc_alive("spark_worker")},
                "jupyter": {"running": jupyter_ok or self._is_proc_alive("jupyter"), "proc_alive": self._is_proc_alive("jupyter")},
                "kafka": {"running": kafka_ok or self._is_proc_alive("kafka"), "proc_alive": self._is_proc_alive("kafka")},
            },
            "urls": {
                "spark_ui": f"http://{host}:8080",
                "worker_ui": f"http://{'127.0.0.1' if role == 'Standalone' else local_ip}:8081",
                "spark_master_rpc": f"spark://{host}:7077",
                "jupyter_url": f"http://{host}:8888/lab?token={token}",
                "kafka_bootstrap": f"{host}:9092",
            },
            "pyspark_snippet": pyspark_snippet,
            "cluster_summary": {
                "workers_count": len(workers),
                "total_cores": total_cores,
                "total_memory_mb": total_memory_mb,
                "workers": workers,
            },
        }