import ipaddress
import json
import os
import platform
import socket
import subprocess
import time
import urllib.request
import psutil


CLUSTER_PORTS = [
    {"port": 9000, "name": "Control Panel", "service": "system", "type": "Web UI", "desc": "Dashboard Flask ini"},
    {"port": 7077, "name": "Spark Master RPC", "service": "spark_master", "type": "RPC / Socket", "desc": "Koneksi Worker & PySpark (bukan browser)"},
    {"port": 8080, "name": "Spark Master UI", "service": "spark_master", "type": "Web UI", "desc": "Monitoring cluster & worker"},
    {"port": 7078, "name": "Spark Worker RPC", "service": "spark_worker", "type": "RPC / Socket", "desc": "Komunikasi proses Worker"},
    {"port": 8081, "name": "Spark Worker UI", "service": "spark_worker", "type": "Web UI", "desc": "Monitoring Worker lokal"},
    {"port": 8888, "name": "JupyterLab", "service": "jupyter", "type": "Web UI", "desc": "Notebook PySpark & Kafka"},
    {"port": 9092, "name": "Kafka Broker", "service": "kafka", "type": "RPC / Socket", "desc": "Bootstrap server client Kafka"},
    {"port": 9093, "name": "Kafka Controller", "service": "kafka", "type": "RPC / Socket", "desc": "Internal KRaft quorum"},
    {"port": 7001, "name": "Spark Driver", "service": "jupyter", "type": "RPC / Socket", "desc": "Aktif saat notebook Spark jalan"},
    {"port": 7002, "name": "Spark BlockMgr", "service": "jupyter", "type": "RPC / Socket", "desc": "Transfer data executor Spark"},
]

CLUSTER_PORT_MAP = {item["port"]: item for item in CLUSTER_PORTS}


def get_local_ips() -> list[str]:
    """Mengambil daftar alamat IPv4 LAN aktif pada perangkat ini."""
    ips: list[str] = []

    def add_ip(value: str) -> None:
        try:
            addr = ipaddress.ip_address(value.strip())
        except ValueError:
            return
        if (
            isinstance(addr, ipaddress.IPv4Address)
            and not addr.is_loopback
            and not addr.is_link_local
            and not addr.is_unspecified
        ):
            s = str(addr)
            if s not in ips:
                ips.append(s)

    for target in (("8.8.8.8", 80), ("10.255.255.255", 1)):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.connect(target)
                add_ip(sock.getsockname()[0])
        except OSError:
            pass

    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            add_ip(info[4][0])
    except OSError:
        pass

    if os.name != "nt":
        try:
            proc = subprocess.run(["hostname", "-I"], capture_output=True, text=True, timeout=2)
            if proc.returncode == 0:
                for token in proc.stdout.split():
                    add_ip(token)
        except Exception:
            pass

    return ips or ["127.0.0.1"]


def check_tcp_port(host: str, port: int, timeout: float = 1.0) -> bool:
    if not host:
        return False
    try:
        with socket.create_connection((host.strip(), int(port)), timeout=timeout):
            return True
    except OSError:
        return False


def fetch_spark_master_json(host: str, port: int = 8080, timeout: float = 1.0) -> dict | None:
    if not host:
        return None
    url = f"http://{host.strip()}:{int(port)}/json/"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            if resp.status != 200:
                return None
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


def _safe_proc_name(pid: int | None) -> str:
    if not pid:
        return "-"
    try:
        return psutil.Process(pid).name()
    except Exception:
        return f"pid:{pid}"


def inspect_cluster_ports(managed_pids: set[int] | None = None) -> list[dict]:
    """Memeriksa seluruh port cluster beserta bind address, PID, dan deteksi konflik."""
    managed = set(managed_pids or set())
    managed.add(os.getpid())

    listeners: dict[int, dict] = {}
    try:
        for conn in psutil.net_connections(kind="inet"):
            if conn.status != psutil.CONN_LISTEN or not conn.laddr:
                continue
            port = conn.laddr.port
            if port not in CLUSTER_PORT_MAP:
                continue
            pid = conn.pid
            # Prioritaskan entry yang memiliki PID atau bind 0.0.0.0
            if port not in listeners or (listeners[port]["pid"] is None and pid is not None):
                listeners[port] = {
                    "bind": conn.laddr.ip or "0.0.0.0",
                    "pid": pid,
                    "process": _safe_proc_name(pid),
                }
    except Exception:
        pass

    results = []
    for meta in CLUSTER_PORTS:
        port = meta["port"]
        info = listeners.get(port)

        if info:
            pid = info["pid"]
            is_managed = (pid in managed) if pid is not None else (port == 9000)
            status = "LISTEN" if is_managed or pid is None else "CONFLICT"
            results.append({
                **meta,
                "status": status,
                "bind": info["bind"],
                "pid": pid,
                "process": info["process"],
                "is_managed": is_managed,
            })
        else:
            # Fallback TCP check jika psutil tidak punya izin baca socket proses lain
            if check_tcp_port("127.0.0.1", port, timeout=0.15):
                results.append({
                    **meta,
                    "status": "LISTEN",
                    "bind": "127.0.0.1",
                    "pid": None,
                    "process": "unknown",
                    "is_managed": port == 9000,
                })
            else:
                results.append({
                    **meta,
                    "status": "CLOSED",
                    "bind": "-",
                    "pid": None,
                    "process": "-",
                    "is_managed": False,
                })
    return results


def get_live_connections(limit: int = 80) -> list[dict]:
    """Menampilkan koneksi TCP aktif (komunikasi antar node/client) pada port cluster."""
    rows = []
    try:
        for conn in psutil.net_connections(kind="inet"):
            if conn.status == psutil.CONN_LISTEN or not conn.laddr:
                continue
            lport = conn.laddr.port
            rport = conn.raddr.port if conn.raddr else None

            matched_port = None
            direction = "INBOUND"
            if lport in CLUSTER_PORT_MAP:
                matched_port = lport
                direction = "INBOUND"
            elif rport in CLUSTER_PORT_MAP:
                matched_port = rport
                direction = "OUTBOUND"

            if matched_port is None:
                continue

            meta = CLUSTER_PORT_MAP[matched_port]
            rows.append({
                "service": meta["name"],
                "port": matched_port,
                "direction": direction,
                "local": f"{conn.laddr.ip}:{lport}",
                "remote": f"{conn.raddr.ip}:{rport}" if conn.raddr else "-",
                "status": conn.status,
                "pid": conn.pid,
                "process": _safe_proc_name(conn.pid),
            })
    except Exception:
        pass

    # Urutkan ESTABLISHED paling atas
    rows.sort(key=lambda x: (0 if x["status"] == "ESTABLISHED" else 1, x["port"]))
    return rows[:limit]


def kill_process_by_pid(pid: int) -> tuple[bool, str]:
    """Menghentikan proses berdasarkan PID (aman dari mematikan aplikasi sendiri)."""
    if pid == os.getpid():
        return False, "Tidak dapat mematikan proses Control Panel sendiri lewat Kill PID."
    try:
        proc = psutil.Process(pid)
        name = proc.name()
        for child in proc.children(recursive=True):
            try:
                child.terminate()
            except Exception:
                pass
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except psutil.TimeoutExpired:
            proc.kill()
        return True, f"Proses {name} (PID {pid}) berhasil dihentikan."
    except psutil.NoSuchProcess:
        return False, f"PID {pid} sudah tidak aktif."
    except psutil.AccessDenied:
        return False, f"Akses ditolak untuk menghentikan PID {pid} (butuh izin administrator/sudo)."
    except Exception as exc:
        return False, f"Gagal menghentikan PID {pid}: {exc}"


def test_master_connectivity(master_ip: str) -> list[dict]:
    """Menguji keterjangkauan TCP dan latency (ms) dari perangkat ini ke Master."""
    host = (master_ip or "").strip()
    targets = [
        (7077, "Spark Master RPC", "Wajib terbuka untuk Worker & PySpark"),
        (8080, "Spark Master UI", "Monitoring Web UI Spark"),
        (8888, "JupyterLab", "Akses Notebook bersama"),
        (9092, "Kafka Broker", "Koneksi Producer & Consumer"),
    ]
    results = []
    for port, name, hint in targets:
        start = time.perf_counter()
        ok = False
        err = ""
        try:
            with socket.create_connection((host, port), timeout=1.5):
                ok = True
        except OSError as exc:
            err = str(exc)
        latency_ms = round((time.perf_counter() - start) * 1000, 1)
        results.append({
            "port": port,
            "name": name,
            "ok": ok,
            "latency_ms": latency_ms if ok else None,
            "hint": "Terhubung" if ok else (err or "Port tertutup / diblokir firewall"),
            "desc": hint,
        })
    return results


def get_system_metrics() -> dict:
    mem = psutil.virtual_memory()
    return {
        "cpu_percent": round(psutil.cpu_percent(interval=None), 1),
        "cpu_cores": psutil.cpu_count(logical=True) or 2,
        "ram_percent": round(mem.percent, 1),
        "ram_used_gb": round(mem.used / (1024**3), 1),
        "ram_total_gb": round(mem.total / (1024**3), 1),
        "os_name": platform.system(),
        "hostname": socket.gethostname(),
    }


def get_firewall_commands() -> dict:
    ports = "7077, 8080, 8081, 8888, 9092, 7001, 7002"
    return {
        "current_os": platform.system(),
        "ports": ports,
        "fedora": (
            "sudo firewall-cmd --add-port=7077/tcp --add-port=8080/tcp "
            "--add-port=8081/tcp --add-port=8888/tcp --add-port=9092/tcp "
            "--add-port=7001-7002/tcp --permanent && sudo firewall-cmd --reload"
        ),
        "windows": (
            'New-NetFirewallRule -DisplayName "BigData Native Cluster" '
            "-Direction Inbound -Protocol TCP "
            "-LocalPort 7077,8080,8081,8888,9092,7001,7002 -Action Allow"
        ),
        "macos": (
            "Buka System Settings -> Network -> Firewall -> Options, "
            "lalu pastikan izin koneksi masuk (Allow incoming connections) aktif untuk Java & Python."
        ),
    }