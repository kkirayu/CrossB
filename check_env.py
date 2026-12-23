#!/usr/bin/env python3
"""Preflight check lintas OS (Linux / Windows / macOS / WSL2) untuk Big Data Native.

Menggunakan 100% Python standard library agar tetap bisa dijalankan
sebelum semua dependency terpasang.

Contoh pakai:
    python check_env.py
    python check_env.py --json
    python check_env.py --strict
"""

from __future__ import annotations

import argparse
import importlib
import importlib.metadata
import json
import os
import platform
import re
import shutil
import socket
import subprocess
import sys
from pathlib import Path
from typing import Any


if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


STATUS_OK = "OK"
STATUS_WARN = "WARN"
STATUS_FAIL = "FAIL"
STATUS_INFO = "INFO"

SECRET_KEY_RE = re.compile(r"(KEY|TOKEN|SECRET|PASSWORD)$", re.IGNORECASE)

SERVICE_PORTS = [
    (7077, "Spark Master RPC"),
    (8080, "Spark Master Web UI"),
    (8081, "Spark Worker Web UI"),
    (9092, "Apache Kafka"),
    (8888, "JupyterLab"),
    (11434, "Ollama API"),
]

APP_PORTS = [
    (4040, "Spark App UI"),
    (7001, "Spark Driver (default)"),
]

PACKAGES_REQUIRED = ["setuptools", "packaging", "pandas", "pyarrow", "numpy", "pyspark"]
PACKAGES_OPTIONAL = ["dotenv", "jupyterlab", "ipykernel"]


def add_result(
    results: list[dict[str, str]],
    category: str,
    name: str,
    status: str,
    detail: str,
    hint: str = "",
) -> None:
    results.append(
        {
            "category": category,
            "name": name,
            "status": status,
            "detail": detail,
            "hint": hint,
        }
    )


def detect_wsl() -> bool:
    if platform.system() != "Linux":
        return False
    try:
        return "microsoft" in Path("/proc/version").read_text(encoding="utf-8", errors="ignore").lower()
    except OSError:
        return False


def parse_env_file(env_path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    if not env_path.is_file():
        return data
    for raw in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        data[key.strip()] = val.strip().strip('"').strip("'")
    return data


def mask_value(key: str, value: str) -> str:
    if not value:
        return "(kosong)"
    if SECRET_KEY_RE.search(key):
        return f"*** (terisi, {len(value)} karakter)"
    return value


def check_port_open(host: str, port: int, timeout: float = 0.25) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def parse_java_major(output: str) -> int | None:
    match = re.search(r'version\s+"(\d+)(?:\.(\d+))?', output)
    if not match:
        return None
    first = int(match.group(1))
    second = int(match.group(2)) if match.group(2) else 0
    return second if first == 1 else first


def parse_spark_release(spark_home: Path) -> str | None:
    rel = spark_home / "RELEASE"
    if not rel.is_file():
        return None
    txt = rel.read_text(encoding="utf-8", errors="ignore")
    m = re.search(r"\bSpark\s+(\d+\.\d+\.\d+)\b", txt)
    return m.group(1) if m else None


def run_checks() -> dict[str, Any]:
    results: list[dict[str, str]] = []
    os_name = platform.system()
    arch = platform.machine()
    is_wsl = detect_wsl()
    cwd = Path.cwd().resolve()
    env_vals = parse_env_file(cwd / ".env")
    versions_vals = parse_env_file(cwd / "versions.env")

    # 1. Sistem & Path
    os_label = f"{os_name} ({platform.release()}) | {arch}" + (" [WSL2]" if is_wsl else "")
    add_result(results, "Sistem", "OS & Arsitektur", STATUS_INFO, os_label)

    if os_name == "Windows" and " " in str(cwd):
        add_result(
            results,
            "Sistem",
            "Lokasi Folder Proyek",
            STATUS_WARN,
            f"Path mengandung spasi: {cwd}",
            "Skrip .bat Spark/Kafka di Windows rawan gagal jika path ada spasi; pindahkan ke mis. C:\\bigdata\\.",
        )
    else:
        add_result(results, "Sistem", "Lokasi Folder Proyek", STATUS_OK, str(cwd))

    tools_dir = cwd / ".tools"
    if tools_dir.is_dir():
        items = [p.name for p in sorted(tools_dir.iterdir()) if p.name != "downloads"]
        add_result(
            results,
            "Sistem",
            "Folder .tools (Lokal)",
            STATUS_INFO,
            ", ".join(items) if items else "Ada (kosong)",
        )

    # 2. Python & Virtual Environment
    py_ver = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    in_venv = sys.prefix != sys.base_prefix
    target_py = versions_vals.get("PYTHON_VERSION", "")
    py_ok = sys.version_info >= (3, 10)
    if target_py and f"{sys.version_info.major}.{sys.version_info.minor}" != target_py:
        add_result(
            results,
            "Python",
            "Versi Python",
            STATUS_WARN,
            f"{py_ver} (target versions.env: {target_py}) ({sys.executable})",
            f"Disarankan memakai Python {target_py} agar seragam di semua laptop cluster.",
        )
    else:
        add_result(
            results,
            "Python",
            "Versi Python",
            STATUS_OK if py_ok else STATUS_WARN,
            f"{py_ver} ({sys.executable})",
            "Pastikan versi minor (mis. 3.11 atau 3.12) sama persis di semua laptop cluster."
            if py_ok
            else "Disarankan Python 3.11 atau 3.12.",
        )

    if in_venv:
        add_result(results, "Python", "Virtual Environment", STATUS_OK, f"Aktif ({sys.prefix})")
    else:
        add_result(
            results,
            "Python",
            "Virtual Environment",
            STATUS_WARN,
            f"Memakai Python sistem ({sys.prefix})",
            "Aktifkan .venv terlebih dahulu sebelum menjalankan notebook atau install paket.",
        )

    py_utf8 = os.environ.get("PYTHONUTF8") or env_vals.get("PYTHONUTF8")
    if os_name == "Windows" and py_utf8 != "1":
        add_result(
            results,
            "Python",
            "PYTHONUTF8",
            STATUS_WARN,
            f"Bernilai '{py_utf8 or '(tidak diset)'}'",
            "Setel PYTHONUTF8=1 di Windows agar pembacaan/penulisan file memakai UTF-8.",
        )
    else:
        add_result(results, "Python", "PYTHONUTF8", STATUS_OK, py_utf8 or "default (biasanya UTF-8)")

    pyspark_py = os.environ.get("PYSPARK_PYTHON") or env_vals.get("PYSPARK_PYTHON", "")
    if pyspark_py:
        if Path(pyspark_py).is_file():
            add_result(results, "Python", "PYSPARK_PYTHON", STATUS_OK, pyspark_py)
        else:
            add_result(
                results,
                "Python",
                "PYSPARK_PYTHON",
                STATUS_WARN,
                f"Tidak ditemukan: {pyspark_py}",
                "Jalankan `python configure_env.py` agar PYSPARK_PYTHON mengarah ke .venv aktif.",
            )

    try:
        importlib.import_module("distutils.version")
        add_result(results, "Python", "Kompatibilitas distutils", STATUS_OK, "Tersedia (native atau via setuptools)")
    except ImportError:
        if sys.version_info >= (3, 12):
            add_result(
                results,
                "Python",
                "Kompatibilitas distutils",
                STATUS_FAIL,
                "Tidak ditemukan di Python 3.12+",
                "Jalankan `python -m pip install setuptools` atau `uv pip install --python .venv setuptools`.",
            )
        else:
            add_result(results, "Python", "Kompatibilitas distutils", STATUS_WARN, "Tidak ditemukan")

    # 3. Java & JDK
    java_exe = "java.exe" if os_name == "Windows" else "java"
    javac_exe = "javac.exe" if os_name == "Windows" else "javac"
    env_java_home = os.environ.get("JAVA_HOME", "")
    file_java_home = env_vals.get("JAVA_HOME", "")
    active_java_home = env_java_home or file_java_home

    if env_java_home and Path(env_java_home).is_dir():
        add_result(results, "Java", "JAVA_HOME", STATUS_OK, env_java_home)
    elif file_java_home and Path(file_java_home).is_dir():
        add_result(
            results,
            "Java",
            "JAVA_HOME",
            STATUS_OK,
            f"{file_java_home} (dari .env — re-aktifkan .venv untuk export ke shell)",
        )
    elif active_java_home:
        add_result(
            results,
            "Java",
            "JAVA_HOME",
            STATUS_WARN,
            f"Folder tidak ditemukan: {active_java_home}",
            "Jalankan ulang skrip setup atau perbarui JAVA_HOME di .env via `python configure_env.py`.",
        )
    else:
        add_result(
            results,
            "Java",
            "JAVA_HOME",
            STATUS_WARN,
            "Tidak diset",
            "Disarankan menyetel JAVA_HOME ke JDK 17 (LTS) agar Spark & Kafka konsisten.",
        )

    java_bin = None
    if active_java_home and (Path(active_java_home) / "bin" / java_exe).is_file():
        java_bin = str(Path(active_java_home) / "bin" / java_exe)
    else:
        java_bin = shutil.which("java")

    if java_bin:
        try:
            proc = subprocess.run([java_bin, "-version"], capture_output=True, text=True, timeout=5)
            out = (proc.stderr or proc.stdout or "").strip()
            first_line = out.splitlines()[0] if out else "unknown"
            major = parse_java_major(out)
            if major in (11, 17):
                add_result(results, "Java", "java -version", STATUS_OK, f"{first_line} (JDK {major})")
            elif major is not None:
                add_result(
                    results,
                    "Java",
                    "java -version",
                    STATUS_WARN,
                    f"{first_line} (JDK {major})",
                    "JDK 17 (LTS) paling kompatibel untuk Spark 3.5.x; jalankan skrip setup atau arahkan JAVA_HOME ke JDK 17.",
                )
            else:
                add_result(results, "Java", "java -version", STATUS_INFO, first_line)
        except Exception as exc:
            add_result(results, "Java", "java -version", STATUS_WARN, f"Gagal membaca versi Java: {exc}")
    else:
        add_result(
            results,
            "Java",
            "java -version",
            STATUS_FAIL,
            "Perintah `java` tidak ditemukan",
            "Jalankan skrip setup otomatis (setup_windows.bat / setup_unix.sh) untuk mengunduh JDK 17.",
        )

    javac_bin = None
    if active_java_home and (Path(active_java_home) / "bin" / javac_exe).is_file():
        javac_bin = str(Path(active_java_home) / "bin" / javac_exe)
    else:
        javac_bin = shutil.which("javac")
    if javac_bin:
        try:
            proc = subprocess.run([javac_bin, "-version"], capture_output=True, text=True, timeout=5)
            jline = ((proc.stdout or "") + (proc.stderr or "")).strip().splitlines()[0]
            add_result(results, "Java", "javac -version", STATUS_OK, jline)
        except Exception:
            add_result(results, "Java", "javac -version", STATUS_INFO, "Ditemukan")
    else:
        add_result(
            results,
            "Java",
            "javac -version",
            STATUS_INFO,
            "Tidak ditemukan (pastikan JDK penuh terpasang, bukan hanya JRE)",
        )

    # 4. Binary Apache Spark & Hadoop (Windows)
    submit_exe = "spark-submit.cmd" if os_name == "Windows" else "spark-submit"
    env_spark_home = os.environ.get("SPARK_HOME", "")
    file_spark_home = env_vals.get("SPARK_HOME", "")
    active_spark_home = env_spark_home or file_spark_home
    spark_release_ver = None

    if active_spark_home:
        sh_path = Path(active_spark_home)
        submit_path = sh_path / "bin" / submit_exe
        if submit_path.is_file():
            spark_release_ver = parse_spark_release(sh_path)
            suffix = f" (Spark {spark_release_ver})" if spark_release_ver else ""
            note = " (dari .env)" if not env_spark_home else ""
            add_result(results, "Spark", "SPARK_HOME", STATUS_OK, f"{sh_path}{suffix}{note}")
        else:
            add_result(
                results,
                "Spark",
                "SPARK_HOME",
                STATUS_WARN,
                f"spark-submit tidak ditemukan di {sh_path}",
                "Jalankan skrip setup untuk mengunduh/mengekstrak ulang binary Apache Spark.",
            )
    else:
        add_result(
            results,
            "Spark",
            "SPARK_HOME",
            STATUS_INFO,
            "Belum diset (opsional jika hanya memakai runtime bawaan paket pip `pyspark`)",
            "Jalankan setup_windows.bat / setup_unix.sh untuk memasang binary Spark standalone.",
        )

    if os_name == "Windows" and not is_wsl:
        hadoop_home = os.environ.get("HADOOP_HOME", "") or env_vals.get("HADOOP_HOME", "")
        winutils = Path(hadoop_home) / "bin" / "winutils.exe" if hadoop_home else None
        if winutils and winutils.is_file():
            add_result(results, "Windows", "HADOOP_HOME / winutils.exe", STATUS_OK, str(winutils))
        else:
            add_result(
                results,
                "Windows",
                "HADOOP_HOME / winutils.exe",
                STATUS_WARN,
                "Belum diset / winutils.exe tidak ditemukan",
                "Untuk menulis file lokal dari Spark di native Windows dibutuhkan winutils.exe & hadoop.dll (lihat .tools\\hadoop\\README_WINUTILS.txt), atau gunakan WSL2 Ubuntu.",
            )

    # 5. Paket Python & kecocokan versi Spark
    meta_map = {"dotenv": "python-dotenv"}
    pyspark_ver = None
    for mod in PACKAGES_REQUIRED + PACKAGES_OPTIONAL:
        is_req = mod in PACKAGES_REQUIRED
        dist_name = meta_map.get(mod, mod)
        try:
            importlib.import_module(mod)
            try:
                ver = importlib.metadata.version(dist_name)
            except importlib.metadata.PackageNotFoundError:
                ver = "terpasang"
            if mod == "pyspark":
                pyspark_ver = ver
            add_result(results, "Paket", dist_name, STATUS_OK, f"v{ver}")
        except ImportError:
            add_result(
                results,
                "Paket",
                dist_name,
                STATUS_WARN if is_req else STATUS_INFO,
                "Belum terpasang" + (" (opsional)" if not is_req else ""),
                f"Jalankan `python -m pip install {dist_name}` atau `uv pip install --python .venv {dist_name}`."
                if mod != "pyspark"
                else "Pasang pyspark sesuai versi Apache Spark Master/Worker.",
            )

    if spark_release_ver and pyspark_ver and pyspark_ver != "terpasang":
        if spark_release_ver == pyspark_ver:
            add_result(results, "Spark", "Sinkronisasi Versi", STATUS_OK, f"SPARK_HOME ({spark_release_ver}) == pyspark ({pyspark_ver})")
        else:
            add_result(
                results,
                "Spark",
                "Sinkronisasi Versi",
                STATUS_WARN,
                f"SPARK_HOME ({spark_release_ver}) != pyspark ({pyspark_ver})",
                "Samakan versi binary Spark dan PySpark (atur di versions.env) untuk mencegah error serialisasi/RPC.",
            )

    try:
        importlib.import_module("pip")
        add_result(results, "Paket", "pip", STATUS_OK, "Tersedia")
    except ImportError:
        add_result(
            results,
            "Paket",
            "pip",
            STATUS_INFO,
            "Tidak ada di env ini (umum jika .venv dibuat dengan `uv` tanpa `--seed`)",
            "Gunakan `uv pip install ...` atau jalankan `python -m ensurepip --upgrade`.",
        )

    # 6. File konfigurasi (.env)
    env_path = cwd / ".env"
    env_example_path = cwd / ".env.example"
    if env_path.is_file():
        preview = ", ".join(
            f"{k}={mask_value(k, v)}"
            for k, v in env_vals.items()
            if k in {
                "NETWORK_PROFILE", "SPARK_MASTER", "SPARK_DRIVER_HOST", "SPARK_CORES_MAX",
                "KAFKA_BOOTSTRAP_SERVERS", "LLM_PROVIDER",
                "GROQ_API_KEY", "OPENROUTER_API_KEY", "DEEPSEEK_API_KEY",
            }
        )
        add_result(results, "Konfigurasi", ".env", STATUS_OK, preview or f"Ditemukan ({len(env_vals)} kunci)")
    elif env_example_path.is_file():
        add_result(
            results,
            "Konfigurasi",
            ".env",
            STATUS_INFO,
            "Belum dibuat (tersedia .env.example)",
            "Jalankan `python configure_env.py` untuk membuat .env otomatis.",
        )
    else:
        add_result(results, "Konfigurasi", ".env", STATUS_INFO, "Tidak ditemukan")

    # 7. Status Port Lokal (127.0.0.1)
    for port, label in SERVICE_PORTS:
        active = check_port_open("127.0.0.1", port)
        add_result(
            results,
            "Port",
            f"{port} ({label})",
            STATUS_INFO,
            "AKTIF (mendengarkan)" if active else "kosong (belum berjalan)",
        )
    for port, label in APP_PORTS:
        active = check_port_open("127.0.0.1", port)
        add_result(
            results,
            "Port",
            f"{port} ({label})",
            STATUS_WARN if active else STATUS_OK,
            "DIPAKAI — potensi bentrok notebook!" if active else "kosong (siap dipakai)",
            "Jalankan `python clean_stop.py` atau Shut Down kernel lama jika tidak sengaja aktif."
            if active
            else "",
        )

    # 8. Tailscale (opsional)
    ts_bin = shutil.which("tailscale")
    if ts_bin:
        try:
            proc = subprocess.run([ts_bin, "ip", "-4"], capture_output=True, text=True, timeout=4)
            ip = proc.stdout.strip().splitlines()[0] if proc.returncode == 0 and proc.stdout.strip() else ""
            if ip:
                add_result(results, "Jaringan", "Tailscale IPv4", STATUS_OK, ip)
            else:
                add_result(results, "Jaringan", "Tailscale", STATUS_INFO, "Terpasang tetapi belum aktif / belum login")
        except Exception as exc:
            add_result(results, "Jaringan", "Tailscale", STATUS_INFO, f"Gagal cek status: {exc}")
    else:
        add_result(results, "Jaringan", "Tailscale", STATUS_INFO, "Tidak terpasang (opsional untuk lintas Wi-Fi)")

    summary = {
        STATUS_OK: sum(1 for r in results if r["status"] == STATUS_OK),
        STATUS_WARN: sum(1 for r in results if r["status"] == STATUS_WARN),
        STATUS_FAIL: sum(1 for r in results if r["status"] == STATUS_FAIL),
        STATUS_INFO: sum(1 for r in results if r["status"] == STATUS_INFO),
    }

    return {
        "os": os_name,
        "arch": arch,
        "is_wsl": is_wsl,
        "python": py_ver,
        "summary": summary,
        "checks": results,
    }


def print_report(report: dict[str, Any]) -> None:
    print("=" * 72)
    print("  BIG DATA NATIVE — PREFLIGHT CHECK (check_env.py)")
    print("=" * 72)
    last_cat = None
    for item in report["checks"]:
        if item["category"] != last_cat:
            print("")
            print(f"[{item['category']}]")
            last_cat = item["category"]
        badge = f"[{item['status']:<4}]"
        print(f"  {badge} {item['name']}: {item['detail']}")
        if item["hint"]:
            print(f"         -> Saran: {item['hint']}")
    s = report["summary"]
    print("")
    print("-" * 72)
    print(f"  Ringkasan: {s[STATUS_OK]} OK | {s[STATUS_WARN]} WARN | {s[STATUS_FAIL]} FAIL | {s[STATUS_INFO]} INFO")
    if s[STATUS_FAIL] > 0:
        print("  Tindakan : Perbaiki item [FAIL] terlebih dahulu sebelum menyalakan cluster.")
    elif s[STATUS_WARN] > 0:
        print("  Tindakan : Periksa item [WARN] agar tidak terjadi error saat runtime.")
    else:
        print("  Tindakan : Lingkungan siap digunakan.")
    print("-" * 72)


def main() -> int:
    parser = argparse.ArgumentParser(description="Preflight check lintas OS untuk Big Data Native.")
    parser.add_argument("--json", action="store_true", help="Cetak hasil dalam format JSON.")
    parser.add_argument("--strict", action="store_true", help="Exit code 1 jika ada item FAIL.")
    args = parser.parse_args()

    report = run_checks()
    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        print_report(report)

    if args.strict and report["summary"][STATUS_FAIL] > 0:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
