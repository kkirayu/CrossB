#!/usr/bin/env python3
"""Utilitas lintas OS untuk memeriksa dan menghentikan proses Spark/notebook yang nyangkut.

Default berjalan dalam mode DRY-RUN (hanya menampilkan proses, TIDAK mematikan apapun).
Secara default hanya memindai port driver/UI notebook (7001-7040 & 4040-4045) agar
Spark Master, Worker, Kafka, dan JupyterLab tidak ikut mati tanpa sengaja.

Contoh pakai:
    python clean_stop.py
    python clean_stop.py --kill
    python clean_stop.py --kill --yes
    python clean_stop.py --include-services
"""

from __future__ import annotations

import argparse
import os
import platform
import re
import shutil
import signal
import subprocess
import sys
from typing import Dict, List, Set, Tuple


if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


DEFAULT_APP_PORTS: Set[int] = set(range(7001, 7041)) | set(range(4040, 4046))
SERVICE_PORTS: Set[int] = {7077, 8080, 8081, 9092, 8888}


def _describe_pid_posix(pid: int) -> str:
    try:
        proc = subprocess.run(["ps", "-p", str(pid), "-o", "comm=,args="], capture_output=True, text=True, timeout=3)
        text = proc.stdout.strip()
        return text[:110] if text else "(tidak diketahui)"
    except Exception:
        return "(tidak diketahui)"


def _describe_pid_windows(pid: int) -> str:
    try:
        proc = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
            capture_output=True,
            text=True,
            timeout=4,
        )
        line = proc.stdout.strip().splitlines()[0] if proc.stdout.strip() else ""
        if line and "No tasks" not in line:
            parts = [p.strip('"') for p in line.split('","')]
            return parts[0] if parts else line
    except Exception:
        pass
    return "(tidak diketahui)"


def _scan_posix_lsof(target_ports: Set[int]) -> Dict[int, List[Tuple[int, str]]]:
    found: Dict[int, List[Tuple[int, str]]] = {}
    lsof_bin = shutil.which("lsof")
    if not lsof_bin:
        return found
    try:
        proc = subprocess.run(
            [lsof_bin, "-nP", "-iTCP", "-sTCP:LISTEN", "-F", "pn"],
            capture_output=True,
            text=True,
            timeout=5,
        )
    except Exception:
        return found

    current_pid: int | None = None
    for line in proc.stdout.splitlines():
        if line.startswith("p"):
            try:
                current_pid = int(line[1:])
            except ValueError:
                current_pid = None
        elif line.startswith("n") and current_pid is not None:
            match = re.search(r":(\d+)$", line[1:])
            if match:
                port = int(match.group(1))
                if port in target_ports:
                    entry = (current_pid, _describe_pid_posix(current_pid))
                    found.setdefault(port, [])
                    if entry not in found[port]:
                        found[port].append(entry)
    return found


def _scan_linux_ss(target_ports: Set[int]) -> Dict[int, List[Tuple[int, str]]]:
    found: Dict[int, List[Tuple[int, str]]] = {}
    ss_bin = shutil.which("ss")
    if not ss_bin:
        return found
    try:
        proc = subprocess.run([ss_bin, "-ltnp"], capture_output=True, text=True, timeout=5)
    except Exception:
        return found

    for line in proc.stdout.splitlines():
        port_match = re.search(r":(\d+)\s+\S+\s+users:\(", line)
        if not port_match:
            continue
        port = int(port_match.group(1))
        if port not in target_ports:
            continue
        for pid_s in re.findall(r"pid=(\d+)", line):
            pid = int(pid_s)
            entry = (pid, _describe_pid_posix(pid))
            found.setdefault(port, [])
            if entry not in found[port]:
                found[port].append(entry)
    return found


def _scan_windows_netstat(target_ports: Set[int]) -> Dict[int, List[Tuple[int, str]]]:
    found: Dict[int, List[Tuple[int, str]]] = {}
    try:
        proc = subprocess.run(["netstat", "-ano", "-p", "TCP"], capture_output=True, text=True, timeout=6)
    except Exception:
        return found

    for line in proc.stdout.splitlines():
        if "LISTENING" not in line.upper():
            continue
        parts = line.split()
        if len(parts) < 5:
            continue
        local_addr, pid_s = parts[1], parts[-1]
        match = re.search(r":(\d+)$", local_addr)
        if not match or not pid_s.isdigit():
            continue
        port = int(match.group(1))
        if port not in target_ports:
            continue
        pid = int(pid_s)
        entry = (pid, _describe_pid_windows(pid))
        found.setdefault(port, [])
        if entry not in found[port]:
            found[port].append(entry)
    return found


def scan_listening_ports(target_ports: Set[int]) -> Dict[int, List[Tuple[int, str]]]:
    system = platform.system()
    if system == "Windows":
        return _scan_windows_netstat(target_ports)
    res = _scan_posix_lsof(target_ports)
    if not res and system == "Linux":
        res = _scan_linux_ss(target_ports)
    return res


def terminate_pid(pid: int) -> bool:
    if platform.system() == "Windows":
        proc = subprocess.run(["taskkill", "/PID", str(pid), "/F"], capture_output=True, text=True)
        return proc.returncode == 0
    try:
        os.kill(pid, signal.SIGTERM)
        return True
    except OSError:
        return False


def main() -> int:
    parser = argparse.ArgumentParser(description="Cek & hentikan proses Spark driver/UI yang masih mengunci port.")
    parser.add_argument("--kill", action="store_true", help="Hentikan PID yang ditemukan (default hanya dry-run).")
    parser.add_argument("--yes", action="store_true", help="Lewati prompt konfirmasi saat memakai --kill.")
    parser.add_argument(
        "--include-services",
        action="store_true",
        help="Sertakan port layanan utama (7077, 8080, 8081, 9092, 8888).",
    )
    args = parser.parse_args()

    target = set(DEFAULT_APP_PORTS)
    if args.include_services:
        target |= SERVICE_PORTS

    found = scan_listening_ports(target)
    if not found:
        scope = "driver/UI + layanan" if args.include_services else "driver/UI (7001-7040, 4040-4045)"
        print(f"Bersih — tidak ada proses yang mengunci port {scope}.")
        return 0

    print("Proses aktif yang terdeteksi:")
    unique_pids: Set[int] = set()
    for port in sorted(found):
        for pid, desc in found[port]:
            unique_pids.add(pid)
            tag = " [LAYANAN]" if port in SERVICE_PORTS else " [APP/DRIVER]"
            print(f"  Port {port:<5}{tag} -> PID {pid:<7} | {desc}")

    if not args.kill:
        print("")
        print("Mode dry-run: tidak ada proses yang dihentikan.")
        print("Tambahkan `--kill` untuk menghentikan PID di atas (disarankan: Shut Down kernel dulu di JupyterLab).")
        return 0

    if not args.yes:
        print("")
        ans = input(f"Hentikan {len(unique_pids)} proses di atas? [y/N]: ").strip().lower()
        if ans not in ("y", "yes", "ya"):
            print("Dibatalkan.")
            return 0

    for pid in sorted(unique_pids):
        if pid == os.getpid():
            continue
        ok = terminate_pid(pid)
        status = "BERHASIL dihentikan" if ok else "GAGAL dihentikan (cek hak akses/sudo)"
        print(f"  PID {pid}: {status}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
