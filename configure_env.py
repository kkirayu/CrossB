#!/usr/bin/env python3
"""Konfigurator lintas OS untuk .env, hook aktivasi .venv, dan verifikasi SHA-512.

100% Python standard library — aman dijalankan sebelum semua paket terpasang.

Contoh pakai:
    python configure_env.py
    python configure_env.py --profile tailscale
    python configure_env.py --java-home .tools/jdk-17 --spark-home .tools/spark-3.5.3-bin-hadoop3
    python configure_env.py --dry-run
    python configure_env.py --verify-sha512 .tools/downloads/spark.tgz .tools/downloads/spark.tgz.sha512
"""

from __future__ import annotations

import argparse
import hashlib
import os
import platform
import re
import shutil
import subprocess
import sys
from pathlib import Path


if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


MARKER_START = "# >>> BIGDATA-NATIVE ENV >>>"
MARKER_END = "# <<< BIGDATA-NATIVE ENV <<<"
BAT_MARKER_START = "REM >>> BIGDATA-NATIVE ENV >>>"
BAT_MARKER_END = "REM <<< BIGDATA-NATIVE ENV <<<"


def parse_kv_file(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    if not path.is_file():
        return data
    for raw in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        data[k.strip()] = v.strip().strip('"').strip("'")
    return data


def java_exe_name() -> str:
    return "java.exe" if platform.system() == "Windows" else "java"


def spark_submit_name() -> str:
    return "spark-submit.cmd" if platform.system() == "Windows" else "spark-submit"


def resolve_jdk_home(candidate: Path | None) -> Path | None:
    """Tangani struktur JDK Linux/Windows (bin/java) maupun macOS (Contents/Home/bin/java)."""
    if candidate is None:
        return None
    p = candidate.expanduser().resolve()
    exe = java_exe_name()
    if (p / "bin" / exe).is_file():
        return p
    mac_home = p / "Contents" / "Home"
    if (mac_home / "bin" / exe).is_file():
        return mac_home
    return None


def resolve_spark_home(candidate: Path | None) -> Path | None:
    if candidate is None:
        return None
    p = candidate.expanduser().resolve()
    if (p / "bin" / spark_submit_name()).is_file() or (p / "bin" / "spark-submit").is_file():
        return p
    return None


def detect_local_jdk(project_root: Path) -> Path | None:
    tools_jdk = resolve_jdk_home(project_root / ".tools" / "jdk-17")
    if tools_jdk:
        return tools_jdk
    env_java = os.environ.get("JAVA_HOME", "")
    if env_java:
        resolved = resolve_jdk_home(Path(env_java))
        if resolved:
            return resolved
    return None


def detect_local_spark(project_root: Path, spark_version: str = "") -> Path | None:
    tools_dir = project_root / ".tools"
    if spark_version:
        exact = resolve_spark_home(tools_dir / f"spark-{spark_version}-bin-hadoop3")
        if exact:
            return exact
    if tools_dir.is_dir():
        for child in sorted(tools_dir.glob("spark-*"), reverse=True):
            resolved = resolve_spark_home(child)
            if resolved:
                return resolved
    env_spark = os.environ.get("SPARK_HOME", "")
    if env_spark:
        resolved = resolve_spark_home(Path(env_spark))
        if resolved:
            return resolved
    return None


def detect_local_hadoop(project_root: Path) -> Path | None:
    if platform.system() != "Windows":
        return None
    candidates = [project_root / ".tools" / "hadoop"]
    if os.environ.get("HADOOP_HOME"):
        candidates.insert(0, Path(os.environ["HADOOP_HOME"]))
    for cand in candidates:
        winutils = cand / "bin" / "winutils.exe"
        if winutils.is_file():
            return cand.resolve()
    return None


def detect_tailscale_ip() -> str:
    ts_bin = shutil.which("tailscale")
    if not ts_bin:
        return ""
    try:
        proc = subprocess.run([ts_bin, "ip", "-4"], capture_output=True, text=True, timeout=4)
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip().splitlines()[0].strip()
    except Exception:
        pass
    return ""


def _format_env_value(val: str) -> str:
    """Bungkus dengan tanda kutip jika ada spasi."""
    if not val:
        return ""
    if any(ch.isspace() for ch in val) and not (val.startswith('"') and val.endswith('"')):
        return f'"{val}"'
    return val


def update_env_file(env_path: Path, example_path: Path, updates: dict[str, str], dry_run: bool = False) -> None:
    """Perbarui kunci di .env tanpa menghapus komentar atau API key milik pengguna."""
    if env_path.is_file():
        original_lines = env_path.read_text(encoding="utf-8", errors="ignore").splitlines()
    elif example_path.is_file():
        original_lines = example_path.read_text(encoding="utf-8", errors="ignore").splitlines()
    else:
        original_lines = []

    remaining = dict(updates)
    new_lines: list[str] = []
    key_re = re.compile(r"^(\s*)([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$")

    for line in original_lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            new_lines.append(line)
            continue
        match = key_re.match(line)
        if match and match.group(2) in remaining:
            indent, key = match.group(1), match.group(2)
            new_lines.append(f"{indent}{key}={_format_env_value(remaining.pop(key))}")
        else:
            new_lines.append(line)

    if remaining:
        if new_lines and new_lines[-1].strip() != "":
            new_lines.append("")
        new_lines.append("# --- Auto-configured oleh configure_env.py ---")
        for key, val in remaining.items():
            new_lines.append(f"{key}={_format_env_value(val)}")

    content = "\n".join(new_lines) + "\n"
    if dry_run:
        print(f"[DRY-RUN] Akan memperbarui {env_path}:")
        for k, v in updates.items():
            print(f"  {k}={v}")
        return
    env_path.write_text(content, encoding="utf-8", newline="\n")
    print(f"[OK] File konfigurasi diperbarui: {env_path}")


def _replace_or_append_block(text: str, marker_start: str, marker_end: str, block: str, before_label: str = "") -> str:
    pattern = re.compile(
        re.escape(marker_start) + r".*?" + re.escape(marker_end),
        re.DOTALL,
    )
    if pattern.search(text):
        return pattern.sub(block, text, count=1)

    if before_label:
        idx = text.lower().find(f"\n{before_label.lower()}")
        if idx != -1:
            return text[:idx] + "\n\n" + block + text[idx:]

    sep = "" if text.endswith("\n") else "\n"
    return text + sep + "\n" + block + "\n"


def _sh_quote(val: str) -> str:
    return "'" + val.replace("'", "'\"'\"'") + "'"


def _ps_quote(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def inject_venv_hooks(
    venv_dir: Path,
    java_home: Path | None,
    spark_home: Path | None,
    hadoop_home: Path | None,
    venv_python: Path,
    dry_run: bool = False,
) -> None:
    """Suntikkan variabel env Big Data ke skrip aktivasi .venv secara idempotent."""
    if not venv_dir.is_dir():
        print(f"[INFO] Folder .venv tidak ditemukan di {venv_dir}; lewati hook aktivasi.")
        return

    # 1. POSIX: .venv/bin/activate (bash / zsh)
    posix_act = venv_dir / "bin" / "activate"
    if posix_act.is_file():
        lines = [MARKER_START]
        if java_home:
            jh = _sh_quote(str(java_home))
            lines.append(f"export JAVA_HOME={jh}")
            lines.append('export PATH="$JAVA_HOME/bin:$PATH"')
        if spark_home:
            sh = _sh_quote(str(spark_home))
            lines.append(f"export SPARK_HOME={sh}")
            lines.append('export PATH="$SPARK_HOME/bin:$PATH"')
        py = _sh_quote(str(venv_python))
        lines.append(f"export PYSPARK_PYTHON={py}")
        lines.append(f"export PYSPARK_DRIVER_PYTHON={py}")
        lines.append(MARKER_END)
        block = "\n".join(lines)
        if dry_run:
            print(f"[DRY-RUN] Akan memperbarui hook aktivasi: {posix_act}")
        else:
            orig = posix_act.read_text(encoding="utf-8", errors="ignore")
            updated = _replace_or_append_block(orig, MARKER_START, MARKER_END, block)
            posix_act.write_text(updated, encoding="utf-8", newline="\n")
            print(f"[OK] Hook aktivasi diperbarui: {posix_act}")

    # 2. Windows PowerShell: .venv/Scripts/Activate.ps1
    ps_act = venv_dir / "Scripts" / "Activate.ps1"
    if ps_act.is_file():
        lines = [MARKER_START]
        lines.append("$env:PYTHONUTF8 = '1'")
        if java_home:
            lines.append(f"$env:JAVA_HOME = {_ps_quote(str(java_home))}")
            lines.append('$env:PATH = "$env:JAVA_HOME\\bin;$env:PATH"')
        if spark_home:
            lines.append(f"$env:SPARK_HOME = {_ps_quote(str(spark_home))}")
            lines.append('$env:PATH = "$env:SPARK_HOME\\bin;$env:PATH"')
        if hadoop_home:
            lines.append(f"$env:HADOOP_HOME = {_ps_quote(str(hadoop_home))}")
            lines.append('$env:PATH = "$env:HADOOP_HOME\\bin;$env:PATH"')
        lines.append(f"$env:PYSPARK_PYTHON = {_ps_quote(str(venv_python))}")
        lines.append(f"$env:PYSPARK_DRIVER_PYTHON = {_ps_quote(str(venv_python))}")
        lines.append(MARKER_END)
        block = "\n".join(lines)
        if dry_run:
            print(f"[DRY-RUN] Akan memperbarui hook aktivasi: {ps_act}")
        else:
            orig = ps_act.read_text(encoding="utf-8", errors="ignore")
            updated = _replace_or_append_block(orig, MARKER_START, MARKER_END, block)
            ps_act.write_text(updated, encoding="utf-8", newline="\r\n")
            print(f"[OK] Hook aktivasi diperbarui: {ps_act}")

    # 3. Windows CMD: .venv/Scripts/activate.bat
    bat_act = venv_dir / "Scripts" / "activate.bat"
    if bat_act.is_file():
        lines = [BAT_MARKER_START]
        lines.append('set "PYTHONUTF8=1"')
        if java_home:
            lines.append(f'set "JAVA_HOME={java_home}"')
            lines.append('set "PATH=%JAVA_HOME%\\bin;%PATH%"')
        if spark_home:
            lines.append(f'set "SPARK_HOME={spark_home}"')
            lines.append('set "PATH=%SPARK_HOME%\\bin;%PATH%"')
        if hadoop_home:
            lines.append(f'set "HADOOP_HOME={hadoop_home}"')
            lines.append('set "PATH=%HADOOP_HOME%\\bin;%PATH%"')
        lines.append(f'set "PYSPARK_PYTHON={venv_python}"')
        lines.append(f'set "PYSPARK_DRIVER_PYTHON={venv_python}"')
        lines.append(BAT_MARKER_END)
        block = "\r\n".join(lines)
        if dry_run:
            print(f"[DRY-RUN] Akan memperbarui hook aktivasi: {bat_act}")
        else:
            orig = bat_act.read_text(encoding="utf-8", errors="ignore")
            updated = _replace_or_append_block(orig, BAT_MARKER_START, BAT_MARKER_END, block, before_label=":END")
            bat_act.write_text(updated, encoding="utf-8", newline="\r\n")
            print(f"[OK] Hook aktivasi diperbarui: {bat_act}")


def verify_sha512(target_file: Path, sha_file: Path) -> int:
    """Verifikasi checksum SHA-512 lintas OS (mendukung format gpg --print-md & sha512sum)."""
    if not target_file.is_file():
        print(f"[FAIL] File target tidak ditemukan: {target_file}")
        return 2
    if not sha_file.is_file():
        print(f"[FAIL] File checksum tidak ditemukan: {sha_file}")
        return 2

    raw = sha_file.read_text(encoding="utf-8", errors="ignore").strip()
    if ":" in raw:
        expected_part = raw.split(":", 1)[1]
    else:
        expected_part = raw.split()[0] if raw.split() else ""
    expected_hex = re.sub(r"[^0-9a-fA-F]", "", expected_part).lower()

    if len(expected_hex) != 128:
        print(f"[WARN] Format checksum SHA-512 tidak dikenali ({len(expected_hex)} hex char). Lewati verifikasi.")
        return 0

    digest = hashlib.sha512()
    with target_file.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    actual_hex = digest.hexdigest().lower()

    if actual_hex == expected_hex:
        print(f"[OK] SHA-512 cocok untuk {target_file.name}")
        return 0
    print(f"[FAIL] SHA-512 TIDAK cocok untuk {target_file.name}!")
    print(f"  Expected: {expected_hex[:32]}...")
    print(f"  Actual  : {actual_hex[:32]}...")
    return 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Konfigurasi .env & hook .venv lintas OS untuk Big Data Native.")
    parser.add_argument("--project-root", default=".", help="Lokasi root proyek (default: folder aktif).")
    parser.add_argument("--profile", choices=["local", "tailscale"], default="local", help="Profil jaringan.")
    parser.add_argument("--java-home", default="", help="Override path JAVA_HOME.")
    parser.add_argument("--spark-home", default="", help="Override path SPARK_HOME.")
    parser.add_argument("--hadoop-home", default="", help="Override path HADOOP_HOME (Windows).")
    parser.add_argument("--venv-dir", default=".venv", help="Nama/path folder virtual environment.")
    parser.add_argument("--env-file", default=".env", help="Target file .env.")
    parser.add_argument("--example-file", default=".env.example", help="Template .env.example.")
    parser.add_argument("--no-venv-hook", action="store_true", help="Jangan ubah skrip aktivasi .venv.")
    parser.add_argument("--dry-run", action="store_true", help="Tampilkan rencana tanpa menulis file.")
    parser.add_argument(
        "--verify-sha512",
        nargs=2,
        metavar=("TARGET_FILE", "SHA512_FILE"),
        help="Mode utilitas: verifikasi checksum SHA-512 lalu keluar.",
    )
    args = parser.parse_args()

    if args.verify_sha512:
        return verify_sha512(Path(args.verify_sha512[0]), Path(args.verify_sha512[1]))

    project_root = Path(args.project_root).resolve()
    versions = parse_kv_file(project_root / "versions.env")
    spark_ver = versions.get("SPARK_VERSION", "")

    java_home = resolve_jdk_home(Path(args.java_home)) if args.java_home else detect_local_jdk(project_root)
    spark_home = resolve_spark_home(Path(args.spark_home)) if args.spark_home else detect_local_spark(project_root, spark_ver)
    hadoop_home = Path(args.hadoop_home).resolve() if args.hadoop_home else detect_local_hadoop(project_root)
    if hadoop_home and not (hadoop_home / "bin" / "winutils.exe").is_file():
        hadoop_home = None

    venv_dir = (project_root / args.venv_dir).resolve()
    if platform.system() == "Windows":
        venv_python = venv_dir / "Scripts" / "python.exe"
    else:
        venv_python = venv_dir / "bin" / "python"
    if not venv_python.is_file():
        venv_python = Path(sys.executable).resolve()

    ts_ip = detect_tailscale_ip()
    active_profile = args.profile
    if active_profile == "tailscale" and not ts_ip:
        print("[WARN] Profil 'tailscale' dipilih tetapi IP Tailscale tidak terdeteksi. Fallback ke 'local' (127.0.0.1).")
        active_profile = "local"

    host_ip = ts_ip if active_profile == "tailscale" else "127.0.0.1"

    updates: dict[str, str] = {
        "NETWORK_PROFILE": active_profile,
        "SPARK_MASTER": f"spark://{host_ip}:7077",
        "SPARK_DRIVER_HOST": host_ip,
        "SPARK_LOCAL_IP": host_ip,
        "KAFKA_BOOTSTRAP_SERVERS": f"{host_ip}:9092",
        "PYSPARK_PYTHON": str(venv_python),
        "PYSPARK_DRIVER_PYTHON": str(venv_python),
    }
    if java_home:
        updates["JAVA_HOME"] = str(java_home)
    if spark_home:
        updates["SPARK_HOME"] = str(spark_home)
    if hadoop_home:
        updates["HADOOP_HOME"] = str(hadoop_home)
    if ts_ip:
        updates["TAILSCALE_IP"] = ts_ip
    if platform.system() == "Windows":
        updates["PYTHONUTF8"] = "1"

    env_path = (project_root / args.env_file).resolve()
    example_path = (project_root / args.example_file).resolve()
    update_env_file(env_path, example_path, updates, dry_run=args.dry_run)

    if not args.no_venv_hook:
        inject_venv_hooks(venv_dir, java_home, spark_home, hadoop_home, venv_python, dry_run=args.dry_run)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
