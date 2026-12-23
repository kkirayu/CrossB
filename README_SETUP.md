# Big Data Native — Bootstrapper Lengkap (Lintas OS)

Paket ini otomatis menyiapkan seluruh kebutuhan proyek secara **portabel di dalam folder proyek** (`.tools/` dan `.venv/`), tanpa menimpa Python atau Java sistem.

## Komponen yang Diatur Otomatis
- **`uv`** + **Python `3.12`** (`.venv/`)
- **Eclipse Temurin JDK `17` (LTS)** (`.tools/jdk-17`, atau otomatis memakai JDK 17 yang sudah aktif di `JAVA_HOME`)
- **Binary Apache Spark `3.5.3` (Hadoop `3`)** (`.tools/spark-3.5.3-bin-hadoop3`) lengkap dengan verifikasi **SHA-512**
- **Paket Python** (`setuptools`, `packaging`, `python-dotenv`, `numpy`, `pandas`, `pyarrow`, `jupyterlab`, `ipykernel`, dan `pyspark==3.5.3`)
- **File `.env`** + **hook aktivasi `.venv`** (`JAVA_HOME`, `SPARK_HOME`, `PYSPARK_PYTHON`, `PYSPARK_DRIVER_PYTHON`, dan `PYTHONUTF8=1` di Windows)
- **Validasi otomatis** lewat `python check_env.py --strict`

> Satu sumber versi ada di **`versions.env`** — ubah di sana bila ingin menaikkan versi Python/Java/Spark untuk seluruh tim.

## Cara Menjalankan

### Windows (10/11)
1. Pindahkan folder proyek ke path **tanpa spasi** (mis. `C:\bigdata\bigdata-launcher`).
2. Klik dua kali **`setup_windows.bat`** — atau dari PowerShell:
   ```powershell
   .\setup_windows.bat -DryRun           # lihat rencana dulu tanpa unduh
   .\setup_windows.bat                   # instal lengkap (profil local)
   .\setup_windows.bat -Profile tailscale # langsung pakai IP Tailscale
   .\setup_windows.bat -SkipSpark        # tanpa unduh binary Spark (~400 MB)
   ```
3. Catatan `winutils.exe`: Apache tidak merilis biner Windows resmi; lihat `.tools\hadoop\README_WINUTILS.txt` bila perlu menulis file lokal di Windows native (alternatif paling stabil: **WSL2 Ubuntu** lalu pakai `./setup_unix.sh`).

### macOS (Intel & Apple Silicon)
1. Beri izin eksekusi sekali (bila hasil clone/unzip kehilangan flag executable):
   ```bash
   chmod +x setup_mac.command setup_unix.sh check_env.py configure_env.py clean_stop.py
   ```
2. Klik dua kali **`setup_mac.command`** — atau dari Terminal:
   ```bash
   ./setup_unix.sh --dry-run
   ./setup_unix.sh
   ./setup_unix.sh --profile tailscale
   ```

### Linux (Fedora / Ubuntu / WSL2)
```bash
chmod +x setup_unix.sh check_env.py configure_env.py clean_stop.py
./setup_unix.sh --dry-run
./setup_unix.sh
```
> Di Fedora milikmu yang sudah memiliki JDK 17 via SDKMAN! di `JAVA_HOME`, skrip otomatis **memakainya kembali** tanpa mengunduh ulang JDK 17 (tambahkan `--download-jdk` jika ingin salinan terpisah di `.tools/jdk-17`).

## Perintah Harian
```bash
# Aktifkan virtual environment (.env hook otomatis memuat JAVA_HOME & SPARK_HOME)
source .venv/bin/activate          # macOS / Linux / WSL2
.\.venv\Scripts\Activate.ps1      # Windows PowerShell

# Preflight check
python check_env.py --strict

# Ganti profil jaringan (API key yang sudah diisi di .env TIDAK akan terhapus)
python configure_env.py --profile local
python configure_env.py --profile tailscale

# Cek / bersihkan port notebook nyangkut (default dry-run)
python clean_stop.py
python clean_stop.py --kill
```
