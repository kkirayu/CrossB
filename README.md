# ⚡ Big Data Native Stack (Spark, Kafka, JupyterLab & AI Assistant)

Repositori ini menyediakan lingkungan **Big Data Native** yang ringan dan terintegrasi untuk menjalankan pemrosesan data terdistribusi, *streaming* pesan, analisis interaktif di **JupyterLab**, serta integrasi **Asisten AI (LLM)** secara lokal maupun melalui Cloud API. Seluruh komponen dapat dijalankan di satu laptop maupun dihubungkan antar laptop di jaringan Wi-Fi berbeda menggunakan **Tailscale**.

## 📋 Daftar Isi

1. [Fitur & Komponen Utama](#-fitur--komponen-utama)
2. [Persyaratan Sistem](#-persyaratan-sistem)
3. [Instalasi dari Nol (Linux, Windows, macOS)](#-instalasi-dari-nol-linux-windows-macos)
4. [Menjalankan Sistem & JupyterLab](#-menjalankan-sistem--jupyterlab)
5. [Uji Koneksi Spark & Kafka](#-uji-koneksi-spark--kafka)
6. [Integrasi Chatbot AI (Lokal / API)](#-integrasi-chatbot-ai-lokal--api)
7. [Koneksi Antar Laptop Beda Wi-Fi (Tailscale)](#-koneksi-antar-laptop-beda-wi-fi-tailscale)
8. [Troubleshooting (Solusi Error Umum)](#-troubleshooting-solusi-error-umum)
9. [Praktik Terbaik & Keamanan](#-praktik-terbaik--keamanan)

---

## ✨ Fitur & Komponen Utama

| Komponen | Port Default | Fungsi Utama |
| :--- | :--- | :--- |
| **Apache Spark (Master & Worker)** | `7077` (RPC), `8080` (Web UI) | Pemrosesan data paralel dan terdistribusi. |
| **Apache Kafka** | `9092` | *Message broker* untuk aliran data *real-time* (*streaming*). |
| **JupyterLab** | `8888` | Antarmuka interaktif untuk menulis dan menjalankan kode Python/PySpark. |
| **Ollama (Opsional)** | `11434` | Server model AI/LLM lokal (gratis & privat tanpa API key). |
| **Tailscale (Opsional)** | Virtual IP (`100.x.y.z`) | Jaringan privat terenkripsi untuk menghubungkan laptop di Wi-Fi berbeda. |

---

## 💻 Persyaratan Sistem

Sebelum mulai, pastikan laptop atau PC kamu memenuhi kebutuhan minimum berikut:

* **Sistem Operasi:**
  * **Linux:** Ubuntu 20.04+/Debian 11+ (sangat direkomendasikan).
  * **Windows:** Windows 10/11 64-bit (Native PowerShell atau WSL2).
  * **macOS:** macOS 12 (Monterey) atau lebih baru (mendukung Intel x86_64 & Apple Silicon M1/M2/M3/M4).
* **RAM:** Minimal **8 GB** (disarankan **16 GB+** jika menjalankan Spark + Kafka + Ollama bersamaan).
* **Penyimpanan:** Minimal **10 GB** ruang kosong.
* **Python:** Versi **3.10 – 3.12** *(catatan: Python **3.11** paling direkomendasikan untuk kompatibilitas terbaik dengan PySpark).*
* **Java (JDK):** OpenJDK **17** atau **21** (wajib untuk Apache Spark & Kafka).

---

## 🛠️ Instalasi dari Nol (Linux, Windows, macOS)

### 0. Instalasi Prasyarat Sistem (Git, Python & Java JDK)

<details>
<summary><b>🐧 Linux (Ubuntu / Debian)</b></summary>

```bash
sudo apt update
sudo apt install -y git python3 python3-venv python3-pip openjdk-17-jdk curl
# Verifikasi versi
python3 --version && java -version
```
</details>

<details>
<summary><b>🪟 Windows (PowerShell sebagai Administrator)</b></summary>

Disarankan menggunakan **`winget`** (bawaan Windows 10/11):

```powershell
# Instal Git, Python 3.11, dan Eclipse Temurin OpenJDK 17
winget install --id Git.Git -e --source winget
winget install --id Python.Python.3.11 -e --source winget
winget install --id EclipseAdoptium.Temurin.17.JDK -e --source winget
```
> **Catatan Windows:** Setelah instalasi selesai, **tutup dan buka ulang PowerShell**. Pastikan juga opsi *Add Python to PATH* aktif. Untuk menjalankan Apache Spark secara native di Windows tanpa WSL2, kamu juga perlu menyiapkan `winutils.exe` di variabel lingkungan `HADOOP_HOME` (jika ingin lebih mudah tanpa repot `winutils`, gunakan **WSL2 Ubuntu** lalu ikuti panduan Linux).

Verifikasi instalasi:
```powershell
python --version
java -version
```
</details>

<details>
<summary><b>🍎 macOS (Terminal + Homebrew)</b></summary>

Pastikan [Homebrew](https://brew.sh) sudah terpasang, lalu jalankan:

```bash
brew install git python@3.11 openjdk@17
# Tautkan OpenJDK agar dikenali sistem
sudo ln -sfn $(brew --prefix)/opt/openjdk@17/libexec/openjdk.jdk /Library/Java/JavaVirtualMachines/openjdk-17.jdk
echo 'export PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH"' >> ~/.zshrc
source ~/.zshrc
# Verifikasi versi
python3 --version && java -version
```
*(Untuk Mac berbasis Intel, ganti `/opt/homebrew/` dengan `/usr/local/`.)*
</details>

---

### 1. Clone Repositori

Jalankan di Terminal / PowerShell:

```bash
git clone https://github.com/<username-kamu>/<nama-repo>.git
cd <nama-repo>
```

### 2. Siapkan & Aktifkan Virtual Environment (`.venv`)

Pilih sesuai sistem operasi dan alat yang kamu pakai:

#### Opsi A — Menggunakan `python` standar:
* **Linux / macOS:**
  ```bash
  python3 -m venv .venv
  source .venv/bin/activate
  python -m pip install --upgrade pip
  ```
* **Windows (PowerShell):**
  ```powershell
  python -m venv .venv
  .\.venv\Scripts\Activate.ps1
  python -m pip install --upgrade pip
  ```
  *(Jika muncul error Execution Policy di PowerShell, jalankan dulu: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`.)*

#### Opsi B — Menggunakan `uv` (lebih cepat):
* **Linux / macOS:**
  ```bash
  uv venv .venv
  source .venv/bin/activate
  ```
* **Windows (PowerShell):**
  ```powershell
  uv venv .venv
  .\.venv\Scripts\Activate.ps1
  ```

### 3. Instalasi Paket Python Utama

Jika memakai `pip`:
```bash
pip install jupyterlab pyarrow pandas numpy pillow matplotlib seaborn setuptools
```

Jika `.venv` dibuat dengan `uv` (atau muncul error `No module named pip`):
```bash
uv pip install jupyterlab pyarrow pandas numpy pillow matplotlib seaborn setuptools
```

*(Opsional: jika ingin menambahkan `pip` ke dalam `.venv` buatan `uv`, jalankan `uv pip install pip` atau `python -m ensurepip --upgrade`.)*

### 4. Instalasi PySpark & Kafka Client (Opsional untuk Mode Klaster)

```bash
pip install pyspark confluent-kafka
# atau dengan uv:
uv pip install pyspark confluent-kafka
```

> **Catatan Penting Python 3.12:** Modul `distutils` telah dihapus di Python 3.12. Pastikan paket `setuptools` sudah terpasang (seperti pada Langkah 3), atau gunakan Python 3.11 jika menemui kendala saat memanggil fungsi Pandas UDF (`mapInPandas`).

---

## 🚀 Menjalankan Sistem & JupyterLab

1. **Aktifkan `.venv`** (jika belum aktif):
   * Linux/macOS: `source .venv/bin/activate`
   * Windows (PowerShell): `.\.venv\Scripts\Activate.ps1`
2. **Jalankan layanan Big Data** (Spark Master/Worker dan Kafka) melalui launcher/script proyekmu.
3. **Jalankan JupyterLab:**
   ```bash
   jupyter lab --ip=127.0.0.1 --port=8888
   ```
   *(Jika ingin diakses dari laptop lain, ubah `--ip=127.0.0.1` menjadi `--ip=0.0.0.0`.)*
4. Buka URL yang muncul di terminal (biasanya `http://127.0.0.1:8888/lab?token=...`).
5. Saat membuka notebook dan diminta memilih kernel, **selalu pilih `Python 3 (ipykernel)`**. Jangan menghubungkan dua notebook berbeda ke satu kernel aktif yang sama agar tidak terjadi bentrok resource.

---

## 🧪 Uji Koneksi Spark & Kafka

Buat sel baru di notebook untuk memastikan JupyterLab sudah terhubung ke Spark Master dan Kafka:

```python
import os
from pyspark.sql import SparkSession

master_url = os.environ.get("SPARK_MASTER", "spark://127.0.0.1:7077")
driver_host = os.environ.get("SPARK_DRIVER_HOST", "127.0.0.1")
kafka_bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")

spark = (
    SparkSession.builder
    .appName("NativeClusterTest")
    .master(master_url)
    .config("spark.driver.host", driver_host)
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.driver.port", "7001")
    .getOrCreate()
)

print("Terhubung ke Spark Master :", master_url)
print("Kafka Bootstrap Servers   :", kafka_bootstrap)
print("Total Parallelism (Cores) :", spark.sparkContext.defaultParallelism)

total = spark.sparkContext.parallelize(range(1, 10001)).sum()
print("Hasil Penjumlahan 1..10000:", total)

# Wajib dipanggil jika sudah selesai agar core worker dilepas kembali
spark.stop()
```

Jika muncul hasil `50005000`, berarti klaster Spark sudah berjalan normal.

---

## 🤖 Integrasi Chatbot AI (Lokal / API)

Sistem ini mendukung asisten analitik AI langsung di dalam notebook menggunakan API yang kompatibel dengan format OpenAI (tanpa perlu instalasi SDK tambahan, cukup `urllib.request` bawaan Python).

| `PROVIDER` | Lokasi & Biaya | Model Bawaan | Keterangan |
| :--- | :--- | :--- | :--- |
| `"ollama"` | **Lokal & Gratis** | `deepseek-r1:1.5b` / `deepseek-r1:7b` | Data 100% di laptop, tanpa API key. |
| `"groq"` | Cloud (Tier Gratis) | `llama-3.3-70b-versatile` | Sangat cepat; daftar di `console.groq.com`. |
| `"openrouter"` | Cloud (Model `:free`) | `openrouter/free` | Akses berbagai model gratis di `openrouter.ai`. |
| `"deepseek"` | Cloud (Berbayar) | `deepseek-chat` | Memerlukan saldo/top-up API DeepSeek. |

### Persiapan Model Lokal (Ollama)

* **Linux:**
  ```bash
  curl -fsSL https://ollama.com/install.sh | sh
  ```
* **Windows:** Unduh dan jalankan installer dari [ollama.com/download/windows](https://ollama.com/download/windows) atau lewat PowerShell:
  ```powershell
  winget install --id Ollama.Ollama -e
  ```
* **macOS:** Unduh dari [ollama.com/download/mac](https://ollama.com/download/mac) atau lewat Homebrew:
  ```bash
  brew install --cask ollama
  ```

Setelah Ollama terpasang, unduh model sesuai kapasitas RAM:
```bash
ollama pull deepseek-r1:1.5b   # Ringan (RAM 8 GB)
ollama pull deepseek-r1:7b     # Lebih pintar (RAM 16 GB+)
```

### Menggunakan Cloud API dengan Aman

Gunakan `getpass` di sel notebook agar API key tidak tersimpan sebagai teks polos di dalam file `.ipynb`:

```python
import getpass

PROVIDER = "groq"  # pilihan: "ollama" | "groq" | "openrouter" | "deepseek"
API_KEY  = getpass.getpass("Tempel API key lalu tekan Enter: ").strip()
MODEL    = ""      # kosongkan untuk model default
```

---

## 🌐 Koneksi Antar Laptop Beda Wi-Fi (Tailscale)

Dengan **Tailscale**, dua laptop yang berada di Wi-Fi berbeda (bahkan beda ISP/kota) dapat terhubung secara terenkripsi menggunakan IP virtual `100.x.y.z` seolah berada di satu jaringan LAN yang sama.

### 1. Instal & Login di Kedua Laptop

* **Linux:**
  ```bash
  curl -fsSL https://tailscale.com/install.sh | sh
  sudo tailscale up
  ```
* **Windows:** Unduh installer dari [tailscale.com/download/windows](https://tailscale.com/download/windows) atau jalankan `winget install Tailscale.Tailscale`.
* **macOS:** Unduh dari Mac App Store / [tailscale.com/download/mac](https://tailscale.com/download/mac) atau `brew install --cask tailscale`.

Login menggunakan akun yang sama di kedua laptop (atau gunakan fitur **Share** di dashboard Tailscale jika berbeda akun). Cek status dengan:
```bash
tailscale status
```

### 2. Cek IP Virtual Host

Di laptop utama (host), jalankan:
```bash
tailscale ip -4
```
Catat IP `100.x.y.z` yang muncul.

### 3. Izinkan Trafik Firewall

* **Linux (`ufw`):**
  ```bash
  sudo ufw allow in on tailscale0
  sudo ufw status
  ```
* **Windows Defender Firewall (PowerShell Administrator):**
  Izinkan port yang dibutuhkan (misalnya Spark `7077`, Driver `7001`, Jupyter `8888`, Kafka `9092`, Ollama `11434`):
  ```powershell
  New-NetFirewallRule -DisplayName "BigData Tailscale" -Direction Inbound -Protocol TCP -LocalPort 7001,7077,8080,8888,9092,11434 -Action Allow -InterfaceAlias "Tailscale"
  ```
* **macOS:** Jika *Application Firewall* aktif (*System Settings → Network → Firewall*), izinkan koneksi masuk untuk `python3`, `java`, dan `ollama`.

### 4. Ubah Alamat Bind Layanan ke `0.0.0.0`

Ganti penggunaan `127.0.0.1` dengan **IP Tailscale Host** saat mengakses dari laptop kedua:
* **JupyterLab:** Jalankan dengan `--ip=0.0.0.0`, lalu buka `http://<IP_TAILSCALE_HOST>:8888`.
* **Spark Master & Worker:** Arahkan ke `spark://<IP_TAILSCALE_MASTER>:7077`. Pada notebook di laptop kedua, atur `driver_host` ke **IP Tailscale laptop kedua**.
* **Kafka:** Atur `advertised.listeners` pada konfigurasi Kafka menjadi `<IP_TAILSCALE_HOST>:9092`.
* **Ollama:** Jalankan server dengan `OLLAMA_HOST=0.0.0.0:11434 ollama serve` (di Windows PowerShell: `$env:OLLAMA_HOST="0.0.0.0:11434"; ollama serve`), lalu akses di `http://<IP_TAILSCALE_HOST>:11434/v1/chat/completions`.

---

## ❓ Troubleshooting (Solusi Error Umum)

| Pesan Error / Gejala | Penyebab Utama | Solusi Cepat |
| :--- | :--- | :--- |
| `No module named pip` | `.venv` dibuat dengan `uv` atau opsi `--without-pip`. | Jalankan `python -m ensurepip --upgrade` atau gunakan `uv pip install`. |
| `ModuleNotFoundError: No module named 'distutils'` | PySpark lama dipanggil di Python 3.12 (mis. `mapInPandas()`). | Pasang `setuptools`, gunakan Python 3.11, atau jalankan dalam mode Pandas murni. |
| `WARN TaskSchedulerImpl` / Spark macet | Kernel notebook lain masih aktif & menghabiskan *core* worker. | Jalankan `spark.stop()` atau buka ikon **Running Terminals and Kernels** di JupyterLab lalu klik **Shut Down** pada notebook lain. |
| `running scripts is disabled` (Windows) | Kebijakan eksekusi skrip PowerShell masih ketat. | Jalankan `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` di PowerShell. |
| Tidak bisa konek ke laptop lain lewat Tailscale | Layanan masih mengikat (*bind*) ke `127.0.0.1` atau diblokir firewall. | Ubah bind ke `0.0.0.0` dan pastikan aturan firewall untuk `tailscale0` / `Tailscale` aktif. |
| HTTP `401` / `403` pada Chatbot API | API key salah/kosong atau blokir `User-Agent` (Cloudflare). | Cek ulang API key; tambahkan header `"User-Agent": "Mozilla/5.0"` pada request. |
| HTTP `400` / `404` pada Chatbot API | Nama model default sudah diganti/tidak aktif di provider. | Cek daftar model terbaru di dashboard provider dan isi variabel `MODEL`. |

---

## 🔒 Praktik Terbaik & Keamanan

* **Jangan commit API Key atau token** ke GitHub publik. Gunakan `getpass` atau file `.env` yang sudah dimasukkan ke `.gitignore`.
* **Selalu hentikan Spark (`spark.stop()`)** atau lakukan **Shut Down Kernel** setelah selesai menjalankan notebook agar RAM dan *core* CPU kembali bebas.
* **Samakan versi Python dan PySpark** di semua laptop yang tergabung dalam klaster Spark untuk menghindari error serialisasi tugas.

---

## 📄 Lisensi

Proyek ini dikembangkan untuk keperluan pembelajaran, riset, dan eksperimen sistem Big Data. Silakan sesuaikan dan kembangkan sesuai kebutuhan lingkungan kerjamu.
