# 🎥 Deteksi Hoaks Video YouTube Multimodal (Standalone & Big Data Ready)

Repositori ini berisi *pipeline* end-to-end berbasis Python dan JupyterLab untuk mengunduh, mengekstrak fitur multimodal (teks, audio, video, dan metadata) dari video YouTube, serta dilengkapi dengan **Asisten Chatbot AI** berbasis LLM untuk menganalisis hasil ekstraksi data secara interaktif.

---

## ✨ Fitur Utama

- **Akuisisi Data Otomatis (`yt-dlp`):** Mengunduh audio (`audio.m4a`), video (`video.mp4`), transkrip/subtitle (`sub.vtt`), dan metadata/komentar (`info.json`) dengan dukungan *cache* lokal.
- **Ekstraksi Fitur Multimodal:**
  - **Teks:** Leksikon konspirasi, ajakan, kepastian, sains, emosi negatif, skor *clickbait*, dan laju bicara (KPM).
  - **Audio:** Rasio bicara, jeda per menit, dan *spectral centroid*.
  - **Video:** Gerak rata-rata, rasio frame diam, deteksi wajah (Haar Cascade), dan rasio frame berteks.
  - **Metadata:** Log views, rasio like, dan statistik engagement.
- **Mode Eksekusi Fleksibel:**
  - **Standalone (Pandas/Python murni):** Cepat, ringan, dan bebas konflik kompatibilitas PySpark di Python 3.12.
  - **Distributed (PySpark - Opsional):** Mendukung eksekusi paralel pada klaster Spark lokal maupun lintas jaringan.
- **Asisten Chatbot AI Terintegrasi (Sel 11 & 12):**
  - Mendukung model **100% lokal & gratis** menggunakan **Ollama** (`deepseek-r1:1.5b` / `deepseek-r1:7b`).
  - Mendukung **Cloud API** (OpenAI-compatible): **Groq**, **OpenRouter**, dan **DeepSeek**.
  - Otomatis membaca konteks `df_fitur`, `df_mentah`, serta cuplikan transkrip untuk menjawab pertanyaan secara akurat berdasarkan data.
- **Dukungan Lintas Jaringan (Tailscale):** Dapat dihubungkan antar laptop di jaringan Wi-Fi berbeda untuk akses JupyterLab, Spark Cluster, maupun server Ollama jarak jauh.

---

## 📂 Struktur Keluaran Data (Medallion Architecture)

Secara default, notebook akan menyimpan hasil pemrosesan ke dalam folder `output_yt/standalone/`:

```text
output_yt/
└── standalone/
    ├── bronze/                  # Cache unduhan mentah per video_id
    │   └── <video_id>/
    │       ├── audio.m4a
    │       ├── video.mp4
    │       ├── sub.vtt
    │       └── info.json
    ├── silver/                  # Data terstruktur & ringkasan akuisisi
    │   ├── mentah.jsonl
    │   └── ringkasan_akuisisi.csv
    └── gold/                    # Fitur multimodal siap analisis & LLM
        └── fitur_multimodal.csv
```

---

## 🛠️ Persyaratan Sistem & Instalasi

- **Python:** 3.10 – 3.12 *(direkomendasikan 3.11 jika ingin mengaktifkan PySpark versi lama)*
- **FFmpeg:** Otomatis ditangani oleh `imageio-ffmpeg` / `static-ffmpeg`
- **Virtual Environment:** Disarankan menggunakan `.venv`

### Opsi 1: Instalasi via `pip` (di dalam Sel 0 Notebook)
Jalankan kode berikut di sel pertama notebook:
```python
%pip install -q pyarrow pandas numpy pillow matplotlib seaborn "opencv-python-headless<5" yt-dlp imageio-ffmpeg static-ffmpeg ipython
```
*(Catatan: `opencv-python-headless` dibatasi `<5` agar kompatibilitas detektor wajah Haar Cascade tetap terjaga.)*

### Opsi 2: Instalasi via `uv` (Terminal)
Jika `.venv` dibuat menggunakan `uv` atau tidak memiliki modul `pip`:
```bash
uv pip install pyarrow pandas numpy pillow matplotlib seaborn "opencv-python-headless<5" yt-dlp imageio-ffmpeg static-ffmpeg ipython
```

---

## 🚀 Cara Menjalankan Pipeline

1. Buka file `Deteksi_Hoaks_YouTube_Standalone.ipynb` di **JupyterLab**.
2. Pastikan kernel yang dipilih adalah **`Python 3 (ipykernel)`** (bukan kernel milik notebook lain).
3. Sesuaikan konfigurasi di **Sel 1**:
   ```python
   NAMA_PROYEK       = "standalone"
   SUMBER_DAFTAR     = "contoh"   # "contoh" atau "csv"
   PAKSA_UNDUH_ULANG = False      # False = gunakan cache bronze jika sudah ada
   PAKAI_SPARK       = "tidak"    # Direkomendasikan "tidak" pada Python 3.12
   ```
4. Jalankan sel secara berurutan dari **Sel 1 hingga Sel 10** untuk mengunduh media, mengekstrak fitur, dan menyimpan berkas ke folder `silver/` dan `gold/`.

---

## 🤖 Panduan Asisten Chatbot AI (Sel 11 & Sel 12)

Notebook ini dilengkapi sel chatbot tanpa perlu menginstal SDK tambahan (menggunakan `urllib.request` bawaan Python).

### 1. Pilihan Provider Backend

| `PROVIDER` | Lokasi & Biaya | Model Bawaan | Keterangan |
|---|---|---|---|
| `"ollama"` | **Lokal & Gratis** | `deepseek-r1:1.5b` | Privasi penuh, tidak perlu API key. |
| `"groq"` | Cloud (Tier Gratis) | `llama-3.3-70b-versatile` | Sangat cepat; daftar di `console.groq.com`. |
| `"openrouter"` | Cloud (Model `:free`) | `openrouter/free` | Mendukung berbagai model gratis di `openrouter.ai`. |
| `"deepseek"` | Cloud (Berbayar/Top-up) | `deepseek-chat` | Menggunakan API resmi DeepSeek. |

### 2. Persiapan Model Lokal (Jika memilih `ollama`)
```bash
# 1. Install Ollama (Linux)
curl -fsSL https://ollama.com/install.sh | sh

# 2. Unduh model sesuai RAM
ollama pull deepseek-r1:1.5b   # Ringan (RAM 8 GB)
# atau
ollama pull deepseek-r1:7b     # Lebih akurat (RAM 16 GB+)
```

### 3. Menggunakan API Eksternal (Groq / OpenRouter / DeepSeek)
Pada **Sel 11**, ubah `PROVIDER` dan gunakan `getpass` agar API key tidak tersimpan sebagai teks polos di dalam notebook:
```python
import getpass

PROVIDER = "groq"  # atau "openrouter" / "deepseek"
API_KEY  = getpass.getpass("Tempel API key lalu tekan Enter: ").strip()
MODEL    = ""      # kosongkan untuk model default
```

### 4. Menjalankan Sesi Tanya-Jawab (Sel 12)
- **Tanya satu per satu:**
  ```python
  tanya("Ringkas kondisi data saya: berapa video yang berhasil diproses dan fitur apa yang paling menonjol?")
  ```
- **Mode obrolan interaktif:**
  ```python
  mulai_chat()
  ```
  Ketik `reset` untuk menghapus riwayat percakapan, atau `exit` / `keluar` untuk mengakhiri sesi.

---

## 🌐 Menghubungkan Dua Laptop Beda Wi-Fi (Tailscale)

Jika kamu ingin mengakses JupyterLab, server Ollama, atau klaster Spark dari laptop lain di jaringan Wi-Fi berbeda:

1. **Instal & login Tailscale** di kedua laptop dengan akun yang sama (atau gunakan fitur *Share*):
   ```bash
   curl -fsSL https://tailscale.com/install.sh | sh
   sudo tailscale up
   ```
2. **Cek IP Tailscale** host:
   ```bash
   tailscale ip -4
   ```
3. **Izinkan firewall (Linux `ufw`):**
   ```bash
   sudo ufw allow in on tailscale0
   ```
4. **Jalankan layanan dengan bind `0.0.0.0`:**
   - **Ollama:** `OLLAMA_HOST=0.0.0.0:11434 ollama serve`
   - **JupyterLab:** `jupyter lab --ip=0.0.0.0 --port=8888`
   - **Spark:** Arahkan `spark://IP_TAILSCALE_MASTER:7077` dan pastikan `driver_host` memakai IP Tailscale laptop driver.

---

## ❓ Troubleshooting (Kendala Umum)

| Kendala / Error | Penyebab | Solusi |
|---|---|---|
| `No module named pip` | `.venv` dibuat dengan `uv` atau `--without-pip` | Jalankan `python -m ensurepip --upgrade` atau install paket memakai `uv pip install`. |
| `ModuleNotFoundError: No module named 'distutils'` | PySpark lama dipanggil di Python 3.12 (`mapInPandas`) | Ubah `PAKAI_SPARK = "tidak"` di Sel 1, atau pasang `setuptools` / gunakan Python 3.11. |
| `WARN TaskSchedulerImpl` / Spark macet | Kernel notebook lain masih aktif & menahan *core* worker | Jalankan `spark.stop()` atau **Shut Down Kernel** pada notebook lain melalui menu *Running Terminals and Kernels*. |
| HTTP `401` / `403` pada API Chatbot | API key salah/kosong atau blokir `User-Agent` (Cloudflare) | Periksa kembali API key; tambahkan `"User-Agent": "Mozilla/5.0"` pada dict `headers` di Sel 11. |
| HTTP `400` / `404` pada API Chatbot | ID model default sudah diganti/dipensiunkan | Cek ID model terbaru di dashboard provider, lalu isi ke variabel `MODEL` di Sel 11. |

---

## 📄 Lisensi

Proyek ini dibuat untuk keperluan riset, pembelajaran, dan eksperimen analisis data multimodal. Pastikan selalu mematuhi *Terms of Service* YouTube serta tidak menyebarkan API key pribadi ke repositori publik.
