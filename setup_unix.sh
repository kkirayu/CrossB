#!/usr/bin/env bash
# ==============================================================================
# Bootstrapper Lengkap Big Data Native — macOS (Intel/Apple Silicon) & Linux
# Mengunduh & menyiapkan: uv, Python 3.12 (.venv), JDK 17 (Temurin),
# Binary Apache Spark 3.5.3 (+ cek SHA-512), paket Python, konfigurasi .env,
# hook aktivasi .venv, dan validasi check_env.py --strict.
#
# Kompatibel dengan Bash 3.2 (default macOS).
#
# Contoh pakai:
#   chmod +x setup_unix.sh setup_mac.command
#   ./setup_unix.sh
#   ./setup_unix.sh --dry-run
#   ./setup_unix.sh --profile tailscale
#   ./setup_unix.sh --skip-spark
# ==============================================================================

set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$PROJECT_ROOT"

DRY_RUN=0
SKIP_SPARK=0
SKIP_DEPS=0
SKIP_VERIFY=0
FORCE_REDOWNLOAD=0
DOWNLOAD_JDK=0
INSTALL_TAILSCALE=0
PROFILE="local"

show_help() {
  cat <<'EOF'
Pemakaian: ./setup_unix.sh [OPSI]

Opsi:
  --dry-run            Tampilkan rencana unduh & konfigurasi tanpa mengubah apapun.
  --profile <nama>     Profil jaringan: local (default) atau tailscale.
  --skip-spark         Lewati unduhan binary Apache Spark (pakai runtime pip pyspark).
  --skip-deps          Lewati pemasangan requirements.txt & pyspark.
  --skip-verify        Lewati check_env.py --strict di akhir.
  --download-jdk       Paksa unduh Temurin JDK 17 ke .tools/jdk-17 walau JDK 17 sistem ada.
  --force-redownload   Unduh ulang arsip JDK & Spark ke .tools/.
  --install-tailscale  Pasang Tailscale (macOS Homebrew / Linux script resmi).
  -h, --help           Tampilkan bantuan ini.
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --dry-run) DRY_RUN=1 ;;
    --skip-spark) SKIP_SPARK=1 ;;
    --skip-deps) SKIP_DEPS=1 ;;
    --skip-verify) SKIP_VERIFY=1 ;;
    --force-redownload) FORCE_REDOWNLOAD=1; DOWNLOAD_JDK=1 ;;
    --download-jdk) DOWNLOAD_JDK=1 ;;
    --install-tailscale) INSTALL_TAILSCALE=1 ;;
    --profile)
      shift
      if [ "$#" -eq 0 ]; then
        echo "[FAIL] Nilai untuk --profile wajib diisi (local | tailscale)."
        exit 2
      fi
      PROFILE="$1"
      ;;
    -h|--help) show_help; exit 0 ;;
    *)
      echo "[FAIL] Opsi tidak dikenal: $1"
      show_help
      exit 2
      ;;
  esac
  shift
done

case "$PROFILE" in
  local|tailscale) ;;
  *) echo "[FAIL] --profile harus 'local' atau 'tailscale' (diterima: $PROFILE)"; exit 2 ;;
esac

# --- Baca versions.env secara aman (tanpa eval) ---
read_env_val() {
  local key="$1"
  local default_val="$2"
  if [ ! -f "$PROJECT_ROOT/versions.env" ]; then
    printf "%s" "$default_val"
    return
  fi
  local line
  line="$(grep -E "^[[:space:]]*${key}=" "$PROJECT_ROOT/versions.env" | tail -n 1 || true)"
  if [ -z "$line" ]; then
    printf "%s" "$default_val"
    return
  fi
  local val="${line#*=}"
  val="$(printf "%s" "$val" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' -e 's/^"//' -e 's/"$//' -e "s/^'//" -e "s/'$//")"
  printf "%s" "${val:-$default_val}"
}

PYTHON_VERSION="$(read_env_val PYTHON_VERSION 3.12)"
JAVA_MAJOR="$(read_env_val JAVA_MAJOR 17)"
SPARK_VERSION="$(read_env_val SPARK_VERSION 3.5.3)"
HADOOP_MAJOR="$(read_env_val HADOOP_MAJOR 3)"
PYSPARK_VERSION="$(read_env_val PYSPARK_VERSION "$SPARK_VERSION")"
INSTALL_SPARK_CFG="$(read_env_val INSTALL_SPARK_BINARY true)"
ADOPTIUM_API_BASE="$(read_env_val ADOPTIUM_API_BASE "https://api.adoptium.net/v3/binary/latest")"
SPARK_ARCHIVE_NAME="$(read_env_val SPARK_ARCHIVE_NAME "spark-${SPARK_VERSION}-bin-hadoop${HADOOP_MAJOR}.tgz")"
SPARK_ARCHIVE_URL="$(read_env_val SPARK_ARCHIVE_URL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/${SPARK_ARCHIVE_NAME}")"
SPARK_SHA512_URL="$(read_env_val SPARK_SHA512_URL "${SPARK_ARCHIVE_URL}.sha512")"

INSTALL_SPARK_LOWER="$(printf "%s" "$INSTALL_SPARK_CFG" | tr '[:upper:]' '[:lower:]')"
if [ "$INSTALL_SPARK_LOWER" = "false" ] || [ "$INSTALL_SPARK_LOWER" = "0" ]; then
  SKIP_SPARK=1
fi

# --- Deteksi OS & Arsitektur ---
UNAME_S="$(uname -s)"
UNAME_M="$(uname -m)"
case "$UNAME_S" in
  Darwin) ADOPTIUM_OS="mac"; OS_LABEL="macOS" ;;
  Linux)  ADOPTIUM_OS="linux"; OS_LABEL="Linux" ;;
  *)
    echo "[FAIL] OS belum didukung oleh setup_unix.sh: $UNAME_S (gunakan setup_windows.bat di Windows)."
    exit 1
    ;;
esac

case "$UNAME_M" in
  x86_64|amd64) ADOPTIUM_ARCH="x64" ;;
  arm64|aarch64) ADOPTIUM_ARCH="aarch64" ;;
  *)
    echo "[FAIL] Arsitektur CPU belum didukung: $UNAME_M"
    exit 1
    ;;
esac

TOOLS_DIR="$PROJECT_ROOT/.tools"
DL_DIR="$TOOLS_DIR/downloads"
JDK_DIR="$TOOLS_DIR/jdk-${JAVA_MAJOR}"
SPARK_DIR="$TOOLS_DIR/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_MAJOR}"
VENV_DIR="$PROJECT_ROOT/.venv"
VENV_PY="$VENV_DIR/bin/python"
JDK_URL="${ADOPTIUM_API_BASE}/${JAVA_MAJOR}/ga/${ADOPTIUM_OS}/${ADOPTIUM_ARCH}/jdk/hotspot/normal/eclipse?project=jdk"
JDK_ARCHIVE="$DL_DIR/temurin-jdk${JAVA_MAJOR}-${ADOPTIUM_OS}-${ADOPTIUM_ARCH}.tar.gz"
SPARK_ARCHIVE="$DL_DIR/$SPARK_ARCHIVE_NAME"
SPARK_SHA_FILE="$DL_DIR/${SPARK_ARCHIVE_NAME}.sha512"

# Fungsi bantu cek major version java
get_java_major() {
  local jbin="$1"
  if [ ! -x "$jbin" ]; then
    echo ""
    return
  fi
  local out
  out="$("$jbin" -version 2>&1 | head -n 1 || true)"
  local ver
  ver="$(printf "%s" "$out" | sed -nE 's/.*version "([0-9]+)(\.([0-9]+))?.*/\1 \3/p')"
  local first second
  first="$(printf "%s" "$ver" | awk '{print $1}')"
  second="$(printf "%s" "$ver" | awk '{print $2}')"
  if [ "$first" = "1" ] && [ -n "$second" ]; then
    echo "$second"
  else
    echo "$first"
  fi
}

resolve_jdk_home_path() {
  local base="$1"
  if [ -x "$base/bin/java" ]; then
    printf "%s" "$base"
  elif [ -x "$base/Contents/Home/bin/java" ]; then
    printf "%s" "$base/Contents/Home"
  else
    printf "%s" ""
  fi
}

# Deteksi JDK 17 yang sudah tersedia
DETECTED_JAVA_HOME=""
if [ "$DOWNLOAD_JDK" -eq 0 ] && [ "$FORCE_REDOWNLOAD" -eq 0 ]; then
  local_try="$(resolve_jdk_home_path "$JDK_DIR")"
  if [ -n "$local_try" ] && [ "$(get_java_major "$local_try/bin/java")" = "$JAVA_MAJOR" ]; then
    DETECTED_JAVA_HOME="$local_try"
  elif [ -n "${JAVA_HOME:-}" ]; then
    env_try="$(resolve_jdk_home_path "$JAVA_HOME")"
    if [ -n "$env_try" ] && [ "$(get_java_major "$env_try/bin/java")" = "$JAVA_MAJOR" ]; then
      DETECTED_JAVA_HOME="$env_try"
    fi
  fi
fi

echo "========================================================================"
echo "  BIG DATA NATIVE — BOOTSTRAPPER ($OS_LABEL / $ADOPTIUM_ARCH)"
echo "========================================================================"
echo "  Folder Proyek : $PROJECT_ROOT"
echo "  Target Python : $PYTHON_VERSION (.venv)"
echo "  Target JDK    : Temurin JDK $JAVA_MAJOR"
if [ "$SKIP_SPARK" -eq 0 ]; then
  echo "  Binary Spark  : $SPARK_VERSION (hadoop${HADOOP_MAJOR}) -> $SPARK_DIR"
else
  echo "  Binary Spark  : dilewati (--skip-spark / INSTALL_SPARK_BINARY=false)"
fi
echo "  Profil Net    : $PROFILE"
echo "========================================================================"

if [ "$DRY_RUN" -eq 1 ]; then
  echo ""
  echo "[DRY-RUN] Rencana eksekusi (tidak ada file yang diunduh/diubah):"
  command -v uv >/dev/null 2>&1 && echo "  [SKIP] uv sudah terpasang: $(command -v uv)" || echo "  [PLAN] Pasang uv dari https://astral.sh/uv/install.sh"
  if [ -x "$VENV_PY" ]; then
    echo "  [SKIP] .venv sudah ada: $VENV_PY"
  else
    echo "  [PLAN] uv python install $PYTHON_VERSION && uv venv --python $PYTHON_VERSION --seed .venv"
  fi
  if [ -n "$DETECTED_JAVA_HOME" ]; then
    echo "  [SKIP] JDK $JAVA_MAJOR sudah tersedia: $DETECTED_JAVA_HOME"
  else
    echo "  [PLAN] Unduh JDK $JAVA_MAJOR dari:"
    echo "         $JDK_URL"
    echo "         -> ekstrak ke $JDK_DIR"
  fi
  if [ "$SKIP_SPARK" -eq 0 ]; then
    if [ -x "$SPARK_DIR/bin/spark-submit" ]; then
      echo "  [SKIP] Binary Spark sudah ada: $SPARK_DIR"
    else
      echo "  [PLAN] Unduh Spark $SPARK_VERSION (~400 MB) dari:"
      echo "         $SPARK_ARCHIVE_URL"
      echo "         -> verifikasi SHA-512 & ekstrak ke $SPARK_DIR"
    fi
  fi
  if [ "$SKIP_DEPS" -eq 0 ]; then
    echo "  [PLAN] Install requirements.txt + pyspark==$PYSPARK_VERSION ke .venv"
  fi
  echo "  [PLAN] Jalankan configure_env.py --profile $PROFILE"
  if [ "$SKIP_VERIFY" -eq 0 ]; then
    echo "  [PLAN] Jalankan check_env.py --strict"
  fi
  exit 0
fi

# Cek utilitas dasar
for tool in curl tar; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "[FAIL] Perintah '$tool' tidak ditemukan. Pasang dulu (mis. sudo dnf install -y $tool / sudo apt install -y $tool)."
    exit 1
  fi
done

mkdir -p "$DL_DIR"

# --- 1. Pastikan uv terpasang ---
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
if ! command -v uv >/dev/null 2>&1; then
  echo ""
  echo "[1/6] Memasang uv (manajer Python & .venv portabel)..."
  curl -LsSf https://astral.sh/uv/install.sh | sh
  export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
fi
echo "[OK] uv tersedia: $(command -v uv)"

# --- 2. Python 3.12 + .venv ---
echo ""
echo "[2/6] Menyiapkan Python $PYTHON_VERSION dan virtual environment (.venv)..."
uv python install "$PYTHON_VERSION"
if [ -x "$VENV_PY" ]; then
  CUR_PY_MINOR="$("$VENV_PY" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
  if [ "$CUR_PY_MINOR" = "$PYTHON_VERSION" ]; then
    echo "[SKIP] .venv Python $CUR_PY_MINOR sudah siap."
  else
    echo "[WARN] .venv saat ini memakai Python $CUR_PY_MINOR (target: $PYTHON_VERSION)."
    echo "       Hapus folder .venv lalu jalankan ulang jika ingin mengganti ke $PYTHON_VERSION."
  fi
else
  uv venv --python "$PYTHON_VERSION" --seed "$VENV_DIR"
  echo "[OK] .venv Python $PYTHON_VERSION dibuat."
fi

# --- 3. JDK 17 (Eclipse Temurin) ---
echo ""
echo "[3/6] Menyiapkan JDK $JAVA_MAJOR..."
ACTIVE_JAVA_HOME=""
if [ -n "$DETECTED_JAVA_HOME" ]; then
  ACTIVE_JAVA_HOME="$DETECTED_JAVA_HOME"
  echo "[SKIP] Menggunakan JDK $JAVA_MAJOR yang sudah tersedia: $ACTIVE_JAVA_HOME"
else
  if [ "$FORCE_REDOWNLOAD" -eq 1 ] || [ ! -s "$JDK_ARCHIVE" ]; then
    echo "       Mengunduh Eclipse Temurin JDK $JAVA_MAJOR ($ADOPTIUM_OS/$ADOPTIUM_ARCH)..."
    curl -fSL --retry 3 --retry-delay 2 -o "$JDK_ARCHIVE" "$JDK_URL"
  else
    echo "[INFO] Memakai arsip cache: $JDK_ARCHIVE"
  fi

  TMP_JDK="$TOOLS_DIR/_tmp_jdk_extract"
  rm -rf "$TMP_JDK" "$JDK_DIR"
  mkdir -p "$TMP_JDK"
  tar -xzf "$JDK_ARCHIVE" -C "$TMP_JDK"

  # Ratakan 1 folder root hasil ekstraksi secara aman
  INNER_DIR="$(find "$TMP_JDK" -mindepth 1 -maxdepth 1 -type d | head -n 1)"
  if [ -z "$INNER_DIR" ]; then
    echo "[FAIL] Isi arsip JDK tidak sesuai harapan."
    rm -rf "$TMP_JDK"
    exit 1
  fi
  mv "$INNER_DIR" "$JDK_DIR"
  rm -rf "$TMP_JDK"

  if [ "$ADOPTIUM_OS" = "mac" ] && command -v xattr >/dev/null 2>&1; then
    xattr -dr com.apple.quarantine "$JDK_DIR" 2>/dev/null || true
  fi

  ACTIVE_JAVA_HOME="$(resolve_jdk_home_path "$JDK_DIR")"
  if [ -z "$ACTIVE_JAVA_HOME" ]; then
    echo "[FAIL] Binary java tidak ditemukan setelah ekstraksi ke $JDK_DIR"
    exit 1
  fi
  echo "[OK] JDK $JAVA_MAJOR terpasang di: $ACTIVE_JAVA_HOME"
fi

# --- 4. Binary Apache Spark ---
ACTIVE_SPARK_HOME=""
echo ""
if [ "$SKIP_SPARK" -eq 1 ]; then
  echo "[4/6] Melewati unduhan binary Apache Spark."
elif [ "$FORCE_REDOWNLOAD" -eq 0 ] && [ -x "$SPARK_DIR/bin/spark-submit" ]; then
  ACTIVE_SPARK_HOME="$SPARK_DIR"
  echo "[4/6] [SKIP] Binary Apache Spark sudah ada: $ACTIVE_SPARK_HOME"
else
  echo "[4/6] Menyiapkan binary Apache Spark $SPARK_VERSION (hadoop${HADOOP_MAJOR})..."
  if [ "$FORCE_REDOWNLOAD" -eq 1 ] || [ ! -s "$SPARK_ARCHIVE" ]; then
    echo "       Mengunduh $SPARK_ARCHIVE_NAME (~400 MB)..."
    curl -fSL --retry 3 --retry-delay 2 -o "$SPARK_ARCHIVE" "$SPARK_ARCHIVE_URL"
  else
    echo "[INFO] Memakai arsip cache: $SPARK_ARCHIVE"
  fi

  if curl -fsSL --retry 2 -o "$SPARK_SHA_FILE" "$SPARK_SHA512_URL" 2>/dev/null; then
    if ! "$VENV_PY" "$PROJECT_ROOT/configure_env.py" --verify-sha512 "$SPARK_ARCHIVE" "$SPARK_SHA_FILE"; then
      echo "[FAIL] Unduhan Spark rusak. Hapus $SPARK_ARCHIVE lalu jalankan ulang."
      exit 1
    fi
  else
    echo "[WARN] File .sha512 tidak dapat diunduh; lanjut tanpa verifikasi checksum."
  fi

  TMP_SPARK="$TOOLS_DIR/_tmp_spark_extract"
  rm -rf "$TMP_SPARK" "$SPARK_DIR"
  mkdir -p "$TMP_SPARK"
  tar -xzf "$SPARK_ARCHIVE" -C "$TMP_SPARK"
  INNER_SPARK="$(find "$TMP_SPARK" -mindepth 1 -maxdepth 1 -type d | head -n 1)"
  if [ -z "$INNER_SPARK" ]; then
    echo "[FAIL] Isi arsip Spark tidak sesuai harapan."
    rm -rf "$TMP_SPARK"
    exit 1
  fi
  mv "$INNER_SPARK" "$SPARK_DIR"
  rm -rf "$TMP_SPARK"

  if [ "$ADOPTIUM_OS" = "mac" ] && command -v xattr >/dev/null 2>&1; then
    xattr -dr com.apple.quarantine "$SPARK_DIR" 2>/dev/null || true
  fi

  ACTIVE_SPARK_HOME="$SPARK_DIR"
  echo "[OK] Apache Spark $SPARK_VERSION terpasang di: $ACTIVE_SPARK_HOME"
fi

# --- 5. Paket Python (.venv) ---
echo ""
if [ "$SKIP_DEPS" -eq 1 ]; then
  echo "[5/6] Melewati pemasangan paket Python (--skip-deps)."
else
  echo "[5/6] Memasang paket Python (requirements.txt + pyspark==$PYSPARK_VERSION)..."
  uv pip install --python "$VENV_PY" -r "$PROJECT_ROOT/requirements.txt" "pyspark==${PYSPARK_VERSION}"
  "$VENV_PY" -c "import distutils.version; print('[OK] Shim distutils tersedia di .venv')" || {
    echo "[WARN] distutils belum tersedia. Coba pasang ulang setuptools..."
    uv pip install --python "$VENV_PY" --upgrade setuptools
  }
fi

# --- Opsional: Tailscale ---
if [ "$INSTALL_TAILSCALE" -eq 1 ]; then
  if command -v tailscale >/dev/null 2>&1; then
    echo "[SKIP] Tailscale sudah terpasang."
  elif [ "$ADOPTIUM_OS" = "mac" ] && command -v brew >/dev/null 2>&1; then
    echo "[INFO] Memasang Tailscale via Homebrew..."
    brew install --cask tailscale || echo "[WARN] Gagal pasang via brew; unduh manual di https://tailscale.com/download"
  else
    echo "[INFO] Untuk Tailscale di $OS_LABEL, unduh resmi dari: https://tailscale.com/download"
  fi
fi

# --- 6. Konfigurasi .env, hook .venv & check_env.py ---
echo ""
echo "[6/6] Mengonfigurasi .env dan hook aktivasi .venv..."
CFG_ARGS=("--project-root" "$PROJECT_ROOT" "--profile" "$PROFILE" "--java-home" "$ACTIVE_JAVA_HOME")
if [ -n "$ACTIVE_SPARK_HOME" ]; then
  CFG_ARGS+=("--spark-home" "$ACTIVE_SPARK_HOME")
fi
"$VENV_PY" "$PROJECT_ROOT/configure_env.py" "${CFG_ARGS[@]}"

if [ "$SKIP_VERIFY" -eq 0 ]; then
  echo ""
  export JAVA_HOME="$ACTIVE_JAVA_HOME"
  export PATH="$JAVA_HOME/bin:$PATH"
  if [ -n "$ACTIVE_SPARK_HOME" ]; then
    export SPARK_HOME="$ACTIVE_SPARK_HOME"
    export PATH="$SPARK_HOME/bin:$PATH"
  fi
  "$VENV_PY" "$PROJECT_ROOT/check_env.py" --strict
fi

echo ""
echo "Selesai! Langkah selanjutnya:"
echo "  source .venv/bin/activate"
echo "  python check_env.py"
echo "  (Beralih profil Tailscale kapan saja: python configure_env.py --profile tailscale)"
