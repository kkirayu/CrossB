<#
.SYNOPSIS
    Bootstrapper lengkap Big Data Native untuk Windows (10/11).
.DESCRIPTION
    Mengunduh dan menyiapkan secara portabel di folder proyek (.tools dan .venv):
    - uv & Python 3.12 (.venv)
    - Eclipse Temurin JDK 17 (.tools\jdk-17)
    - Binary Apache Spark 3.5.3 Hadoop 3 (.tools\spark-3.5.3-bin-hadoop3) + cek SHA-512
    - Paket Python (requirements.txt + pyspark sesuai versions.env)
    - Folder placeholder Hadoop winutils (.tools\hadoop\bin) atau copy dari -HadoopBinSource
    - Konfigurasi .env, hook aktivasi .venv, dan check_env.py --strict
.EXAMPLE
    .\setup_windows.bat
    .\setup_windows.bat -DryRun
    .\setup_windows.bat -Profile tailscale
    .\setup_windows.bat -SkipSpark
#>

param(
    [switch]$DryRun,
    [switch]$SkipSpark,
    [switch]$SkipDeps,
    [switch]$SkipVerify,
    [switch]$ForceRedownload,
    [switch]$DownloadJdk,
    [switch]$InstallTailscale,
    [ValidateSet("local", "tailscale")]
    [string]$Profile = "local",
    [string]$HadoopBinSource = ""
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

# Pastikan TLS 1.2 aktif pada Windows PowerShell 5.1
try {
    [Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12 -bor [Net.ServicePointManager]::SecurityProtocol
} catch { }

$ProjectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ProjectRoot

function Read-EnvMap([string]$Path) {
    $map = @{}
    if (-not (Test-Path $Path)) { return $map }
    foreach ($raw in (Get-Content -Path $Path -Encoding UTF8)) {
        $line = $raw.Trim()
        if (-not $line -or $line.StartsWith("#") -or (-not $line.Contains("="))) { continue }
        $parts = $line.Split("=", 2)
        $k = $parts[0].Trim()
        $v = $parts[1].Trim().Trim('"').Trim("'")
        $map[$k] = $v
    }
    return $map
}

function Get-ConfigVal($Map, [string]$Key, [string]$Default) {
    if ($Map.ContainsKey($Key) -and $Map[$Key]) { return $Map[$Key] }
    return $Default
}

function Get-JavaMajor([string]$JavaExe) {
    if (-not (Test-Path $JavaExe)) { return $null }
    try {
        $out = (& $JavaExe -version 2>&1 | Select-Object -First 1) -as [string]
        if ($out -match 'version\s+"(\d+)(?:\.(\d+))?') {
            $first = [int]$Matches[1]
            $second = if ($Matches[2]) { [int]$Matches[2] } else { 0 }
            if ($first -eq 1) { return $second }
            return $first
        }
    } catch { }
    return $null
}

$Versions = Read-EnvMap (Join-Path $ProjectRoot "versions.env")
$PythonVersion   = Get-ConfigVal $Versions "PYTHON_VERSION" "3.12"
$JavaMajor       = Get-ConfigVal $Versions "JAVA_MAJOR" "17"
$SparkVersion    = Get-ConfigVal $Versions "SPARK_VERSION" "3.5.3"
$HadoopMajor     = Get-ConfigVal $Versions "HADOOP_MAJOR" "3"
$PySparkVersion  = Get-ConfigVal $Versions "PYSPARK_VERSION" $SparkVersion
$InstallSparkCfg = (Get-ConfigVal $Versions "INSTALL_SPARK_BINARY" "true").ToLower()
$AdoptiumBase    = Get-ConfigVal $Versions "ADOPTIUM_API_BASE" "https://api.adoptium.net/v3/binary/latest"
$SparkArchiveNm  = Get-ConfigVal $Versions "SPARK_ARCHIVE_NAME" "spark-$SparkVersion-bin-hadoop$HadoopMajor.tgz"
$SparkArchiveUrl = Get-ConfigVal $Versions "SPARK_ARCHIVE_URL" "https://archive.apache.org/dist/spark/spark-$SparkVersion/$SparkArchiveNm"
$SparkSha512Url  = Get-ConfigVal $Versions "SPARK_SHA512_URL" "$SparkArchiveUrl.sha512"

if ($InstallSparkCfg -eq "false" -or $InstallSparkCfg -eq "0") {
    $SkipSpark = $true
}
if ($ForceRedownload) {
    $DownloadJdk = $true
}

# Deteksi arsitektur CPU
$WinArch = if ($env:PROCESSOR_ARCHITECTURE -match "ARM64") { "aarch64" } else { "x64" }

$ToolsDir     = Join-Path $ProjectRoot ".tools"
$DlDir        = Join-Path $ToolsDir "downloads"
$JdkDir       = Join-Path $ToolsDir "jdk-$JavaMajor"
$SparkDir     = Join-Path $ToolsDir "spark-$SparkVersion-bin-hadoop$HadoopMajor"
$HadoopDir    = Join-Path $ToolsDir "hadoop"
$HadoopBinDir = Join-Path $HadoopDir "bin"
$VenvDir      = Join-Path $ProjectRoot ".venv"
$VenvPy       = Join-Path $VenvDir "Scripts\python.exe"
$JdkUrl       = "$AdoptiumBase/$JavaMajor/ga/windows/$WinArch/jdk/hotspot/normal/eclipse?project=jdk"
$JdkArchive   = Join-Path $DlDir "temurin-jdk$JavaMajor-windows-$WinArch.zip"
$SparkArchive = Join-Path $DlDir $SparkArchiveNm
$SparkShaFile = Join-Path $DlDir "$SparkArchiveNm.sha512"

# Deteksi JDK 17 yang sudah tersedia
$DetectedJavaHome = ""
if ((-not $DownloadJdk) -and (-not $ForceRedownload)) {
    $localJava = Join-Path $JdkDir "bin\java.exe"
    if ((Get-JavaMajor $localJava) -eq [int]$JavaMajor) {
        $DetectedJavaHome = $JdkDir
    } elseif ($env:JAVA_HOME) {
        $envJava = Join-Path $env:JAVA_HOME "bin\java.exe"
        if ((Get-JavaMajor $envJava) -eq [int]$JavaMajor) {
            $DetectedJavaHome = $env:JAVA_HOME
        }
    }
}

Write-Host "========================================================================"
Write-Host "  BIG DATA NATIVE — BOOTSTRAPPER (Windows / $WinArch)"
Write-Host "========================================================================"
Write-Host "  Folder Proyek : $ProjectRoot"
if ($ProjectRoot.Contains(" ")) {
    Write-Host "  [WARN] Path mengandung spasi! Skrip .bat Spark/Kafka rawan error jika ada spasi."
    Write-Host "         Disarankan memindahkan proyek ke mis. C:\bigdata\bigdata-launcher"
}
Write-Host "  Target Python : $PythonVersion (.venv)"
Write-Host "  Target JDK    : Temurin JDK $JavaMajor"
if (-not $SkipSpark) {
    Write-Host "  Binary Spark  : $SparkVersion (hadoop$HadoopMajor) -> $SparkDir"
} else {
    Write-Host "  Binary Spark  : dilewati (-SkipSpark / INSTALL_SPARK_BINARY=false)"
}
Write-Host "  Profil Net    : $Profile"
Write-Host "========================================================================"

$uvCmd = Get-Command uv -ErrorAction SilentlyContinue

if ($DryRun) {
    Write-Host ""
    Write-Host "[DRY-RUN] Rencana eksekusi (tidak ada file yang diunduh/diubah):"
    if ($uvCmd) {
        Write-Host "  [SKIP] uv sudah terpasang: $($uvCmd.Source)"
    } else {
        Write-Host "  [PLAN] Pasang uv dari https://astral.sh/uv/install.ps1"
    }
    if (Test-Path $VenvPy) {
        Write-Host "  [SKIP] .venv sudah ada: $VenvPy"
    } else {
        Write-Host "  [PLAN] uv python install $PythonVersion && uv venv --python $PythonVersion --seed .venv"
    }
    if ($DetectedJavaHome) {
        Write-Host "  [SKIP] JDK $JavaMajor sudah tersedia: $DetectedJavaHome"
    } else {
        Write-Host "  [PLAN] Unduh JDK $JavaMajor (.zip) dari:"
        Write-Host "         $JdkUrl"
        Write-Host "         -> ekstrak ke $JdkDir"
    }
    if (-not $SkipSpark) {
        if (Test-Path (Join-Path $SparkDir "bin\spark-submit.cmd")) {
            Write-Host "  [SKIP] Binary Spark sudah ada: $SparkDir"
        } else {
            Write-Host "  [PLAN] Unduh Spark $SparkVersion (~400 MB) dari:"
            Write-Host "         $SparkArchiveUrl"
            Write-Host "         -> verifikasi SHA-512 & ekstrak ke $SparkDir"
        }
    }
    if (-not $SkipDeps) {
        Write-Host "  [PLAN] Install requirements.txt + pyspark==$PySparkVersion ke .venv"
    }
    Write-Host "  [PLAN] Siapkan .tools\hadoop\bin (cek winutils.exe)"
    Write-Host "  [PLAN] Jalankan configure_env.py --profile $Profile"
    if (-not $SkipVerify) {
        Write-Host "  [PLAN] Jalankan check_env.py --strict"
    }
    exit 0
}

New-Item -ItemType Directory -Force -Path $DlDir | Out-Null

# --- 1. Pastikan uv terpasang ---
$env:PATH = "$env:USERPROFILE\.local\bin;$env:USERPROFILE\.cargo\bin;$env:PATH"
$uvCmd = Get-Command uv -ErrorAction SilentlyContinue
if (-not $uvCmd) {
    Write-Host ""
    Write-Host "[1/6] Memasang uv (manajer Python & .venv portabel)..."
    powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "irm https://astral.sh/uv/install.ps1 | iex"
    $env:PATH = "$env:USERPROFILE\.local\bin;$env:USERPROFILE\.cargo\bin;$env:PATH"
    $uvCmd = Get-Command uv -ErrorAction SilentlyContinue
    if (-not $uvCmd) {
        Write-Host "[FAIL] Gagal menemukan uv setelah instalasi. Buka ulang PowerShell lalu coba lagi."
        exit 1
    }
}
Write-Host "[OK] uv tersedia: $($uvCmd.Source)"

# --- 2. Python 3.12 + .venv ---
Write-Host ""
Write-Host "[2/6] Menyiapkan Python $PythonVersion dan virtual environment (.venv)..."
& $uvCmd.Source python install $PythonVersion
if ($LASTEXITCODE -ne 0) { throw "uv python install gagal." }

if (Test-Path $VenvPy) {
    $curPyMinor = (& $VenvPy -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')").Trim()
    if ($curPyMinor -eq $PythonVersion) {
        Write-Host "[SKIP] .venv Python $curPyMinor sudah siap."
    } else {
        Write-Host "[WARN] .venv saat ini memakai Python $curPyMinor (target: $PythonVersion)."
        Write-Host "       Hapus folder .venv lalu jalankan ulang jika ingin mengganti ke $PythonVersion."
    }
} else {
    & $uvCmd.Source venv --python $PythonVersion --seed $VenvDir
    if ($LASTEXITCODE -ne 0) { throw "uv venv gagal." }
    Write-Host "[OK] .venv Python $PythonVersion dibuat."
}

# --- 3. JDK 17 (Eclipse Temurin) ---
Write-Host ""
Write-Host "[3/6] Menyiapkan JDK $JavaMajor..."
$ActiveJavaHome = ""
if ($DetectedJavaHome) {
    $ActiveJavaHome = $DetectedJavaHome
    Write-Host "[SKIP] Menggunakan JDK $JavaMajor yang sudah tersedia: $ActiveJavaHome"
} else {
    if ($ForceRedownload -or (-not (Test-Path $JdkArchive)) -or ((Get-Item $JdkArchive).Length -eq 0)) {
        Write-Host "       Mengunduh Eclipse Temurin JDK $JavaMajor (windows/$WinArch)..."
        Invoke-WebRequest -Uri $JdkUrl -OutFile $JdkArchive -UseBasicParsing
    } else {
        Write-Host "[INFO] Memakai arsip cache: $JdkArchive"
    }

    $TmpJdk = Join-Path $ToolsDir "_tmp_jdk_extract"
    if (Test-Path $TmpJdk) { Remove-Item -Recurse -Force $TmpJdk }
    if (Test-Path $JdkDir) { Remove-Item -Recurse -Force $JdkDir }
    New-Item -ItemType Directory -Force -Path $TmpJdk | Out-Null

    Write-Host "       Mengekstrak JDK $JavaMajor..."
    Expand-Archive -Path $JdkArchive -DestinationPath $TmpJdk -Force
    $InnerJdk = Get-ChildItem -Path $TmpJdk -Directory | Select-Object -First 1
    if (-not $InnerJdk) {
        Remove-Item -Recurse -Force $TmpJdk
        throw "Isi arsip JDK tidak sesuai harapan."
    }
    Move-Item -Path $InnerJdk.FullName -Destination $JdkDir
    Remove-Item -Recurse -Force $TmpJdk

    if (-not (Test-Path (Join-Path $JdkDir "bin\java.exe"))) {
        throw "bin\java.exe tidak ditemukan setelah ekstraksi ke $JdkDir"
    }
    $ActiveJavaHome = $JdkDir
    Write-Host "[OK] JDK $JavaMajor terpasang di: $ActiveJavaHome"
}

# --- 4. Binary Apache Spark ---
$ActiveSparkHome = ""
Write-Host ""
if ($SkipSpark) {
    Write-Host "[4/6] Melewati unduhan binary Apache Spark."
} elseif ((-not $ForceRedownload) -and (Test-Path (Join-Path $SparkDir "bin\spark-submit.cmd"))) {
    $ActiveSparkHome = $SparkDir
    Write-Host "[4/6] [SKIP] Binary Apache Spark sudah ada: $ActiveSparkHome"
} else {
    Write-Host "[4/6] Menyiapkan binary Apache Spark $SparkVersion (hadoop$HadoopMajor)..."
    if ($ForceRedownload -or (-not (Test-Path $SparkArchive)) -or ((Get-Item $SparkArchive).Length -eq 0)) {
        Write-Host "       Mengunduh $SparkArchiveNm (~400 MB)..."
        Invoke-WebRequest -Uri $SparkArchiveUrl -OutFile $SparkArchive -UseBasicParsing
    } else {
        Write-Host "[INFO] Memakai arsip cache: $SparkArchive"
    }

    $shaDownloaded = $false
    try {
        Invoke-WebRequest -Uri $SparkSha512Url -OutFile $SparkShaFile -UseBasicParsing
        $shaDownloaded = $true
    } catch {
        Write-Host "[WARN] File .sha512 tidak dapat diunduh; lanjut tanpa verifikasi checksum."
    }
    if ($shaDownloaded) {
        & $VenvPy (Join-Path $ProjectRoot "configure_env.py") --verify-sha512 $SparkArchive $SparkShaFile
        if ($LASTEXITCODE -ne 0) {
            throw "Verifikasi SHA-512 gagal! Hapus $SparkArchive lalu jalankan ulang."
        }
    }

    $tarExe = Get-Command tar.exe -ErrorAction SilentlyContinue
    if (-not $tarExe) {
        throw "tar.exe tidak ditemukan (Windows 10 1803+ / Windows 11 umumnya sudah menyertakan tar.exe). Ekstrak manual $SparkArchive ke $SparkDir."
    }

    $TmpSpark = Join-Path $ToolsDir "_tmp_spark_extract"
    if (Test-Path $TmpSpark) { Remove-Item -Recurse -Force $TmpSpark }
    if (Test-Path $SparkDir) { Remove-Item -Recurse -Force $SparkDir }
    New-Item -ItemType Directory -Force -Path $TmpSpark | Out-Null

    Write-Host "       Mengekstrak Apache Spark..."
    & $tarExe.Source -xzf $SparkArchive -C $TmpSpark
    if ($LASTEXITCODE -ne 0) { throw "Ekstraksi tar.exe gagal." }
    $InnerSpark = Get-ChildItem -Path $TmpSpark -Directory | Select-Object -First 1
    if (-not $InnerSpark) {
        Remove-Item -Recurse -Force $TmpSpark
        throw "Isi arsip Spark tidak sesuai harapan."
    }
    Move-Item -Path $InnerSpark.FullName -Destination $SparkDir
    Remove-Item -Recurse -Force $TmpSpark

    $ActiveSparkHome = $SparkDir
    Write-Host "[OK] Apache Spark $SparkVersion terpasang di: $ActiveSparkHome"
}

# --- 4b. Folder placeholder Hadoop winutils.exe (Windows Native) ---
New-Item -ItemType Directory -Force -Path $HadoopBinDir | Out-Null
$WinutilsReadme = Join-Path $HadoopDir "README_WINUTILS.txt"
@"
Windows Native — Hadoop winutils.exe & hadoop.dll
=================================================
Apache tidak menyediakan biner resmi winutils.exe untuk Windows.
Jika Spark memunculkan error saat menulis file lokal (save/parquet/csv):

Opsi 1 (Paling stabil & disarankan):
  Gunakan WSL2 (Ubuntu), lalu jalankan ./setup_unix.sh di dalam WSL2.

Opsi 2 (Windows Native):
  Jika dosen/tim menyediakan winutils.exe & hadoop.dll yang cocok dengan
  versi Hadoop di Spark ($HadoopMajor.x), salin keduanya ke:
    $HadoopBinDir
  Lalu jalankan ulang:
    python configure_env.py
"@ | Set-Content -Path $WinutilsReadme -Encoding UTF8

$ActiveHadoopHome = ""
if ($HadoopBinSource -and (Test-Path $HadoopBinSource)) {
    Copy-Item -Path (Join-Path $HadoopBinSource "winutils.exe") -Destination $HadoopBinDir -Force -ErrorAction SilentlyContinue
    Copy-Item -Path (Join-Path $HadoopBinSource "hadoop.dll") -Destination $HadoopBinDir -Force -ErrorAction SilentlyContinue
}
if (Test-Path (Join-Path $HadoopBinDir "winutils.exe")) {
    $ActiveHadoopHome = $HadoopDir
    Write-Host "[OK] winutils.exe ditemukan di $HadoopBinDir"
} elseif ($env:HADOOP_HOME -and (Test-Path (Join-Path $env:HADOOP_HOME "bin\winutils.exe"))) {
    $ActiveHadoopHome = $env:HADOOP_HOME
    Write-Host "[OK] Menggunakan HADOOP_HOME sistem: $ActiveHadoopHome"
} else {
    Write-Host "[INFO] winutils.exe belum ada (lihat .tools\hadoop\README_WINUTILS.txt)."
}

# --- 5. Paket Python (.venv) ---
Write-Host ""
if ($SkipDeps) {
    Write-Host "[5/6] Melewati pemasangan paket Python (-SkipDeps)."
} else {
    Write-Host "[5/6] Memasang paket Python (requirements.txt + pyspark==$PySparkVersion)..."
    & $uvCmd.Source pip install --python $VenvPy -r (Join-Path $ProjectRoot "requirements.txt") "pyspark==$PySparkVersion"
    if ($LASTEXITCODE -ne 0) { throw "Instalasi paket Python gagal." }

    & $VenvPy -c "import distutils.version; print('[OK] Shim distutils tersedia di .venv')"
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[WARN] distutils belum tersedia; mencoba upgrade setuptools..."
        & $uvCmd.Source pip install --python $VenvPy --upgrade setuptools
    }
}

# --- Opsional: Tailscale ---
if ($InstallTailscale) {
    $tsCmd = Get-Command tailscale -ErrorAction SilentlyContinue
    if ($tsCmd) {
        Write-Host "[SKIP] Tailscale sudah terpasang."
    } else {
        $wgCmd = Get-Command winget -ErrorAction SilentlyContinue
        if ($wgCmd) {
            Write-Host "[INFO] Memasang Tailscale via winget..."
            & $wgCmd.Source install --id Tailscale.Tailscale -e --accept-source-agreements --accept-package-agreements
        } else {
            Write-Host "[INFO] Unduh Tailscale resmi dari: https://tailscale.com/download/windows"
        }
    }
}

# --- 6. Konfigurasi .env, hook .venv & check_env.py ---
Write-Host ""
Write-Host "[6/6] Mengonfigurasi .env dan hook aktivasi .venv..."
$cfgArgs = @((Join-Path $ProjectRoot "configure_env.py"), "--project-root", $ProjectRoot, "--profile", $Profile, "--java-home", $ActiveJavaHome)
if ($ActiveSparkHome) {
    $cfgArgs += @("--spark-home", $ActiveSparkHome)
}
if ($ActiveHadoopHome) {
    $cfgArgs += @("--hadoop-home", $ActiveHadoopHome)
}
& $VenvPy @cfgArgs
if ($LASTEXITCODE -ne 0) { throw "configure_env.py gagal." }

if (-not $SkipVerify) {
    Write-Host ""
    $env:PYTHONUTF8 = "1"
    $env:JAVA_HOME = $ActiveJavaHome
    $env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
    if ($ActiveSparkHome) {
        $env:SPARK_HOME = $ActiveSparkHome
        $env:PATH = "$env:SPARK_HOME\bin;$env:PATH"
    }
    if ($ActiveHadoopHome) {
        $env:HADOOP_HOME = $ActiveHadoopHome
        $env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
    }
    & $VenvPy (Join-Path $ProjectRoot "check_env.py") --strict
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[WARN] check_env.py mendeteksi item [FAIL]; periksa laporan di atas."
        exit 1
    }
}

Write-Host ""
Write-Host "Selesai! Langkah selanjutnya:"
Write-Host "  .\.venv\Scripts\Activate.ps1"
Write-Host "  python check_env.py"
Write-Host "  (Beralih profil Tailscale kapan saja: python configure_env.py --profile tailscale)"
