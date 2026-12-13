# Reproducible environment setup: Pandas vs PySpark RDD benchmark
#
# Run from PowerShell (no admin rights required):
#   powershell -ExecutionPolicy Bypass -File .\env\setup_env.ps1
#
# Everything heavy is placed on the D: drive because the C: drive on this
# machine has very little free space. Nothing is installed system-wide.

$ErrorActionPreference = "Stop"

$RepoRoot   = Split-Path -Parent $PSScriptRoot
$VenvDir    = Join-Path $RepoRoot ".venv"
$PythonExe  = Join-Path $VenvDir "Scripts\python.exe"
$BasePython = "C:\Program Files\Python311\python.exe"
$CacheDir   = "D:\cache\pip"
$TempDir    = "D:\temp"
$HadoopDir  = "D:\hadoop"
$HadoopBin  = Join-Path $HadoopDir "bin"
$HadoopVer  = "3.3.6"
$WinUtilsBase = "https://github.com/cdarlint/winutils/raw/master/hadoop-$HadoopVer/bin"

function Write-Step($message) { Write-Host "`n==> $message" -ForegroundColor Cyan }

Write-Step "Creating directories on D:"
New-Item -ItemType Directory -Force -Path $CacheDir, $TempDir, $HadoopBin, (Join-Path $RepoRoot "data") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $RepoRoot "benchmarks\results\charts") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $RepoRoot "benchmarks\results\outputs") | Out-Null

Write-Step "Creating virtual environment"
if (-not (Test-Path $PythonExe)) {
    & $BasePython -m venv $VenvDir
}
& $PythonExe --version

Write-Step "Redirecting pip cache / temp to D:"
$env:PIP_CACHE_DIR = $CacheDir
$env:TMP = $TempDir
$env:TEMP = $TempDir
$env:HADOOP_HOME = $HadoopDir
$env:PATH = "$HadoopBin;$env:PATH"
$env:SPARK_LOCAL_IP = "127.0.0.1"
$env:PYSPARK_PYTHON = $PythonExe
$env:PYSPARK_DRIVER_PYTHON = $PythonExe

Write-Step "Installing Python dependencies"
& $PythonExe -m pip install --upgrade pip
& $PythonExe -m pip install -r (Join-Path $RepoRoot "requirements.txt")

Write-Step "Fetching winutils.exe and hadoop.dll (Hadoop $HadoopVer)"
foreach ($name in @("winutils.exe", "hadoop.dll")) {
    $target = Join-Path $HadoopBin $name
    if (-not (Test-Path $target)) {
        curl.exe -sSL -o $target "$WinUtilsBase/$name"
    }
}
Get-ChildItem $HadoopBin | Select-Object Name, Length

Write-Step "Downloading the 12 NYC TLC 2024 parquet files (~661 MB)"
$base = "https://d37ci6vzurychx.cloudfront.net/trip-data"
$dataDir = Join-Path $RepoRoot "data"
1..12 | ForEach-Object {
    $month = "{0:D2}" -f $_
    $file  = "yellow_tripdata_2024-$month.parquet"
    $out   = Join-Path $dataDir $file
    if ((Test-Path $out) -and ((Get-Item $out).Length -gt 40MB)) {
        Write-Host "  exists, skipping $file"
    } else {
        curl.exe -sSL --retry 3 -o $out "$base/$file"
        Write-Host ("  {0} {1:N1} MB" -f $file, ((Get-Item $out).Length / 1MB))
    }
}

Write-Step "Verifying the environment"
& $PythonExe -c "import pandas, pyarrow, pyspark, psutil, matplotlib; print('pandas', pandas.__version__); print('pyarrow', pyarrow.__version__); print('pyspark', pyspark.__version__); print('psutil', psutil.__version__); print('matplotlib', matplotlib.__version__)"

Write-Host "`nSetup complete." -ForegroundColor Green
Write-Host "Run the benchmark with:"
Write-Host "  .\.venv\Scripts\python.exe -m benchmarks.run_benchmarks --months 1,3,6,12 --repeats 3"
