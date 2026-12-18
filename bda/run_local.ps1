# YieldWise big data pipeline - one-click local run (Windows PowerShell)
# Run once per window first:  Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
# Then:                        .\run_local.ps1
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

$py = ".\.venv\Scripts\python.exe"
if (-not (Test-Path $py)) {
    Write-Host "[setup] creating .venv and installing requirements (first run only)..."
    if (Get-Command py -ErrorAction SilentlyContinue) { py -3 -m venv .venv } else { python -m venv .venv }
    & $py -m pip install --upgrade pip
    & $py -m pip install -r requirements.txt
}

if (-not (Get-Command java -ErrorAction SilentlyContinue)) {
    throw "Java was not found. Install Java 17 or 21 (see the setup guide), open a new PowerShell window and try again."
}

$t0 = Get-Date
Write-Host "`n[1/3] Generating synthetic data (2M advisory requests)..." -ForegroundColor Green
& $py data_generator.py
if ($LASTEXITCODE -ne 0) { throw "generator failed" }

Write-Host "`n[2/3] Spark batch job (clean, analytics, K-Means, Random Forest, export)..." -ForegroundColor Green
& $py batch_analytics.py
if ($LASTEXITCODE -ne 0) { throw "batch job failed" }

Write-Host "`n[3/3] Hive tables + queries (local metastore)..." -ForegroundColor Green
& $py hive\run_hive_local.py
if ($LASTEXITCODE -ne 0) { throw "hive step failed" }

$mins = [math]::Round(((Get-Date) - $t0).TotalMinutes, 1)
Write-Host "`nDone in $mins min. Open ..\analytics.html (or run: python -m http.server 8765 in the YieldWise folder)." -ForegroundColor Cyan
Write-Host "Live streaming demo: two terminals ->  $py streaming\stream_job.py --reset   and   $py streaming\producer.py"
