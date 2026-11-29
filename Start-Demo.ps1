param(
    [switch]$Bootstrap,
    [switch]$SkipHadoop,
    [int]$ApiPort = 8000,
    [int]$WebPort = 5173
)

$ErrorActionPreference = 'Stop'
$projectRoot = [IO.Path]::GetFullPath($PSScriptRoot)
Set-Location $projectRoot

$pythonExe = (Get-Command python -ErrorAction Stop).Source
$npmExe = (Get-Command npm.cmd -ErrorAction Stop).Source

function Test-HttpReady {
    param([string]$Url)
    try {
        $resp = Invoke-WebRequest -Uri $Url -UseBasicParsing -TimeoutSec 2
        return ($resp.StatusCode -ge 200 -and $resp.StatusCode -lt 500)
    } catch {
        return $false
    }
}

function Test-TcpPortOpen {
    param([string]$HostName = '127.0.0.1', [int]$Port)
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $client.BeginConnect($HostName, $Port, $null, $null)
        if ($iar.AsyncWaitHandle.WaitOne(300, $false)) {
            $client.EndConnect($iar)
            return $true
        }
        return $false
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

Write-Host '[1/4] Khoi dong Docker PostgreSQL (va HDFS/Flume neu can)...' -ForegroundColor Cyan
if ($SkipHadoop) {
    docker compose -f compose.yaml -f compose.datanodes.yaml -f compose.demo.yaml up -d postgres
    if ($LASTEXITCODE -ne 0) { throw 'Khong khoi dong duoc container PostgreSQL.' }
} else {
    $prevPref = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    docker start hadoop-demo-namenode-1 hadoop-demo-datanode1-1 hadoop-demo-datanode2-1 hadoop-demo-datanode3-1 2>$null | Out-Null
    $ErrorActionPreference = $prevPref

    docker compose -f compose.yaml -f compose.datanodes.yaml -f compose.demo.yaml up -d postgres
    if ($LASTEXITCODE -ne 0) { throw 'Khong khoi dong duoc container PostgreSQL.' }
    Start-Sleep -Seconds 2
    docker compose -f compose.yaml -f compose.datanodes.yaml -f compose.demo.yaml up -d hdfs-init flume
}

Write-Host '      Dang cho PostgreSQL san sang tai 127.0.0.1:5432...' -ForegroundColor DarkGray
$pgReady = $false
$prevPref = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
for ($i = 0; $i -lt 30; $i++) {
    & $pythonExe -c "import psycopg; conn=psycopg.connect('postgresql://bigdata:bigdata_rcm@127.0.0.1:5432/rcm_warehouse', connect_timeout=2); conn.close()" 2>$null
    if ($LASTEXITCODE -eq 0) {
        $pgReady = $true
        break
    }
    Start-Sleep -Seconds 1
}
$ErrorActionPreference = $prevPref
if (-not $pgReady) {
    throw 'PostgreSQL tai 127.0.0.1:5432 khong san sang sau 30 giay. Hay kiem tra Docker Desktop va container postgres.'
}

$needBootstrap = $Bootstrap
if (-not $needBootstrap) {
    $prevPref = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $countOut = & $pythonExe -c "import psycopg; conn=psycopg.connect('postgresql://bigdata:bigdata_rcm@127.0.0.1:5432/rcm_warehouse'); print(conn.execute('SELECT COUNT(*) FROM items').fetchone()[0]); conn.close()" 2>$null
    $probeExit = $LASTEXITCODE
    $ErrorActionPreference = $prevPref
    if ($probeExit -ne 0 -or -not $countOut -or [int]($countOut.Trim()) -eq 0) {
        $needBootstrap = $true
    }
}

if ($needBootstrap) {
    Write-Host '[2/4] Dang nap du lieu Warehouse (items/users/reviews/serving)...' -ForegroundColor Cyan
    & $pythonExe -X utf8 tools/warehouse/bootstrap_warehouse.py
    if ($LASTEXITCODE -ne 0) { throw 'Nap du lieu Warehouse that bai.' }
} else {
    Write-Host '[2/4] PostgreSQL Warehouse da co san du lieu, bo qua bootstrap.' -ForegroundColor Green
}

$logDir = Join-Path $projectRoot 'outputs'
if (-not (Test-Path $logDir)) { New-Item -ItemType Directory -Path $logDir -Force | Out-Null }
$apiOutLog = Join-Path $logDir 'demo-api.out.log'
$apiErrLog = Join-Path $logDir 'demo-api.err.log'
$webOutLog = Join-Path $logDir 'demo-web.out.log'
$webErrLog = Join-Path $logDir 'demo-web.err.log'

$apiProc = $null
$webProc = $null
$apiHealthUrl = "http://127.0.0.1:$ApiPort/api/health"

try {
    if (Test-HttpReady $apiHealthUrl) {
        Write-Host "[3/4] Phat hien FastAPI Backend da chay san tai http://127.0.0.1:$ApiPort." -ForegroundColor Yellow
    } elseif (Test-TcpPortOpen -Port $ApiPort) {
        throw "Cong $ApiPort dang bi tien trinh khac chiem nhung khong phai FastAPI Backend. Hay dung tien trinh do hoac chay voi -ApiPort 8001."
    } else {
        Write-Host "[3/4] Khoi dong FastAPI Backend tai http://127.0.0.1:$ApiPort ..." -ForegroundColor Cyan
        $apiProc = Start-Process -FilePath $pythonExe `
            -ArgumentList '-m', 'uvicorn', 'apps.api.main:app', '--host', '127.0.0.1', '--port', "$ApiPort" `
            -WorkingDirectory $projectRoot `
            -RedirectStandardOutput $apiOutLog `
            -RedirectStandardError $apiErrLog `
            -PassThru

        $apiReady = $false
        for ($i = 0; $i -lt 50; $i++) {
            if ($apiProc.HasExited) {
                break
            }
            if (Test-HttpReady $apiHealthUrl) {
                $apiReady = $true
                break
            }
            Start-Sleep -Milliseconds 500
        }

        if (-not $apiReady) {
            Write-Host '--- Log loi FastAPI Backend ---' -ForegroundColor Red
            if (Test-Path $apiErrLog) { Get-Content $apiErrLog -Tail 30 }
            if (Test-Path $apiOutLog) { Get-Content $apiOutLog -Tail 20 }
            throw "FastAPI Backend khong khoi dong duoc tai http://127.0.0.1:$ApiPort (xem $apiErrLog)."
        }
    }

    $webUrl = "http://127.0.0.1:$WebPort"
    if (Test-HttpReady $webUrl) {
        Write-Host "[4/4] Phat hien Vite UI da chay san tai $webUrl." -ForegroundColor Yellow
    } else {
        Write-Host "[4/4] Khoi dong React Vite UI tai $webUrl (proxy -> 127.0.0.1:$ApiPort) ..." -ForegroundColor Cyan
        $webRoot = Join-Path $projectRoot 'apps/web'
        $prevApiTarget = $env:VITE_API_TARGET
        $env:VITE_API_TARGET = "http://127.0.0.1:$ApiPort"
        try {
            $webProc = Start-Process -FilePath $npmExe `
                -ArgumentList 'run', 'dev', '--', '--host', '127.0.0.1', '--port', "$WebPort" `
                -WorkingDirectory $webRoot `
                -RedirectStandardOutput $webOutLog `
                -RedirectStandardError $webErrLog `
                -PassThru
        } finally {
            if ($null -eq $prevApiTarget) {
                Remove-Item Env:VITE_API_TARGET -ErrorAction SilentlyContinue
            } else {
                $env:VITE_API_TARGET = $prevApiTarget
            }
        }

        $webReady = $false
        for ($i = 0; $i -lt 30; $i++) {
            if ($webProc.HasExited) { break }
            if (Test-HttpReady $webUrl) {
                $webReady = $true
                break
            }
            Start-Sleep -Milliseconds 500
        }
        if (-not $webReady) {
            Write-Host '--- Log loi Vite UI ---' -ForegroundColor Red
            if (Test-Path $webErrLog) { Get-Content $webErrLog -Tail 30 }
            if (Test-Path $webOutLog) { Get-Content $webOutLog -Tail 20 }
            throw "Vite UI khong khoi dong duoc tai $webUrl (xem $webErrLog)."
        }
    }

    Write-Host ''
    Write-Host "Demo san sang! Mo trinh duyet tai: http://127.0.0.1:$WebPort" -ForegroundColor Green
    Write-Host "API Docs (Swagger):              http://127.0.0.1:$ApiPort/docs" -ForegroundColor Green
    Write-Host "HDFS NameNode UI:                http://127.0.0.1:9870" -ForegroundColor Green
    Write-Host "Log API/Web:                     $apiErrLog | $webOutLog" -ForegroundColor DarkGray
    Write-Host 'Nhan Ctrl+C hoac Enter de dung ca Backend & Frontend...' -ForegroundColor Yellow

    Read-Host | Out-Null
} finally {
    if ($apiProc -and -not $apiProc.HasExited) { Stop-Process -Id $apiProc.Id -Force -ErrorAction SilentlyContinue }
    if ($webProc -and -not $webProc.HasExited) { Stop-Process -Id $webProc.Id -Force -ErrorAction SilentlyContinue }
    Write-Host 'Da dung FastAPI & Vite UI.' -ForegroundColor Cyan
}
