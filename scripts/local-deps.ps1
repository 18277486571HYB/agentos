param(
    [ValidateSet("Up", "Status", "Down", "Reset")]
    [string]$Action = "Up"
)

$ErrorActionPreference = "Stop"
$composeFile = Join-Path $PSScriptRoot "..\deploy\docker-compose.local.yml"
$envFile = Join-Path $PSScriptRoot "..\deploy\.env.local"

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw "Docker Compose is required for local dependencies. Install Docker Desktop and retry."
}

function Invoke-Compose {
    param([string[]]$Arguments)
    & docker compose --project-name agentos-local --env-file $envFile -f $composeFile @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "docker compose $($Arguments -join ' ') failed with exit code $LASTEXITCODE"
    }
}

function New-LocalPassword {
    $bytes = [byte[]]::new(32)
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
    return (-join ($bytes | ForEach-Object { $_.ToString("x2") }))
}

if ($Action -eq "Up" -and -not (Test-Path -LiteralPath $envFile)) {
    $credentials = @(
        "AGENTOS_LOCAL_POSTGRES_PASSWORD=$(New-LocalPassword)"
        "AGENTOS_LOCAL_RABBITMQ_PASSWORD=$(New-LocalPassword)"
        "AGENTOS_LOCAL_MINIO_PASSWORD=$(New-LocalPassword)"
    )
    # Docker Compose 解析环境文件时不能包含 UTF-8 BOM（Windows PowerShell 的默认行为）。
    [System.IO.File]::WriteAllLines($envFile, $credentials, [System.Text.UTF8Encoding]::new($false))
}
if (-not (Test-Path -LiteralPath $envFile)) {
    throw "Local credentials file is missing. Run .\scripts\local-deps.ps1 -Action Up first."
}

switch ($Action) {
    "Up" {
        Invoke-Compose @("config", "--quiet")
        Invoke-Compose @("up", "--wait", "--wait-timeout", "120")
        $minioPort = 59000
        $portLine = Get-Content -LiteralPath $envFile | Where-Object { $_ -match '^AGENTOS_LOCAL_MINIO_PORT=' } | Select-Object -Last 1
        if ($portLine) { $minioPort = [int](($portLine -split '=', 2)[1]) }
        $healthy = $false
        for ($attempt = 1; $attempt -le 12; $attempt++) {
            try {
                $response = Invoke-WebRequest -Uri "http://127.0.0.1:$minioPort/minio/health/live" -UseBasicParsing -TimeoutSec 3
                if ($response.StatusCode -eq 200) { $healthy = $true; break }
            } catch [System.Net.WebException] {
                # 容器可能已经运行，但 HTTP 监听器尚未就绪。
            }
            Start-Sleep -Seconds 2
        }
        if (-not $healthy) { throw "MinIO did not become healthy on 127.0.0.1:$minioPort; inspect docker compose logs." }
        Write-Output "AgentOS local dependencies are healthy; credentials are in ignored deploy/.env.local."
    }
    "Status" { Invoke-Compose @("ps") }
    "Down" { Invoke-Compose @("down") }
    "Reset" {
        # 这里只删除固定的 agentos-local Compose 项目及其命名卷。
        Invoke-Compose @("down", "--volumes")
        Write-Output "AgentOS local data volumes removed. Credentials remain in deploy/.env.local."
    }
}
