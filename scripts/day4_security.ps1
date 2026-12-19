# Day 4, security part, in one go. Everything is also written to logs/day4_security.log.
#   Set-ExecutionPolicy -Scope Process Bypass; .\scripts\day4_security.ps1
# 1. adds the 4 missing passwords to .env (random values, never printed)
# 2. restarts the Thrift Server with mandatory login and waits until it answers
# 3. updates the Superset connection (password) and datasets, creates the Analyste / Operateur roles
# 4. runs the security checks (Thrift, Kafka ACLs, GDPR)
Set-Location (Join-Path $PSScriptRoot "..")
New-Item -ItemType Directory -Force logs | Out-Null
Start-Transcript -Path logs/day4_security.log -Force | Out-Null

Write-Host "== 1. passwords in .env ==" -ForegroundColor Cyan
$needed = "THRIFT_SUPERSET_PASSWORD", "THRIFT_OPERATOR_PASSWORD", "SUPERSET_ANALYST_PASSWORD", "SUPERSET_OPERATOR_PASSWORD"
$envText = Get-Content .env -Raw
foreach ($name in $needed) {
    if ($envText -match "(?m)^$name=\S") { Write-Host "$name already set" }
    else {
        $value = -join ((48..57) + (65..90) + (97..122) | Get-Random -Count 20 | ForEach-Object { [char]$_ })
        if (-not $envText.EndsWith("`n")) { Add-Content .env "" }
        Add-Content .env "$name=$value"
        $envText = Get-Content .env -Raw
        Write-Host "$name added (random value, see .env)"
    }
}

Write-Host "== 2. Thrift Server with login ==" -ForegroundColor Cyan
docker compose --profile core up -d --force-recreate thrift 2>&1 | Out-Host
$ready = $false
for ($i = 0; $i -lt 30 -and -not $ready; $i++) {
    Start-Sleep -Seconds 10
    $log = docker compose logs thrift 2>&1 | Out-String
    $ready = $log -match "ThriftBinaryCLIService on port 10000|Started ThriftBinaryCLIService"
}
if ($ready) { Write-Host "Thrift Server ready" } else { Write-Host "Thrift Server not ready after 5 min:"; docker compose logs --tail 40 thrift 2>&1 | Out-Host }

Write-Host "== 3. Superset ==" -ForegroundColor Cyan
.\.venv312\Scripts\python.exe scripts/superset_setup.py --space full --version v3 2>&1 | Out-Host
.\.venv312\Scripts\python.exe scripts/superset_setup.py --space demo --version v1 2>&1 | Out-Host
& .\scripts\superset_roles.ps1 2>&1 | Select-String -NotMatch "^\s*$|WARNING|DeprecationWarning|logging" | Out-Host

Write-Host "== 4. security checks ==" -ForegroundColor Cyan
& .\scripts\check_security.ps1 -Space full -Version v3 2>&1 | Out-Host

Stop-Transcript | Out-Null
Write-Host "`nLog: logs\day4_security.log (Claude can read it from the folder)"
