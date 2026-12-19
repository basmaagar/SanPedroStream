# Security checks of the acceptance criteria (Kafka ACLs, Thrift login and scope, GDPR).
#   .\scripts\check_security.ps1 -Space full -Version v3
# Prints PASS / FAIL per check and a total; the output goes in the report.
param([string]$Space = "full", [string]$Version = "v3")
Set-Location (Join-Path $PSScriptRoot "..")
function EnvValue($name) {
    $line = Get-Content .env | Select-String "^$name=" | Select-Object -First 1
    if (-not $line) { throw "$name is missing from .env" }
    return (($line.Line -replace "^$name=", "") -replace "\s+#.*$", "").Trim()
}
$script:fails = 0
function Check($label, $expectOk, $output) {
    $text = ($output | Out-String)
    $failed = $text -match "Error:|Exception|Could not open|Peer indicated failure|AccessDenied|Forbidden|Status Code: 403"
    $ok = -not $failed
    # a missing table proves nothing (a denial would pass for the wrong reason): always a failure
    if ($text -match "TABLE_OR_VIEW_NOT_FOUND|42P01") {
        Write-Host "FAIL  $label (table not found: wrong -Space / -Version?)" -ForegroundColor Red; $script:fails++; return
    }
    if ($ok -eq $expectOk) { Write-Host "PASS  $label" -ForegroundColor Green }
    else { Write-Host "FAIL  $label" -ForegroundColor Red; Write-Host ($text.Trim() -split "`n" | Select-Object -Last 5 | Out-String); $script:fails++ }
}

Write-Host "== Thrift Server (Spark SQL) ==" -ForegroundColor Cyan
$op = EnvValue "THRIFT_OPERATOR_PASSWORD"
# beeline reads stdin after -e when it is not a terminal: give it an empty stdin (< /dev/null)
function Beeline($user, $password, $sql) {
    docker compose exec -T thrift bash -c "timeout 120 /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 -n $user -p $password -e '$sql' < /dev/null" 2>&1 | ForEach-Object { "$_" }   # stderr lines as plain text
}
Check "connection without password is refused" $false (Beeline "intruder" "wrong" "SELECT 1")
Check "operator reads Gold" $true (Beeline "operator" $op "SELECT count(*) FROM gold_$Space.gold_waiting_episodes_$Version")
Check "operator cannot read Silver (MinIO identity limited to Gold)" $false `
    (Beeline "operator" $op "SELECT count(*) FROM silver_$Space.silver_ais_clean_$Version")
Check "operator cannot read Bronze" $false `
    (Beeline "operator" $op "SELECT count(*) FROM bronze_$Space.bronze_ais_raw_$Version")

Write-Host "== Kafka ACLs ==" -ForegroundColor Cyan
docker compose --profile core run --rm --no-deps -v ./scripts/check_kafka_acls.sh:/check.sh:ro --entrypoint bash kafka-init /check.sh
if ($LASTEXITCODE -ne 0) { $script:fails += $LASTEXITCODE }

Write-Host "== GDPR: Silver and Gold of $Space/$Version ==" -ForegroundColor Cyan
docker compose --profile tools run --rm spark-local /app/spark/jobs/check_gdpr.py --space $Space --version $Version 2>&1 |
    Select-String "^(PASS|FAIL|SKIP|==)"
if ($LASTEXITCODE -ne 0) { $script:fails++ }

Write-Host ""
if ($script:fails -eq 0) { Write-Host "ALL SECURITY CHECKS PASSED" -ForegroundColor Green }
else { Write-Host "$($script:fails) security check(s) FAILED" -ForegroundColor Red }
