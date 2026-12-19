# Builds the whole project on a machine where the core stack already runs (docker compose --profile core up -d,
# connectors registered, zones loaded): full history, model, demo space, dashboards, checks.
#
#   .\scripts\bootstrap.ps1                    # every stage not done yet, in order (several hours)
#   .\scripts\bootstrap.ps1 -Only demo         # one stage
#   .\scripts\bootstrap.ps1 -Redo train        # run a stage again even if done
#
# Stages (each writes logs\bootstrap_<stage>.done when it succeeds, so a rerun skips it):
#   full-kafka     98 days of AIS (2021-08-25 .. 2021-11-30) into ais.replay, full speed
#   full-lake      Kafka -> Bronze -> Silver of full/v3, then Gold in date order (backfill), rules v2
#   train          3 algorithms + median compared in MLflow, winner registered as waiting_time_model@reference
#   full-predict   Gold of full/v3 recomputed with the model, so the full dashboard has its predictions
#   demo           ais.demo seeded with 2021-10-25 .. 2021-11-07, demo/v1 built (rules v3), views switched to v1
#   dashboards     Superset (full v3, demo "version active"), roles Analyste / Operateur
#   checks         security checks (Thrift, Kafka ACLs, GDPR) on full/v3
# Log of the whole run: logs\bootstrap.log
param([string]$Only = "", [string]$Redo = "")
Set-Location (Join-Path $PSScriptRoot "..")
New-Item -ItemType Directory -Force logs | Out-Null
Start-Transcript -Path logs\bootstrap.log -Append | Out-Null

function Say($msg, $color = "White") { Write-Host "$(Get-Date -Format T)  $msg" -ForegroundColor $color }
function Done($stage) { Test-Path "logs\bootstrap_$stage.done" }
function Mark($stage, $seconds) { Set-Content "logs\bootstrap_$stage.done" "$(Get-Date -Format s) $([math]::Round($seconds)) s" }
function Fail($msg) { Say "FAILED: $msg" Red; Stop-Transcript | Out-Null; exit 1 }
function Run($label, [scriptblock]$cmd) {
    Say "-> $label" Cyan
    & $cmd
    if ($LASTEXITCODE -ne 0) { Fail "$label (exit code $LASTEXITCODE)" }
}
function WaitSpool($space) {   # Kafka Connect has read every file the simulator wrote
    Say "waiting for Kafka Connect to read data\spool\$space\in ..." Cyan
    while ((Get-ChildItem "data\spool\$space\in" -Filter "ais_*.json" -ErrorAction SilentlyContinue).Count -gt 0) {
        Start-Sleep 15
    }
    $err = (Get-ChildItem "data\spool\$space\error" -ErrorAction SilentlyContinue).Count
    Say "spool $space empty ($err file(s) in error)" Green
}
function SparkLocal([string[]]$jobArgs) {
    docker compose --profile tools run --rm spark-local @jobArgs 2>&1 |
        Where-Object { "$_" -notmatch " (INFO|WARN) " } | ForEach-Object { "$_" }
}

$stages = [ordered]@{
    "full-kafka" = {
        Run "simulator 2021-08-25 .. 2021-11-30 -> ais.replay" {
            python simulator/simulator.py --from 2021-08-25 --to 2021-11-30 --spool data/spool/replay/in --speed full }
        WaitSpool "replay"
    }
    "full-lake" = {
        Run "Bronze + Silver full/v3" { SparkLocal "/app/spark/jobs/ingest.py","--space","full","--version","v3","--mode","batch","--max-offsets","150000","--max-bytes","12m" }
        Run "Gold full/v3 (backfill, rules v2)" {
            SparkLocal "/app/spark/jobs/gold.py","--space","full","--version","v3","--mode","backfill","--rules","/app/config/rules_v2.yml" }
    }
    "train" = {
        Run "training (MLflow experiment waiting_time)" {
            SparkLocal "/app/spark/jobs/train.py","--space","full","--version","v3","--rules","/app/config/rules_v2.yml" }
    }
    "full-predict" = {
        Run "Gold full/v3 recomputed with the model" {
            SparkLocal "/app/spark/jobs/gold.py","--space","full","--version","v3","--mode","backfill","--reset","--rules","/app/config/rules_v2.yml" }
    }
    "demo" = {
        Run "simulator 2021-10-25 .. 2021-11-07 -> ais.demo" {
            python simulator/simulator.py --from 2021-10-25 --to 2021-11-07 --spool data/spool/demo/in --speed full }
        WaitSpool "demo"
        Run "Bronze + Silver demo/v1" { SparkLocal "/app/spark/jobs/ingest.py","--space","demo","--version","v1","--mode","batch","--max-offsets","150000","--max-bytes","12m" }
        Run "Gold demo/v1 (backfill, rules v3)" {
            SparkLocal "/app/spark/jobs/gold.py","--space","demo","--version","v1","--mode","backfill","--rules","/app/config/rules_v3.yml" }
        Run "stable views gold_demo.* -> v1" { SparkLocal "/app/spark/jobs/switch_views.py","--space","demo","--version","v1" }
    }
    "dashboards" = {
        Run "Superset full v3" { python scripts/superset_setup.py --space full --version v3 }
        Run "Superset demo (version active)" { python scripts/superset_setup.py --space demo --version current }
        Say "-> Superset roles" Cyan
        .\scripts\superset_roles.ps1
    }
    "checks" = {
        Say "-> security checks full/v3" Cyan
        .\scripts\check_security.ps1 -Space full -Version v3
    }
}

if ($Only -and -not $stages.Contains($Only)) { Fail "unknown stage '$Only' (stages: $($stages.Keys -join ', '))" }
Say "bootstrap started" Green
$memGiB = [math]::Round((docker info --format "{{.MemTotal}}") / 1GB, 1)
Say "memory available to Docker: $memGiB GiB" Cyan
if ($memGiB -lt 10) { Say "WARNING: less than 10 GiB for Docker; raise memory= in %UserProfile%\.wslconfig, then wsl --shutdown" Yellow }
docker compose --profile core up -d 2>&1 | Out-Null
foreach ($name in $stages.Keys) {
    if ($Only -and $name -ne $Only) { continue }
    if ((Done $name) -and $name -ne $Redo -and $name -ne $Only) { Say "skip $name (done: $(Get-Content logs\bootstrap_$name.done))" DarkGray; continue }
    Say "== stage $name ==" Yellow
    $t = Get-Date
    & $stages[$name]
    $s = ((Get-Date) - $t).TotalSeconds
    Mark $name $s
    Say "== stage $name done in $([math]::Round($s / 60, 1)) min ==" Green
}
Say "bootstrap finished. Live demo: .\scripts\demo_live.ps1 -Version v1" Green
Stop-Transcript | Out-Null
