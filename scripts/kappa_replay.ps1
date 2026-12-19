# Kappa proof: rebuilds a space in a NEW version from Kafka offset 0 with new rules, compares it
# with the old version, then switches the stable views. Each step is timed.
#   .\scripts\kappa_replay.ps1 -Space demo -Old v1 -New v2 -Rules rules_v3.yml
# Leaves the old version untouched (rollback = .\scripts\kappa_replay.ps1 ... -SwitchOnly -New v1).
# Output also in logs/kappa_<space>_<new>.log.
param([string]$Space = "demo", [string]$Old = "v1", [string]$New = "v2",
      [string]$Rules = "rules_v3.yml", [switch]$SwitchOnly)
Set-Location (Join-Path $PSScriptRoot "..")
New-Item -ItemType Directory -Force logs | Out-Null
$log = "logs/kappa_${Space}_${New}.log"
function Say($text, $color = "White") { Write-Host $text -ForegroundColor $color; Add-Content $log $text }
function Step($name, [scriptblock]$cmd) {
    $t = Get-Date
    Say "`n== $name ==" Cyan
    & $cmd 2>&1 | ForEach-Object { "$_" } | Where-Object { $_ -match "^(\[|INGEST|GOLD|KAPPA|view |VIEWS|table|duplicates|waiting|\||\+|bronze\.|silver\.|gold\.)" } |
        ForEach-Object { Say $_ }
    $s = [math]::Round(((Get-Date) - $t).TotalSeconds)
    Say ("   -> {0} : {1} s, exit {2}" -f $name, $s, $LASTEXITCODE) Yellow
    return $s
}
Set-Content $log "Kappa replay $Space $Old -> $New (rules $Rules) - $(Get-Date -Format s)"
$total = 0
if (-not $SwitchOnly) {
    Say "Streams of $Space must be stopped (the replay reads Kafka in batch mode)." Gray
    docker compose -f streaming.yml -p "sanpedro-$Space-$Old" stop 2>&1 | Out-Null
    $total += Step "1. Bronze + Silver $Space/$New from Kafka offset 0" {
        docker compose --profile tools run --rm spark-local /app/spark/jobs/ingest.py --space $Space --version $New --mode batch }
    $total += Step "2. Gold $Space/$New, rules $Rules (event-time order)" {
        docker compose --profile tools run --rm spark-local /app/spark/jobs/gold.py --space $Space --version $New --mode backfill --rules /app/config/$Rules }
    Say ("`nREPLAY TIME (Kafka offset 0 -> Gold): {0} s ({1:N1} min)" -f $total, ($total / 60)) Green
    Step "3. Compare $Old and $New" {
        docker compose --profile tools run --rm spark-local /app/spark/jobs/compare_versions.py --space $Space --old $Old --new $New } | Out-Null
}
Step "4. Switch the views gold_$Space.* to $New" {
    docker compose --profile tools run --rm spark-local /app/spark/jobs/switch_views.py --space $Space --version $New } | Out-Null
Say "`nLog: $log" Gray
