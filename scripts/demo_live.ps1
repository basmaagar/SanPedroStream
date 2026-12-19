# Live demo that never runs dry: resumes the ship feed exactly where the demo data stopped.
#
#   .\scripts\demo_live.ps1                       # demo v3, x30, until the end of 2021-11-15
#   .\scripts\demo_live.ps1 -Speed 60             # faster (uses up the remaining data twice as fast)
#   .\scripts\demo_live.ps1 -CheckOnly            # only prints how much live data is left
#
# Stop with Ctrl+C at any time; running the script again resumes after the last position in Gold,
# so a rehearsal never replays (or wastes) the same hours twice.
# Real AIS data only: after 2021-11-15 the queue moved 50 miles offshore (out of the receivers'
# range), so the waiting curves fall towards zero; the script warns before that point.
param(
    [string]$Version = "v3",
    [string]$Rules = "rules_v3.yml",
    [double]$Speed = 30,
    [string]$To = "2021-11-15",
    [switch]$CheckOnly
)
Set-Location (Join-Path $PSScriptRoot "..")
function Say($msg, $color = "White") { Write-Host $msg -ForegroundColor $color }
function EnvValue($name) {
    $line = Get-Content .env | Select-String "^$name=" | Select-Object -First 1
    if (-not $line) { throw "$name is missing from .env" }
    return (($line.Line -replace "^$name=", "") -replace "\s+#.*$", "").Trim()
}
$op = EnvValue "THRIFT_OPERATOR_PASSWORD"
function Sql($q) {
    $out = "$q;" | docker compose exec -T thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 `
        -n operator -p $op --silent=true --showHeader=false --outputformat=csv2 2>$null
    return ($out | ForEach-Object { "$_".Trim() } |
            Where-Object { $_ -and $_ -notmatch "jdbc:hive2|WARN|beeline|No such file|^>" } | Select-Object -Last 1)
}

# 1. Thrift Server up and answering
docker compose up -d thrift 2>&1 | Out-Null
$ok = $false
for ($i = 0; $i -lt 18 -and -not $ok; $i++) { if ((Sql "SELECT 1") -eq "1") { $ok = $true } else { Start-Sleep 10 } }
if (-not $ok) { Say "Thrift Server does not answer: docker compose logs --tail 30 thrift" Red; exit 1 }

# 2. Where the demo data stopped
$last = Sql "SELECT date_format(max(event_time), 'yyyy-MM-dd HH:mm:ss') FROM gold_demo.gold_vessel_positions_$Version"
if (-not $last -or $last -eq "NULL") { Say "No position in gold_demo.gold_vessel_positions_$Version: wrong -Version?" Red; exit 1 }
$lastT = [datetime]::ParseExact($last, "yyyy-MM-dd HH:mm:ss", $null)
$startT = $lastT.AddSeconds(1)
$endT = [datetime]::ParseExact($To, "yyyy-MM-dd", $null).AddDays(1)
$leftH = [math]::Round(($endT - $startT).TotalHours, 1)
$leftMin = [math]::Round(($endT - $startT).TotalHours * 60 / $Speed)
Say "demo $Version : data in Gold up to $last (ship time)" Cyan
if ($leftH -le 0) {
    Say "No live data left before the end of $To. Use -To 2021-11-30 (queue offshore, curves fall) or rebuild the demo space." Red
    exit 1
}
Say "live data left until the end of $To : $leftH h of ship time = $leftMin min of demo at x$Speed" Cyan
if ($leftMin -lt 30) { Say "WARNING: less than 30 min of live demo left; keep it for the defense." Yellow }
if ($CheckOnly) { exit 0 }

# 3. Streams of this version (no-op if already running)
$env:SPACE = "demo"; $env:VERSION = $Version; $env:RULES = $Rules
docker compose -f streaming.yml -p "sanpedro-demo-$Version" up -d ingest gold 2>&1 | Out-Null
Say "streams ingest + gold of demo/$Version running" Green

# 4. The feed, from the next second after the last position (Ctrl+C to stop, rerun to resume)
$startIso = $startT.ToString("yyyy-MM-ddTHH:mm:ss")
Say "simulator from $startIso to the end of $To at x$Speed  (Ctrl+C to stop)" Green
python simulator/simulator.py --start-at $startIso --to $To --spool data/spool/demo/in --speed $Speed
