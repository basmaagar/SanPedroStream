# Live measurements of the acceptance criteria (latency, CDC, memory) on the demo space.
#   .\scripts\measure_live.ps1 -Version v2 -Day 2021-11-12 -Minutes 12
# Starts the demo streams, plays one day at x60 for $Minutes minutes, and meanwhile:
#   - end-to-end latency: wall-clock delay between the moment the simulator writes an event and
#     the moment it is in Gold (max event_time of gold_vessel_positions, read through Thrift);
#   - CDC: closes BERTH_LB in PostgreSQL, times until the Gold cube shows its capacity at 0, reopens it;
#   - memory: peak of the sum of all containers (docker stats).
# Results in logs/measure_live.log and on screen.
param([string]$Version = "v2", [string]$Day = "2021-11-12", [int]$Minutes = 12, [string]$Rules = "rules_v3.yml")
Set-Location (Join-Path $PSScriptRoot "..")
New-Item -ItemType Directory -Force logs | Out-Null
$log = "logs/measure_live.log"
Set-Content $log "Live measurements demo/$Version - $(Get-Date -Format s)"
function Say($t, $c = "White") { Write-Host $t -ForegroundColor $c; Add-Content $log $t }
function EnvValue($name) {
    $line = Get-Content .env | Select-String "^$name=" | Select-Object -First 1
    return (($line.Line -replace "^$name=", "") -replace "\s+#.*$", "").Trim()
}
$op = EnvValue "THRIFT_OPERATOR_PASSWORD"
function Sql($q) {   # one value through the Thrift Server (operator login); the query goes through stdin
    $out = "$q;" | docker compose exec -T thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 `
        -n operator -p $op --silent=true --showHeader=false --outputformat=csv2 2>$null
    return ($out | ForEach-Object { "$_".Trim() } |
            Where-Object { $_ -and $_ -notmatch "jdbc:hive2|WARN|beeline|No such file|^>" } | Select-Object -Last 1)
}
function MemGiB {
    $total = 0.0
    foreach ($m in (docker stats --no-stream --format "{{.MemUsage}}")) {
        $used = ($m -split "/")[0].Trim()
        if ($used -match "([\d.]+)\s*([KMG]i?B)") {
            $v = [double]$Matches[1]
            switch -regex ($Matches[2]) { "^K" { $v /= 1048576 } "^M" { $v /= 1024 } }
            $total += $v
        }
    }
    return [math]::Round($total, 2)
}

$env:SPACE = "demo"; $env:VERSION = $Version; $env:RULES = $Rules
Say "== starting demo/$Version streams (ingest + gold) ==" Cyan
docker compose -f streaming.yml -p "sanpedro-demo-$Version" up -d ingest gold 2>&1 | Out-Null
Start-Sleep -Seconds 60
# The Thrift Server answers every measurement: start it if needed and check it really answers.
docker compose up -d thrift 2>&1 | Out-Null
$ok = $false
for ($i = 0; $i -lt 18 -and -not $ok; $i++) { if ((Sql "SELECT 1") -eq "1") { $ok = $true } else { Start-Sleep -Seconds 10 } }
if (-not $ok) { Say "Thrift Server does not answer: nothing can be measured. Check: docker compose logs --tail 30 thrift" Red; exit 1 }
Say "Thrift Server answers"

# Let the streams finish any backlog first, otherwise the latency would include it.
$prev = ""; $still = 0
for ($i = 0; $i -lt 30 -and $still -lt 2; $i++) {
    $cur = Sql "SELECT max(event_time) FROM gold_demo.gold_vessel_positions_$Version"
    if ($cur -and $cur -eq $prev) { $still++ } else { $still = 0 }
    Say "$(Get-Date -Format T)  backlog check: Gold up to $cur"
    $prev = $cur; Start-Sleep -Seconds 40
}
$memRest = MemGiB
Say "memory, core + 2 streams idle: $memRest GiB"

$sim = Start-Process -PassThru -NoNewWindow -FilePath ".\.venv312\Scripts\python.exe" `
    -ArgumentList "simulator/simulator.py", "--from", $Day, "--to", $Day, "--spool", "data/spool/demo/in", "--speed", "60"
$start = Get-Date
$e0 = [datetime]::ParseExact($Day, "yyyy-MM-dd", $null)
Say "simulator started at $(Get-Date -Format T): $Day at x60 (1 s of wall clock = 1 min of ship time)" Cyan

$lat = @(); $memPeak = $memRest; $cdcDone = $false; $cdcStart = $null; $cdcSeconds = $null
while (((Get-Date) - $start).TotalMinutes -lt $Minutes) {
    Start-Sleep -Seconds 20
    $mem = MemGiB; if ($mem -gt $memPeak) { $memPeak = $mem }
    $max = Sql "SELECT max(event_time) FROM gold_demo.gold_vessel_positions_$Version WHERE event_date = DATE'$Day'"
    if ($max -match "^\d{4}-") {
        $evt = [datetime]::Parse($max)
        $writtenAt = $start.AddSeconds(($evt - $e0).TotalMinutes)      # when the simulator wrote that event
        $l = [math]::Round(((Get-Date) - $writtenAt).TotalSeconds)
        $lat += $l
        Say ("{0}  Gold up to {1:HH:mm} ship time, latency {2} s, memory {3} GiB" -f (Get-Date -Format T), $evt, $l, $mem)
    } elseif ((Sql "SELECT 1") -ne "1") {
        Say "$(Get-Date -Format T)  Thrift Server not answering, restarting it (memory $mem GiB)" Yellow
        docker compose up -d thrift 2>&1 | Out-Null
    } else { Say "$(Get-Date -Format T)  no position of $Day in Gold yet (memory $mem GiB)" }

    if (-not $cdcStart -and ((Get-Date) - $start).TotalMinutes -ge 3) {
        docker compose exec -T postgres psql -U postgres -d port_ref -qc "UPDATE zones SET berth_state = 'closed' WHERE zone_id = 'BERTH_LB'" | Out-Null
        $cdcStart = Get-Date
        Say "CDC: BERTH_LB closed in PostgreSQL at $(Get-Date -Format T)" Cyan
    } elseif ($cdcStart -and -not $cdcDone) {
        $cap = Sql "SELECT capacity_available FROM gold_demo.gold_congestion_hourly_$Version WHERE zone_id = 'BERTH_LB' AND vessel_type_group = 'ALL' ORDER BY hour_utc DESC LIMIT 1"
        if ($cap -match "^0(\.0+)?$") {
            $cdcSeconds = [math]::Round(((Get-Date) - $cdcStart).TotalSeconds); $cdcDone = $true
            Say "CDC: Gold shows BERTH_LB capacity 0 after $cdcSeconds s" Green
            docker compose exec -T postgres psql -U postgres -d port_ref -qc "UPDATE zones SET berth_state = 'open' WHERE zone_id = 'BERTH_LB'" | Out-Null
            Say "CDC: BERTH_LB reopened"
        }
    }
}
if ($cdcStart -and -not $cdcDone) {
    docker compose exec -T postgres psql -U postgres -d port_ref -qc "UPDATE zones SET berth_state = 'open' WHERE zone_id = 'BERTH_LB'" | Out-Null
    Say "CDC: closure not visible in Gold within the measurement window; BERTH_LB reopened" Yellow
}
Stop-Process -Id $sim.Id -ErrorAction SilentlyContinue

$thriftState = docker inspect -f "{{.State.Status}} oom={{.State.OOMKilled}} restarts={{.RestartCount}}" (docker compose ps -aq thrift)
Say "Thrift Server at the end: $thriftState"
Say "`n== RESULTS ==" Green
if ($lat.Count) {
    $sorted = $lat | Sort-Object
    Say ("end-to-end latency (simulator -> Gold): median {0} s, min {1} s, max {2} s ({3} measures)" -f `
        $sorted[[int]($sorted.Count / 2)], $sorted[0], $sorted[-1], $sorted.Count)
}
Say ("CDC berth closure -> Gold: {0}" -f $(if ($cdcSeconds) { "$cdcSeconds s" } else { "not measured" }))
Say "memory: idle $memRest GiB, peak $memPeak GiB (all containers)"
Say "Streams left running; stop them with: docker compose -f streaming.yml -p sanpedro-demo-$Version stop" Gray
