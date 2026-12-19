# Creates / updates the Superset roles Analyste and Operateur and their users (passwords from .env).
#   .\scripts\superset_roles.ps1
# no "Stop" preference: docker writes Superset's INFO logs to stderr, PowerShell would abort on them
Set-Location (Join-Path $PSScriptRoot "..")
function EnvValue($name) {
    $line = Get-Content .env | Select-String "^$name=" | Select-Object -First 1
    if (-not $line) { Write-Host "$name is missing from .env" -ForegroundColor Red; exit 1 }
    return (($line.Line -replace "^$name=", "") -replace "\s+#.*$", "").Trim()
}
$analyst = EnvValue "SUPERSET_ANALYST_PASSWORD"
$operator = EnvValue "SUPERSET_OPERATOR_PASSWORD"
Get-Content infra/superset/roles.py -Raw |
    docker compose exec -T -e "ANALYST_PW=$analyst" -e "OPERATOR_PW=$operator" superset python -
