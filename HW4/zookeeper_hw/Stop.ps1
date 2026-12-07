$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
docker compose --profile experiment down
if ($LASTEXITCODE -ne 0) { throw 'Docker Compose down failed' }
