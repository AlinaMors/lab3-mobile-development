param([double]$PauseSeconds = 40)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$env:PYTHONUTF8 = '1'
python .\local_verify.py
if ($LASTEXITCODE -ne 0) { throw 'Local calculation verification failed' }
python .\run_experiment.py --pause-seconds $PauseSeconds
if ($LASTEXITCODE -ne 0) { throw 'ZooKeeper experiment failed; inspect logs' }
