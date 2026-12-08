# run a python script in a container - no need to install python or uv.   usage:  .\pydocker.ps1 <script>.py <options>
#   e.g.  .\pydocker.ps1 setupConnection.py                          (one time - creates the .env file in this folder)
#         .\pydocker.ps1 listAndCountCustomAttributes.py -v .env
# build the image first (one time, and again when pyproject.toml / uv.lock change):   docker build -t edc_py .
# this folder is mounted in the container, so the scripts read the connection settings from the .env file here and write their output here

$dockerArgs = @("run", "--rm", "-i")
# a terminal is needed for prompts (setupConnection.py), not for scripts/schedulers
if (-not [Console]::IsInputRedirected) { $dockerArgs += "-t" }
$dockerArgs += @("-v", "${PWD}:/usr/src/app", "-w", "/usr/src/app", "edc_py", "python")
$dockerArgs += $args

$stopwatch = [system.diagnostics.stopwatch]::startNew()
& docker @dockerArgs
$exitCode = $LASTEXITCODE
$stopwatch.stop()

$elapsed = [math]::Round($stopwatch.Elapsed.TotalSeconds, 2)
Write-Host "pydocker.ps1 - elapsed time = $elapsed seconds"
exit $exitCode
