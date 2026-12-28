# Build and check by default. Pass 'testpypi' or 'pypi' to upload the checked files.
[CmdletBinding()]
param(
    [Parameter(Position = 0)]
    [ValidateSet("build", "testpypi", "pypi")]
    [string] $Target = "build"
)

$ErrorActionPreference = "Stop"
$scriptPath = Join-Path $PSScriptRoot "release.py"
if ($env:VIRTUAL_ENV -or -not (Get-Command py -ErrorAction SilentlyContinue)) {
    & python $scriptPath $Target.ToLowerInvariant()
}
else {
    & py -3 $scriptPath $Target.ToLowerInvariant()
}
exit $LASTEXITCODE
