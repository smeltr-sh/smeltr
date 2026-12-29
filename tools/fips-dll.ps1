# Copies the AWS-LC FIPS module's two Windows DLLs into a profile's directory, beside `smeltr.exe`, and returns their
# paths there. The two are crypto and the ssl that openssl-sys links. A binary started without Cargo looks for them
# beside itself; `build.rs` puts them on the `PATH` of what Cargo starts. The newest build wins: a stale
# `aws-lc-fips-sys-*` directory can outlive an upgrade.
param([string]$ProfileDir)
$ErrorActionPreference = 'Stop'

foreach ($name in 'crypto', 'ssl') {
  $dll = Get-ChildItem (Join-Path $ProfileDir 'build') -Recurse -Filter "aws_lc_fips_*_$name.dll" |
    Sort-Object LastWriteTime -Descending | Select-Object -First 1
  if (-not $dll) { throw "no AWS-LC FIPS $name DLL under $ProfileDir/build" }
  $to = Join-Path $ProfileDir $dll.Name
  # A copy that is already there and as new needs no copying, and a running `smeltr.exe` may have it loaded.
  if (-not (Test-Path $to) -or (Get-Item $to).LastWriteTime -lt $dll.LastWriteTime) { Copy-Item $dll.FullName $to }
  $to
}
