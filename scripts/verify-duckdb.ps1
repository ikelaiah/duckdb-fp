#Requires -Version 7.0
# Windows x64 release check. The digest is for the extracted DLL, not the archive.
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$dll = Join-Path $root 'dll/duckdb.dll'
$expectedHash = 'B20C708EDFA245F313701D2A97BE5C04D4C8FA1A12AE685D0DB5F354FCFF665D'
$copies = @($dll, (Join-Path $root 'tests/duckdb.dll'))
$copies += Get-ChildItem "$root/examples/*/*.lpi" -File | ForEach-Object {
    Join-Path $_.DirectoryName 'duckdb.dll'
}
foreach ($path in $copies) {
    if ((Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash -ne $expectedHash) {
        throw "Unexpected DuckDB 2.0.1 library at $path"
    }
}

$header = Get-Content -Raw -LiteralPath "$root/c_header/duckdb_2.0.1.h"
$pascal = Get-Content -Raw -LiteralPath "$root/src/libduckdb.pas"
$declared = [regex]::Matches($header, '(?m)^DUCKDB_C_API [^;]*?\b(duckdb_\w+)\s*\(') |
    ForEach-Object { $_.Groups[1].Value }
$imports = [regex]::Matches($pascal, "external DuckDB name _PU \+ '(duckdb_\w+)'") |
    ForEach-Object { $_.Groups[1].Value }
foreach ($names in @($declared, $imports)) {
    if ($names.Count -ne 548 -or ($names | Sort-Object -Unique).Count -ne 548) {
        throw 'Expected 548 distinct C functions and Pascal imports.'
    }
}
$diff = Compare-Object $declared $imports -CaseSensitive
if ($diff) { throw "C and Pascal names differ: $($diff.InputObject -join ', ')" }

$handle = [System.Runtime.InteropServices.NativeLibrary]::Load($dll)
try {
    foreach ($name in $imports) {
        [void][System.Runtime.InteropServices.NativeLibrary]::GetExport($handle, $name)
    }
} finally {
    [System.Runtime.InteropServices.NativeLibrary]::Free($handle)
}
Write-Host "Verified $($copies.Count) DuckDB libraries and $($imports.Count) exports."
