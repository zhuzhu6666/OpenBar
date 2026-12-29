# Run once in Windows PowerShell as the Windows user who runs OpenBar.
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Security
$dir = Join-Path $env:LOCALAPPDATA 'OpenBar'
$file = Join-Path $dir 'Bybit-Live-2.dpapi'
Write-Host 'Bybit-Live-2 uses a self-signed certificate. Confirm its SHA-256 independently before trusting it.'
Write-Host '837757f4fc38c36f8ae096a44c3a5fe83fc2cbf8c2ca1d5ee6edbd5a1218c455'
if ((Read-Host 'Type TRUST to save or replace the local investor credentials') -cne 'TRUST') {return}
$id = [UInt64](Read-Host 'MT5 login')
if (!$id) {throw 'Missing login'}
$password = Read-Host 'Investor password only' -AsSecureString
if (!$password.Length) {throw 'Missing investor password'}
$ptr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($password)
try {
    $chars = [char[]]::new($password.Length)
    [Runtime.InteropServices.Marshal]::Copy($ptr, $chars, 0, $chars.Length)
    $raw = [byte[]]::new(8 + [Text.Encoding]::UTF8.GetByteCount($chars))
    [BitConverter]::GetBytes($id).CopyTo($raw, 0)
    [void][Text.Encoding]::UTF8.GetBytes($chars, 0, $chars.Length, $raw, 8)
    $sealed = [Security.Cryptography.ProtectedData]::Protect($raw, $null, 'CurrentUser')
    [void][IO.Directory]::CreateDirectory($dir)
    [IO.File]::WriteAllBytes($file, $sealed)
} finally {
    [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr)
    $password.Dispose()
    if ($null -ne $chars) {[Array]::Clear($chars, 0, $chars.Length)}
    if ($null -ne $raw) {[Array]::Clear($raw, 0, $raw.Length)}
}
