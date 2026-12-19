# One-off setup for the email digest (run from this folder after the Worker is deployed).
# Makes a random DIGEST_TOKEN, stores it as a Worker secret, copies it to the clipboard and
# opens GitHub so you can paste it as the repo secret DIGEST_TOKEN (needs the keenestza login).
# The token is never printed. Run it again any time to replace the token on both sides.

$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot

$bytes = New-Object byte[] 32
[Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
$token = [Convert]::ToBase64String($bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')

Write-Host "Saving DIGEST_TOKEN to the unreeled-analytics Worker..."
$token | npx --yes wrangler@4 secret put DIGEST_TOKEN
if ($LASTEXITCODE -ne 0) { throw "wrangler secret put failed" }

Set-Clipboard -Value $token
Remove-Variable token
Write-Host ""
Write-Host "Token copied to the clipboard. In the GitHub page that opens:"
Write-Host "  New repository secret  ->  Name: DIGEST_TOKEN  ->  paste  ->  Add secret"
$secretsUrl = "https://github.com/keenestza/unreeled/settings/secrets/actions/new"
try { Start-Process "firefox" -ArgumentList $secretsUrl -ErrorAction Stop }
catch { Write-Host "Firefox not found, opening the default browser"; Start-Process $secretsUrl }
Read-Host "Press Enter once the GitHub secret is saved (this clears the clipboard)"
Set-Clipboard -Value " "
Write-Host "Done."
