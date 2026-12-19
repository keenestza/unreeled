# One-off setup for the email digest (run from this folder after the Worker is deployed).
# Makes a random DIGEST_TOKEN, stores it as a Worker secret, copies it to the clipboard and
# opens GitHub (in Firefox) so you can paste it as the repo secret DIGEST_TOKEN (keenestza login).
# Then it test-runs the "Digest confirmations" Action to prove both sides match.
# The token is never printed. Run it again any time to replace the token on both sides.

$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$repo = 'keenestza/unreeled'

$bytes = New-Object byte[] 32
[Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
$token = [Convert]::ToBase64String($bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')

Write-Host "Saving DIGEST_TOKEN to the unreeled-analytics Worker..."
$token | npx --yes wrangler@4 secret put DIGEST_TOKEN
if ($LASTEXITCODE -ne 0) { throw "wrangler secret put failed" }

# Existing secret: open its Update page; otherwise the New secret page.
$exists = $false
try { $exists = [bool](gh secret list -R $repo 2>$null | Select-String '^DIGEST_TOKEN\s') } catch {}
$secretsUrl = if ($exists) { "https://github.com/$repo/settings/secrets/actions/DIGEST_TOKEN" } else { "https://github.com/$repo/settings/secrets/actions/new" }

Set-Clipboard -Value $token
Remove-Variable token
Write-Host ""
Write-Host "The new token is on the clipboard ($([char]0x2713)). In the GitHub page that opens:"
if ($exists) { Write-Host "  DIGEST_TOKEN -> Value box -> Ctrl+V -> Update secret" }
else { Write-Host "  Name: DIGEST_TOKEN -> Secret box -> Ctrl+V -> Add secret" }
try { Start-Process "firefox" -ArgumentList $secretsUrl -ErrorAction Stop }
catch { Write-Host "Firefox not found, opening the default browser"; Start-Process $secretsUrl }

do { $answer = Read-Host "Type  saved  once GitHub shows the secret was saved" } while ($answer.Trim().ToLower() -ne 'saved')
Set-Clipboard -Value " "
Write-Host "Clipboard cleared."

# Prove it: the confirmation Action must be able to read the subscriber queue.
Write-Host "Test-running the 'Digest confirmations' Action..."
gh workflow run digest-confirmations.yml -R $repo --ref main | Out-Null
Start-Sleep 8
for ($i = 0; $i -lt 30; $i++) {
  $run = gh run list -R $repo --workflow digest-confirmations.yml --limit 1 --json status,conclusion,url | ConvertFrom-Json
  if ($run.status -eq 'completed') { break }
  Start-Sleep 5
}
if ($run.conclusion -eq 'success') {
  Write-Host "OK: GitHub and the Worker share the same DIGEST_TOKEN. Digest emails are ready."
} else {
  Write-Host "The test run did not pass ($($run.conclusion)): $($run.url)"
  Write-Host "Run this script again and paste with Ctrl+V before typing saved."
}
