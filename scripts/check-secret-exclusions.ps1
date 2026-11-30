# Uses temporary Git metadata; never initializes the project or reads .env.
$ErrorActionPreference = 'Stop'
$evWorkspacePath = (Get-Location).Path
$evAuditGit = Join-Path ([System.IO.Path]::GetTempPath()) ('campus-ev-ignore-' + [Guid]::NewGuid().ToString('N') + '.git')
git init --bare --quiet $evAuditGit
if ($LASTEXITCODE -ne 0) { throw 'Could not create temporary ignore-check metadata' }
$evGitArguments = @('-c','core.bare=false',('--git-dir=' + $evAuditGit),('--work-tree=' + $evWorkspacePath))
$evIgnoredProbes = @('.env','.env.local','.aws/credentials','.docker/config.json','secrets/test.json','credentials.json','client_secret_test.json','token.json','example.pem','example.key','example.p12','example.pfx','.venv/pyvenv.cfg','venv/pyvenv.cfg','env/pyvenv.cfg','__pycache__/test.pyc','.pytest_cache/test','.mypy_cache/test','.ruff_cache/test','.cache/test','.coverage','htmlcov/index.html','kafka-image.tar','python-image.tar.gz','image.tar.zst','image.tgz','image.oci','image.img','image-archives/example.bin','downloaded-images/example.bin','.local-cache/example.bin')
foreach ($evProbe in $evIgnoredProbes) {
    git @evGitArguments check-ignore --no-index --quiet -- $evProbe
    if ($LASTEXITCODE -ne 0) { throw ('Credential-path exclusion failed: ' + $evProbe) }
    Write-Output ('PASS ignored: ' + $evProbe)
}
git @evGitArguments check-ignore --no-index --quiet -- .env.example
if ($LASTEXITCODE -ne 1) { throw '.env.example must remain eligible for version control' }
Write-Output 'PASS not ignored: .env.example (placeholder template)'

$evFiles = @(rg --files --hidden -g '!.venv/**' -g '!.git/**' -g '!**/__pycache__/**')
$evEligibleFiles = @()
foreach ($evFile in $evFiles) {
    # Pass each path directly: Windows PowerShell adds CRLF to native stdin,
    # which Git can otherwise interpret as a literal carriage return in a path.
    git @evGitArguments check-ignore --no-index --quiet -- $evFile
    if ($LASTEXITCODE -eq 1) { $evEligibleFiles += $evFile }
    elseif ($LASTEXITCODE -ne 0) { throw 'Git ignore evaluation failed' }
}
$evFindingCount = 0
$evScannedCount = 0
foreach ($evFile in $evEligibleFiles) {
    # Skip binary files. All secret findings are reported as filename only.
    if ($evFile -notmatch '\.(py|md|txt|toml|ya?ml|ps1|json|sql|example)$') { continue }
    $evText = [System.IO.File]::ReadAllText((Join-Path $evWorkspacePath $evFile))
    $evScannedCount++
    $evHasFinding = $evText -match '(AKIA|ASIA)[A-Z0-9]{16}|gh[pousr]_[A-Za-z0-9]{36,}|-----BEGIN (RSA |EC |OPENSSH )?PRIVATE KEY-----|postgres(?:ql)?://[^\s/:]+:[^\s@]+@'
    $evAssignments = [regex]::Matches($evText, '(?im)(?:POSTGRES_PASSWORD|PGPASSWORD|AWS_SECRET_ACCESS_KEY|OPENAI_API_KEY|GITHUB_TOKEN)\s*[:=]\s*[''"'']?([^\s''"'']+)')
    foreach ($evAssignment in $evAssignments) {
        $evCandidate = $evAssignment.Groups[1].Value
        if ($evCandidate -notmatch '^\$|^REPLACE_|^YOUR_|^os\.|^None|^null|^false|^true') { $evHasFinding = $true }
    }
    if ($evHasFinding) {
        $evFindingCount++
        Write-Output ('REVIEW REQUIRED: ' + $evFile + ' (potential secret content redacted)')
    }
}
Write-Output ('Eligible text files scanned: ' + $evScannedCount)
Write-Output ('Potential secret findings: ' + $evFindingCount)
if ($evFindingCount -gt 0) { throw 'Potential credential literals require review; values were not printed' }
Write-Output 'PASS: secret path exclusions and redacted literal-pattern audit'
exit 0
