#Requires -Version 7.4
#Requires -RunAsAdministrator
[CmdletBinding()]
param(
    [Parameter(Mandatory)] [switch]$ApprovedDisposableVM,
    [Parameter(Mandatory)] [ValidatePattern('^[a-f0-9]{40}$')] [string]$ApprovedGate,
    [Parameter(Mandatory)] [string]$Probe,
    [Parameter(Mandatory)] [ValidatePattern('^[a-fA-F0-9]{64}$')] [string]$ProbeSHA256,
    [Parameter(Mandatory)] [string]$Launcher,
    [Parameter(Mandatory)] [string]$State
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
if (!$ApprovedDisposableVM -or !$IsWindows -or [IntPtr]::Size -ne 8 -or
    $env:GITHUB_ACTIONS -cne 'true' -or $env:RUNNER_ENVIRONMENT -cne 'github-hosted' -or
    $env:RUNNER_OS -cne 'Windows' -or $env:RUNNER_ARCH -cne 'X64') {
    throw 'Disposable hosted Windows amd64 required.'
}
if ((& git rev-parse HEAD) -cne $ApprovedGate -or $LASTEXITCODE -ne 0) { throw 'Incorrect gate revision.' }
if ((Get-FileHash -Algorithm SHA256 -LiteralPath $Probe).Hash -ine $ProbeSHA256) { throw 'Incorrect probe executable.' }
$caller = [Security.Principal.WindowsIdentity]::GetCurrent()
try { if ($caller.IsSystem) { throw 'Fixture requires a named elevated supervisor, not SYSTEM.' } }
finally { $caller.Dispose() }
$drive = [IO.DriveInfo]::new([IO.Path]::GetPathRoot($env:SystemRoot))
if ($drive.DriveType -ne [IO.DriveType]::Fixed -or $drive.DriveFormat -cne 'NTFS') { throw 'Fixed NTFS test volume required.' }
$testVolume = Get-Volume -DriveLetter $drive.Name[0]
$captureVolume = Get-Volume -DriveLetter ([IO.Path]::GetPathRoot($State)[0])
if (!$testVolume.UniqueId -or !$captureVolume.UniqueId -or $testVolume.UniqueId -ieq $captureVolume.UniqueId) {
    throw 'Private capture must be on a different volume from the fixture.'
}
. $Launcher
Initialize-AgentBoardCheckActorLauncher -ApprovedDisposableVM

$nonce = [Guid]::NewGuid().ToString('N')
$root = Join-Path $drive.RootDirectory.FullName "ABNP-$nonce"
$name = 'abnp' + $nonce.Substring(0,8)
$account = $null
$password = $null
$ownedRoot = $false

function New-FixtureDirectory([string]$Path, [string]$Grant) {
    if (Test-Path -LiteralPath $Path) { throw 'Unexpected existing fixture directory.' }
    $acl = [Security.AccessControl.DirectorySecurity]::new()
    $acl.SetSecurityDescriptorSddlForm("O:BAD:P(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)$Grant")
    [IO.FileSystemAclExtensions]::CreateDirectory($acl, $Path) | Out-Null
}

function Invoke-Probe([string]$Arm, [string]$Operation, [string]$Witness) {
    $capture = Join-Path $State "$Arm-$Operation"
    New-FixtureDirectory $capture ''
    $result = Invoke-AgentBoardFixtureActor -Credential $credential -ExpectedSid $account.SID.Value -Executable $actorExe `
        -Arguments @('-test.run=^TestNTFSPublicationMechanismActor$', '--', $Operation, (Join-Path $root $Arm), $account.SID.Value, $Witness) `
        -WorkingDirectory $root -CaptureDirectory $capture
    $records = [ordered]@{}
    $witnesses = @()
    $terminal = 0
    $unexpected = $false
    foreach ($line in $result.Stdout.TrimEnd("`r", "`n") -split '\r?\n') {
        if ($line -cmatch '^NTFS-PROBE ([a-z-]{1,48}) ([0-9a-f]{8})$') {
            if ($records.Contains($Matches[1])) { throw 'Duplicate mechanism checkpoint.' }
            $records.Add($Matches[1], $Matches[2])
        } elseif ($line -cmatch '^NTFS-WITNESS ([0-9a-f]{64})$') {
            $witnesses += $Matches[1]
        } elseif ($line -ceq 'PASS') {
            $terminal++
        } else {
            $unexpected = $true
        }
    }
    if ($result.Code -ne 0 -or $result.Stderr -cne '' -or $unexpected -or $terminal -ne 1 -or $records.Count -gt 12) {
        foreach ($stage in $records.Keys) { Write-Host "MECHANISM $Arm $Operation $stage=$($records[$stage])" }
        throw 'Mechanism actor did not complete exact scoped observations; not evidence of directory support.'
    }
    return [pscustomobject]@{ PID=$result.PID; Records=$records; Witnesses=$witnesses }
}

function Assert-Checkpoint($Records, [string]$Stage, [string]$Status) {
    if (!$Records.Contains($Stage) -or $Records[$Stage] -cne $Status) { throw "Required mechanism checkpoint $Stage missing or refused." }
}

function Get-DirectoryOutcome($Records, $ExpectedOrder) {
    foreach ($slot in 'source', 'target') { $ExpectedOrder.Add("$slot-flush-open") }
    $ExpectedOrder.Add('relative-rename')
    foreach ($slot in 'source', 'target') {
        $open = "$slot-flush-open"
        if (!$Records.Contains($open)) { throw 'Missing held-directory open observation.' }
        if ($Records[$open] -cne '00000000') { return "refused:$open=$($Records[$open])" }
        $api = "$slot-flush-api"
        if ($Records.Contains($api)) {
            if ($Records[$api] -ceq '00000000') { throw 'Invalid missing-API status.' }
            $ExpectedOrder.Add($api)
            return "refused:$api=$($Records[$api])"
        }
        $returned = "$slot-flush-return"
        if (!$Records.Contains($returned)) { throw 'Missing actual directory flush return.' }
        $ExpectedOrder.Add($returned)
        if ($Records[$returned] -cne '00000000') { return "refused:$returned=$($Records[$returned])" }
        $completion = "$slot-flush-completion"
        if (!$Records.Contains($completion)) { throw 'Missing actual directory flush completion.' }
        $ExpectedOrder.Add($completion)
        if ($Records[$completion] -cne '00000000') { return "refused:$completion=$($Records[$completion])" }
    }
    return 'completed:both-directory-calls'
}

try {
    if (Test-Path -LiteralPath $root) { throw 'Fixture root already exists.' }
    $password = ConvertTo-SecureString ('aZ9!' + [Convert]::ToBase64String([Security.Cryptography.RandomNumberGenerator]::GetBytes(30))) -AsPlainText -Force
    $account = New-LocalUser -Name $name -Password $password -Description 'Disposable Agent Board NTFS mechanism actor'
    $users = [Security.Principal.SecurityIdentifier]::new('S-1-5-32-545')
    if (!(Get-LocalGroupMember -SID $users | Where-Object { $_.SID.Value -ceq $account.SID.Value })) {
        Add-LocalGroupMember -SID $users -Member $account
    }
    $credential = [PSCredential]::new($name, $password)
    New-FixtureDirectory $root "(A;;FRFX;;;$($account.SID.Value))"
    $ownedRoot = $true
    $bin = Join-Path $root 'bin'
    New-FixtureDirectory $bin "(A;OICI;FRFX;;;$($account.SID.Value))"
    $actorExe = Join-Path $bin 'probe.exe'
    Copy-Item -LiteralPath $Probe -Destination $actorExe
    if ((Get-FileHash -Algorithm SHA256 -LiteralPath $actorExe).Hash -ine $ProbeSHA256) { throw 'Incorrect staged probe executable.' }
    # Complete file-only readback before starting the directory arm on this volume.
    foreach ($arm in 'file', 'directory') {
        New-FixtureDirectory (Join-Path $root $arm) "(A;;FA;;;$($account.SID.Value))"
        $published = Invoke-Probe $arm 'publish' 'none'
        foreach ($step in 'nonadmin-token', 'file-flush', 'relative-rename', 'held-readback') {
            Assert-Checkpoint $published.Records $step '00000000'
        }
        Assert-Checkpoint $published.Records 'no-replace' 'c0000035'
        if ($published.Witnesses.Count -ne 1) { throw 'Expected one held-object fingerprint.' }
        $order = [Collections.Generic.List[string]]::new()
        foreach ($step in 'nonadmin-token', 'file-flush', 'no-replace') { $order.Add($step) }
        if ($arm -ceq 'directory') {
            $verdict = Get-DirectoryOutcome $published.Records $order
        } else {
            $order.Add('relative-rename')
            $verdict = 'control:no-directory-flush'
        }
        $order.Add('held-readback')
        if (($published.Records.Keys -join '|') -cne ($order -join '|')) { throw 'Unexpected or reordered publication checkpoints.' }
        $observed = Invoke-Probe $arm 'observe' $published.Witnesses[0]
        if ($published.PID -eq $observed.PID -or $observed.Witnesses.Count -ne 0 -or
            ($observed.Records.Keys -join '|') -cne 'nonadmin-token|fresh-readback') { throw 'Fresh process witness was not attributable.' }
        Assert-Checkpoint $observed.Records 'nonadmin-token' '00000000'
        Assert-Checkpoint $observed.Records 'fresh-readback' '00000000'
        foreach ($stage in $published.Records.Keys) { Write-Host "MECHANISM $arm $stage=$($published.Records[$stage])" }
        Write-Host "MECHANISM $arm verdict=$verdict fresh-process-readback=exact"
    }
} finally {
    try {
        if ($ownedRoot) {
            Remove-Item -LiteralPath $root -Recurse -Force
            if (Test-Path -LiteralPath $root) { throw 'Fixture root cleanup failed.' }
        }
    } finally {
        try {
            if ($null -ne $account) {
                Remove-LocalUser -SID $account.SID
                if ($null -ne (Get-LocalUser -SID $account.SID -ErrorAction SilentlyContinue)) { throw 'Fixture account cleanup failed.' }
            }
        } finally { if ($null -ne $password) { $password.Dispose() } }
    }
}
Write-Host 'MECHANISM evidence=qualified-api-status-and-fresh-process-only clean-vm-restart=not-run crash-durability=inconclusive'
