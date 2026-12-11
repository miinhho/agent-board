#Requires -Version 7.4
#Requires -RunAsAdministrator
[CmdletBinding()]
param(
    [Parameter(Mandatory)] [switch]$ApprovedDisposableVM,
    [Parameter(Mandatory)] [ValidatePattern('^[a-f0-9]{40}$')] [string]$ApprovedSHA,
    [Parameter(Mandatory)] [string]$AgentBoard,
    [Parameter(Mandatory)] [ValidatePattern('^[a-fA-F0-9]{64}$')] [string]$AgentBoardSHA256,
    [Parameter(Mandatory)] [string]$Fixture
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
if (!$ApprovedDisposableVM -or !$IsWindows -or [IntPtr]::Size -ne 8 -or
    $env:GITHUB_ACTIONS -cne 'true' -or $env:RUNNER_ENVIRONMENT -cne 'github-hosted' -or
    $env:RUNNER_OS -cne 'Windows' -or $env:RUNNER_ARCH -cne 'X64') {
    throw 'Run only in the owner-approved disposable hosted Windows amd64 job.'
}
if ((& git rev-parse HEAD) -cne $ApprovedSHA -or $LASTEXITCODE -ne 0) { throw 'Unapproved source revision.' }
if ((Get-FileHash -Algorithm SHA256 -LiteralPath $AgentBoard).Hash -ine $AgentBoardSHA256) { throw 'Incorrect production executable.' }
$caller = [Security.Principal.WindowsIdentity]::GetCurrent()
try { if ($caller.IsSystem) { throw 'Fixture local logon requires an administrator logged on as a named account, not SYSTEM.' } }
finally { $caller.Dispose() }
$drive = [IO.DriveInfo]::new($env:SystemDrive)
if ($drive.DriveType -ne [IO.DriveType]::Fixed -or $drive.DriveFormat -cne 'NTFS') { throw 'Fixture requires a fixed NTFS volume.' }
. (Join-Path $PSScriptRoot 'actor-launch.ps1')
Initialize-AgentBoardCheckActorLauncher -ApprovedDisposableVM

$nonce = [Guid]::NewGuid().ToString('N')
$root = Join-Path $drive.RootDirectory.FullName "ABW-$nonce"
$ownedRoot = $false
$ownedRegistry = $false
$accounts = [Collections.Generic.List[object]]::new()
$registryHandles = [Collections.Generic.List[IDisposable]]::new()
$utf8 = [Text.UTF8Encoding]::new($false)
$listener = $null
$software = $null
$caseNumber = 0
$manifests = @{}
$enrollmentKeys = @{}

function Protect-FixtureDirectory([string]$Path, [string]$Access) {
    New-Item -Path $Path -ItemType Directory | Out-Null
    Set-FixtureDirectoryAccess $Path $Access
}
function Set-FixtureDirectoryAccess([string]$Path, [string]$Access) {
    $acl = [Security.AccessControl.DirectorySecurity]::new()
    $acl.SetSecurityDescriptorSddlForm("O:BAD:P(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)$Access")
    Set-Acl -LiteralPath $Path -AclObject $acl
}
function Publish-SupervisorFile([string]$Path, [byte[]]$Content, [string]$Daemon) {
    [IO.File]::WriteAllBytes($Path, $Content)
    $acl = [Security.AccessControl.FileSecurity]::new()
    $acl.SetSecurityDescriptorSddlForm("O:BAD:P(A;;FA;;;SY)(A;;FA;;;BA)(A;;FR;;;$Daemon)")
    Set-Acl -LiteralPath $Path -AclObject $acl
}
function New-FreshActor([string]$Role) {
    $name = "abw$($nonce.Substring(0,8))$Role"
    $password = ConvertTo-SecureString (('aZ9!' + [Convert]::ToBase64String([Security.Cryptography.RandomNumberGenerator]::GetBytes(30)))) -AsPlainText -Force
    try {
        $account = New-LocalUser -Name $name -Password $password -Description 'Disposable Agent Board fixture actor'
    } catch {
        $password.Dispose()
        throw 'Could not provision a fresh named fixture actor.'
    }
    $actor = [pscustomobject]@{ SID=$account.SID.Value; Credential=[PSCredential]::new($name, $password) }
    $accounts.Add($actor)
    $users = [Security.Principal.SecurityIdentifier]::new('S-1-5-32-545')
    if (!(Get-LocalGroupMember -SID $users | Where-Object { $_.SID.Value -ceq $actor.SID })) {
        Add-LocalGroupMember -SID $users -Member $account
    }
    return $actor
}
function New-ProtectedFixtureKey($Parent, [string]$Name, [string[]]$Readers) {
    $rules = ($Readers | ForEach-Object { "(A;;KR;;;$_)" }) -join ''
    $acl = [Security.AccessControl.RegistrySecurity]::new()
    $acl.SetSecurityDescriptorSddlForm("O:BAD:P(A;;KA;;;SY)(A;;KA;;;BA)$rules")
    $key = [AgentBoardCheckActorLauncher]::CreateProtectedRegistryKey($Parent, $Name, $acl.GetSecurityDescriptorBinaryForm())
    $registryHandles.Add($key)
    return $key
}
function Run-Actor($Actor, [string]$Executable, [string[]]$Arguments) {
    $directory = Join-Path $root "capture-$script:caseNumber"
    $script:caseNumber += 1
    Protect-FixtureDirectory $directory ''
    Invoke-AgentBoardFixtureActor -Credential $Actor.Credential -ExpectedSid $Actor.SID -Executable $Executable `
        -Arguments $Arguments -WorkingDirectory (Join-Path $root 'cwd') -CaptureDirectory $directory
}
function Assert-Setup([string]$Case, $Actor, [string]$Operation, [string]$Revision) {
    $result = Run-Actor $Actor $actorExe @($Operation, $root, $Revision)
    if ($result.Code -ne 0 -or $result.Stdout -cne "fixture-actor-ok`n" -or $result.Stderr -cne '') {
        throw "SETUP $Case failed; not an application outcome."
    }
    Write-Host "SETUP $Case PASS"
}
function Assert-Codec([string]$Operation, [string]$Revision) {
    $result = & $actorExe $Operation $root $Revision 2>&1
    if ($LASTEXITCODE -ne 0 -or $result -cne 'fixture-actor-ok') { throw 'SETUP the replacement did not pass the independent codec and certificate control.' }
    Write-Host "SETUP $Operation-$Revision PASS"
}
function Assert-App([string]$Case, $Actor, [string]$Revision, [string]$Category = '') {
    $result = Run-Actor $Actor $appExe @('config', 'check', '--manifest', $manifests[$Revision])
    $code = if ($Category) { 2 } else { 0 }
    $expected = if ($Category) { "config check: $Category`n" } else { '' }
    if ($result.Code -ne $code -or $result.Stdout -cne '' -or $result.Stderr -cne $expected) {
        throw "APP $Case failed its exact process status/diagnostic contract."
    }
    foreach ($manifest in $manifests.Values) {
        if (Test-Path -LiteralPath (Join-Path (Split-Path $manifest) 'state')) { throw "APP $Case created service state." }
    }
    Write-Host "APP $Case PASS pid=$($result.PID)"
}
function Pin-File([string]$Path) {
    return (Get-FileHash -Algorithm SHA256 -LiteralPath $Path).Hash.ToLowerInvariant()
}
function Active-Fingerprint($Actor) {
    return [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData([byte[]]($enrollmentKeys[$Actor.SID].GetValue('Active'))))
}
function Publish-Selection($Actor, [string]$Revision, [int]$Number) {
    $manifest = $manifests[$Revision]
    $data = [ordered]@{
        version=1; enrollment_id=$nonce; revision=$Number
        manifest_path=$manifest; manifest_sha256=(Pin-File $manifest)
        provisioner_sid=$provisioner.SID; custodian_sid=$custodian.SID; daemon_sid=$Actor.SID
        ciphertext_sha256=(Pin-File (Join-Path $root "cipher\$Revision\vault.age"))
        identity_sha256=(Pin-File (Join-Path $root "key\$Revision\identity.age"))
        public_sha256=@{ 'listener.cert'=(Pin-File (Join-Path (Split-Path $manifest) 'listener.pem')) }
    }
    $raw = $utf8.GetBytes(($data | ConvertTo-Json -Depth 5 -Compress))
    try { $enrollmentKeys[$Actor.SID].SetValue('Active', $raw, [Microsoft.Win32.RegistryValueKind]::Binary) }
    finally { [Array]::Clear($raw, 0, $raw.Length) }
}

try {
    $machine = [Microsoft.Win32.RegistryKey]::OpenBaseKey([Microsoft.Win32.RegistryHive]::LocalMachine, [Microsoft.Win32.RegistryView]::Registry64)
    $registryHandles.Add($machine)
    $software = $machine.OpenSubKey('SOFTWARE', $true)
    if ($null -eq $software) { throw 'Fixture could not open native machine SOFTWARE.' }
    $registryHandles.Add($software)
    $existing = $software.OpenSubKey('AgentBoard')
    if ($null -ne $existing) { $existing.Dispose(); throw 'Fixture never replaces existing Agent Board enrollment.' }
    if (Test-Path -LiteralPath $root) { throw 'Fixture root collision.' }

    $provisioner = New-FreshActor 'p'
    $custodian = New-FreshActor 'k'
    $daemon = New-FreshActor 'd'
    $other = New-FreshActor 'o'
    if ((@($provisioner.SID, $custodian.SID, $daemon.SID, $other.SID) | Sort-Object -Unique).Count -ne 4) { throw 'Fixture actors are not distinct.' }
    $everyoneRX = (($accounts | ForEach-Object { "(A;OICI;FRFX;;;$($_.SID))" }) -join '')
    New-Item -Path $root -ItemType Directory | Out-Null
    $ownedRoot = $true
    Set-FixtureDirectoryAccess $root $everyoneRX
    Protect-FixtureDirectory (Join-Path $root 'cwd') $everyoneRX
    Protect-FixtureDirectory (Join-Path $root 'key') "(A;OICI;FA;;;$($custodian.SID))(A;OICI;FRFX;;;$($daemon.SID))"
    Protect-FixtureDirectory (Join-Path $root 'cipher') "(A;OICI;FA;;;$($provisioner.SID))(A;OICI;FRFX;;;$($daemon.SID))"
    Protect-FixtureDirectory (Join-Path $root 'provisioner') "(A;OICI;FA;;;$($provisioner.SID))"
    Protect-FixtureDirectory (Join-Path $root 'recipients') "(A;OICI;FA;;;$($custodian.SID))(A;OICI;FRFX;;;$($provisioner.SID))"
    Protect-FixtureDirectory (Join-Path $root 'certs') "(A;OICI;FA;;;$($provisioner.SID))"
    Protect-FixtureDirectory (Join-Path $root 'public') "(A;OICI;FRFX;;;$($daemon.SID))"
    $appExe = Join-Path $root 'agent-board.exe'
    $actorExe = Join-Path $root 'actor.exe'
    Copy-Item -LiteralPath $AgentBoard -Destination $appExe
    Copy-Item -LiteralPath $Fixture -Destination $actorExe
    [IO.File]::WriteAllText((Join-Path $root 'daemon-A.sid'), $daemon.SID, $utf8)
    [IO.File]::WriteAllText((Join-Path $root 'daemon-B.sid'), $other.SID, $utf8)

    $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
    $listener.Start()
    $port = $listener.LocalEndpoint.Port
    foreach ($revision in 'A', 'B') {
        Assert-Setup "custodian-stage-$revision" $custodian 'custodian-stage' $revision
        Assert-Setup "provisioner-stage-$revision" $provisioner 'provisioner-stage' $revision
        Assert-Codec 'control-stage' $revision
        $dir = Join-Path $root "public\$revision"
        Protect-FixtureDirectory $dir "(A;OICI;FRFX;;;$($daemon.SID))"
        $manifests[$revision] = Join-Path $dir 'manifest.json'
        Publish-SupervisorFile (Join-Path $dir 'listener.pem') ([IO.File]::ReadAllBytes((Join-Path $root "certs\$revision.pem"))) $daemon.SID
        $database = @{ driver='sqlite'; data_dir='state' }
        $manifest = [ordered]@{
            version=1; scope_id='windows-role-custody'; roles=@('access','inbox')
            listeners=@{ grpc="127.0.0.1:$port"; tls=@{ cert='listener.pem'; key_ref=@{ id='0123456789abcdef0123456789abcdef'; type='tls_private_key' } } }
            access=@{ authority_id='1123456789abcdef0123456789abcdef'; database=$database }
            inbox=@{ database=$database }
            secrets=@{ source='age'; path=(Join-Path $root "cipher\$revision\vault.age"); unlock='identity'; identity_path=(Join-Path $root "key\$revision\identity.age") }
        }
        Publish-SupervisorFile $manifests[$revision] ($utf8.GetBytes(($manifest | ConvertTo-Json -Depth 7 -Compress))) $daemon.SID
    }
    $parentReaders = @($accounts | ForEach-Object { $_.SID })
    $appRoot = New-ProtectedFixtureKey $software 'AgentBoard' $parentReaders
    $ownedRegistry = $true
    $authority = New-ProtectedFixtureKey $appRoot 'Bootstrap' $parentReaders
    foreach ($actor in $daemon, $other) { $enrollmentKeys[$actor.SID] = New-ProtectedFixtureKey $authority $actor.SID @($actor.SID) }
    Publish-Selection $daemon 'A' 1
    Publish-Selection $other 'B' 1
    Assert-Setup 'active-read-daemon' $daemon 'registry-read' 'A'
    Assert-Setup 'active-read-other-daemon' $other 'registry-read' 'B'
    Assert-Setup 'daemon-cannot-read-other-pin' $daemon 'registry-deny-read' 'B'
    Assert-Setup 'daemon-cannot-publish' $daemon 'registry-deny-write' 'A'
    Assert-Setup 'no-pin-read-by-provisioner' $provisioner 'registry-deny-read' 'A'
    Assert-Setup 'no-pin-read-by-custodian' $custodian 'registry-deny-read' 'A'
    Assert-Setup 'provisioner-cannot-read-identity' $provisioner 'key-deny-read' 'A'
    Assert-Setup 'custodian-cannot-write-bundle' $custodian 'bundle-deny-write' 'A'
    Assert-Setup 'daemon-cannot-write-bundle' $daemon 'bundle-deny-write' 'A'

    Assert-App 'selected-A' $daemon 'A'
    Assert-App 'another-daemon-cannot-select-A' $other 'A' 'secret-custody'
    Publish-Selection $daemon 'B' 2
    Assert-App 'selected-B' $daemon 'B'
    Assert-App 'stale-intact-A' $daemon 'A' 'secret-custody'
    $originalActive = Active-Fingerprint $daemon
    Assert-Setup 'identity-bytes-replaced-in-place' $custodian 'custodian-crlf' 'B'
    Assert-Codec 'control-stage' 'B'
    Assert-App 'same-key-identity-pin-refusal' $daemon 'B' 'secret-custody'
    Assert-Setup 'identity-bytes-restored-in-place' $custodian 'custodian-lf' 'B'
    Assert-App 'exact-identity-restored' $daemon 'B'
    Assert-Setup 'ciphertext-replaced-in-place' $provisioner 'provisioner-replace' 'B'
    Assert-Codec 'control-replacement' 'B'
    Assert-App 'valid-ciphertext-pin-refusal' $daemon 'B' 'secret-custody'
    Assert-Setup 'different-private-identity-in-place' $custodian 'custodian-other-key' 'B'
    Assert-Setup 'alternate-pair-ciphertext-in-place' $provisioner 'provisioner-other-recipient' 'B'
    Assert-Codec 'control-replacement' 'B'
    Assert-App 'valid-alternate-pair-refusal' $daemon 'B' 'secret-custody'
    if ((Active-Fingerprint $daemon) -cne $originalActive) { throw 'Fixture mutated authority during unchanged-admission controls.' }
    Assert-Setup 'restore-original-recipient-only' $provisioner 'provisioner-replace' 'B'
    Publish-Selection $daemon 'B' 3
    Assert-App 'digest-matched-wrong-unlock' $daemon 'B' 'secret-unlock'
    Write-Host 'Windows role-custody process matrix PASS (not a production startup or no-attempt network trace).'
} finally {
    $cleanupFailed = $false
    if ($null -ne $listener) { $listener.Stop() }
    for ($i = $registryHandles.Count - 1; $i -ge 2; $i--) {
        try { $registryHandles[$i].Dispose() } catch { $cleanupFailed = $true }
    }
    if ($ownedRegistry) {
        try { $software.DeleteSubKeyTree('AgentBoard', $false) } catch { $cleanupFailed = $true }
    }
    for ($i = [Math]::Min(1, $registryHandles.Count - 1); $i -ge 0; $i--) {
        try { $registryHandles[$i].Dispose() } catch { $cleanupFailed = $true }
    }
    if ($ownedRoot) {
        try { Remove-Item -LiteralPath $root -Recurse -Force } catch { $cleanupFailed = $true }
    }
    foreach ($actor in $accounts) {
        try { Remove-LocalUser -SID $actor.SID } catch { $cleanupFailed = $true }
        finally { $actor.Credential.Password.Dispose() }
    }
    if ($cleanupFailed) { throw 'Disposable fixture resource cleanup failed.' }
}
