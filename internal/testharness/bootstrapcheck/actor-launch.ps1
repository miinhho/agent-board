# Source on a reviewed disposable Windows/amd64 qualification VM only.
# This launcher does not provision accounts, modify the registry, or start a service.
function Initialize-AgentBoardCheckActorLauncher {
    param([switch]$ApprovedDisposableVM)
    if (!$ApprovedDisposableVM -or [IntPtr]::Size -ne 8 -or !$IsWindows) {
        throw 'Native Windows fixture requires explicit disposable-VM approval.'
    }
    Add-Type -TypeDefinition @'
using System;
using System.ComponentModel;
using System.IO;
using System.Runtime.InteropServices;
using System.Security;
using System.Security.Principal;
using System.Text;
using Microsoft.Win32;
using Microsoft.Win32.SafeHandles;

public static class AgentBoardCheckActorLauncher {
    [StructLayout(LayoutKind.Sequential)]
    struct SA {
        public int Length;
        public IntPtr Descriptor;
        [MarshalAs(UnmanagedType.Bool)] public bool Inherit;
    }
    [StructLayout(LayoutKind.Sequential, CharSet=CharSet.Unicode)]
    struct Startup {
        public int Size;
        public string Reserved, Desktop, Title;
        public uint X, Y, XSize, YSize, XChars, YChars, Fill, Flags;
        public ushort Show, ReservedSize;
        public IntPtr ReservedBytes, Input, Output, Error;
    }
    [StructLayout(LayoutKind.Sequential)]
    struct ProcessInfo {
        public IntPtr Process, Thread;
        public uint PID, TID;
    }
    [DllImport("kernel32.dll", CharSet=CharSet.Unicode, SetLastError=true)]
    static extern SafeFileHandle CreateFile(string path, uint access, uint share, ref SA attributes,
        uint disposition, uint flags, IntPtr template);
    [DllImport("advapi32.dll", CharSet=CharSet.Unicode, SetLastError=true)]
    static extern bool CreateProcessWithLogonW(string user, string domain, IntPtr password, uint logonFlags,
        string application, StringBuilder command, uint flags, IntPtr environment, string cwd,
        ref Startup startup, out ProcessInfo process);
    [DllImport("advapi32.dll", SetLastError=true)]
    static extern bool OpenProcessToken(IntPtr process, uint access, out IntPtr token);
    [DllImport("advapi32.dll", CharSet=CharSet.Unicode, ExactSpelling=true)]
    static extern int RegCreateKeyExW(SafeRegistryHandle parent, string name, uint reserved, IntPtr keyClass,
        uint options, uint rights, ref SA attributes, out SafeRegistryHandle key, out uint disposition);
    [DllImport("kernel32.dll", SetLastError=true)] static extern uint ResumeThread(IntPtr thread);
    [DllImport("kernel32.dll", SetLastError=true)] static extern uint WaitForSingleObject(IntPtr handle, uint millis);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool GetExitCodeProcess(IntPtr process, out uint code);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool TerminateProcess(IntPtr process, uint status);
    [DllImport("kernel32.dll", SetLastError=true)] static extern bool CloseHandle(IntPtr handle);
    static Exception LaunchError(string operation) {
        return new InvalidOperationException(operation, new Win32Exception(Marshal.GetLastWin32Error()));
    }
    public static RegistryKey CreateProtectedRegistryKey(RegistryKey parent, string name, byte[] securityDescriptor) {
        if (String.IsNullOrEmpty(name) || name.Contains("\\") || securityDescriptor.Length == 0)
            throw new InvalidOperationException("fixture requires a new key component with an explicit descriptor");
        var pinned = GCHandle.Alloc(securityDescriptor, GCHandleType.Pinned);
        try {
            var sa = new SA { Length=Marshal.SizeOf(typeof(SA)), Descriptor=pinned.AddrOfPinnedObject(), Inherit=false };
            SafeRegistryHandle key;
            uint disposition;
            // KEY_ALL_ACCESS | KEY_WOW64_64KEY. Apply the DACL atomically at creation.
            int status = RegCreateKeyExW(parent.Handle, name, 0, IntPtr.Zero, 0, 0xF013F, ref sa, out key, out disposition);
            if (status != 0 || disposition != 1) {
                if (key != null) key.Dispose();
                if (status != 0) throw new Win32Exception(status);
                throw new InvalidOperationException("fixture refuses a preexisting registry key");
            }
            try { return RegistryKey.FromHandle(key, RegistryView.Registry64); }
            catch { key.Dispose(); throw; }
        } finally { pinned.Free(); }
    }
    static string QuoteArgument(string arg) {
        if (arg.Contains("\"") || arg.EndsWith("\\"))
            throw new InvalidOperationException("fixture argument is not in the bounded path/operation grammar");
        return "\"" + arg + "\"";
    }
    public static Tuple<uint,uint> Run(string user, SecureString credential, string expectedSid, string executable,
        string[] arguments, string cwd, string stdout, string stderr) {
        if (user.Contains("\\") || user.Contains("@")) throw new InvalidOperationException("expected local actor name");
        if (!Path.IsPathRooted(executable) || Path.GetFullPath(executable) != executable)
            throw new InvalidOperationException("expected canonical absolute fixture executable");
        var command = new StringBuilder(QuoteArgument(executable));
        foreach (var argument in arguments) command.Append(" ").Append(QuoteArgument(argument));
        var sa = new SA { Length=Marshal.SizeOf(typeof(SA)), Inherit=true };
        using (var input = CreateFile("NUL", 0x80000000, 3, ref sa, 3, 0, IntPtr.Zero))
        using (var output = CreateFile(stdout, 0x40000000, 1, ref sa, 1, 0, IntPtr.Zero))
        using (var error = CreateFile(stderr, 0x40000000, 1, ref sa, 1, 0, IntPtr.Zero)) {
            if (input.IsInvalid || output.IsInvalid || error.IsInvalid) throw LaunchError("fixture capture setup");
            var si = new Startup { Size=Marshal.SizeOf(typeof(Startup)), Flags=0x100,
                Input=input.DangerousGetHandle(), Output=output.DangerousGetHandle(), Error=error.DangerousGetHandle() };
            IntPtr password = Marshal.SecureStringToGlobalAllocUnicode(credential);
            IntPtr env = Marshal.StringToHGlobalUni("SystemRoot=" + Environment.GetFolderPath(Environment.SpecialFolder.Windows) + "\0");
            ProcessInfo pi;
            try {
                // CREATE_SUSPENDED | CREATE_UNICODE_ENVIRONMENT | CREATE_NO_WINDOW.
                if (!CreateProcessWithLogonW(user, Environment.MachineName, password, 0, executable,
                    command, 0x08000404, env, cwd, ref si, out pi))
                    throw LaunchError("fixture local logon/launch");
            } finally {
                Marshal.ZeroFreeGlobalAllocUnicode(password);
                Marshal.FreeHGlobal(env);
            }
            bool exited = false;
            try {
                IntPtr token;
                if (!OpenProcessToken(pi.Process, 0x0008, out token)) throw LaunchError("fixture token query");
                try {
                    using (var identity = new WindowsIdentity(token)) {
                        if (identity.User == null || identity.User.Value != expectedSid)
                            throw new InvalidOperationException("fixture launch used the wrong actor account");
                        foreach (var group in identity.Groups)
                            if (group.Value == "S-1-5-32-544")
                                throw new InvalidOperationException("fixture launched an administrative actor");
                    }
                } finally { CloseHandle(token); }
                if (ResumeThread(pi.Thread) != 1) throw LaunchError("fixture resume");
                if (WaitForSingleObject(pi.Process, 8000) != 0) throw new InvalidOperationException("fixture process deadline");
                exited = true;
                uint code;
                if (!GetExitCodeProcess(pi.Process, out code)) throw LaunchError("fixture process completion");
                return Tuple.Create(pi.PID, code);
            } finally {
                try {
                    if (!exited && (!TerminateProcess(pi.Process, 0xdead) || WaitForSingleObject(pi.Process, 2000) != 0))
                        throw new InvalidOperationException("fixture process cleanup could not confirm exit");
                } finally {
                    CloseHandle(pi.Thread);
                    CloseHandle(pi.Process);
                }
            }
        }
    }
}
'@
}

function Invoke-AgentBoardFixtureActor {
    param(
        [Parameter(Mandatory)] [PSCredential]$Credential,
        [Parameter(Mandatory)] [string]$ExpectedSid,
        [Parameter(Mandatory)] [string]$Executable,
        [Parameter(Mandatory)] [string[]]$Arguments,
        [Parameter(Mandatory)] [string]$WorkingDirectory,
        [Parameter(Mandatory)] [string]$CaptureDirectory
    )
    $out = Join-Path $CaptureDirectory 'stdout'
    $err = Join-Path $CaptureDirectory 'stderr'
    $process = [AgentBoardCheckActorLauncher]::Run($Credential.UserName, $Credential.Password, $ExpectedSid,
        $Executable, $Arguments, $WorkingDirectory, $out, $err)
    if ((Get-Item -LiteralPath $out).Length -gt 4096 -or (Get-Item -LiteralPath $err).Length -gt 4096) {
        throw 'Fixture output exceeded the capture contract.'
    }
    # The caller compares these streams in memory; never print or upload them.
    [pscustomobject]@{ PID=$process.Item1; Code=$process.Item2; Stdout=[IO.File]::ReadAllText($out); Stderr=[IO.File]::ReadAllText($err) }
}
