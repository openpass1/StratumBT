# The setup program writes HKCU and the real per-user Start Menu. Only run this
# on a disposable GitHub-hosted Windows image with an unused Shardis profile.
$ErrorActionPreference = 'Stop'
if (!$IsWindows -or $env:GITHUB_ACTIONS -ne 'true' -or $env:SHARDIS_RUNNER -ne 'github-hosted') {
    throw 'Installer smoke test requires a GitHub-hosted Windows runner'
}
$local = [Environment]::GetFolderPath('LocalApplicationData')
$homeDir = Join-Path $local 'Shardis'
$link = Join-Path ([Environment]::GetFolderPath('Programs')) 'Shardis.lnk'
$progId = 'Shardis.Torrent.1'
$classes = 'HKEY_CURRENT_USER\Software\Classes'
$registered = 'HKEY_CURRENT_USER\Software\RegisteredApplications'
$capabilities = 'Software\Shardis\Capabilities'
$openWith = "$classes\.torrent\OpenWithProgids"
$choice = 'HKEY_CURRENT_USER\Software\Microsoft\Windows\CurrentVersion\Explorer\FileExts\.torrent\UserChoice'
$initialChoice = [Microsoft.Win32.Registry]::GetValue($choice, 'ProgId', $null)
$initialDefault = [Microsoft.Win32.Registry]::GetValue("$classes\.torrent", '', $null)
if ($null -ne [Microsoft.Win32.Registry]::GetValue($registered, 'Shardis', $null) -or
    $null -ne [Microsoft.Win32.Registry]::GetValue($openWith, 'Other.TestHandler', $null)) {
    throw 'Existing shell registration, refusing smoke test'
}
foreach ($path in @($homeDir, "$local\StratumBiT", "$local\Programs\Shardis", $link,
        "HKCU:\Software\Classes\$progId", "HKCU:\$capabilities",
        'HKCU:\Software\Microsoft\Windows\CurrentVersion\Uninstall\{A6C70CF8-EF40-4AA2-B9BC-1F7D965C0E90}_is1')) {
    if (Test-Path -LiteralPath $path) { throw 'Existing installation or profile, refusing smoke test' }
}
$setup = @(Get-ChildItem target/installer -Filter 'Shardis-*-Setup-x64.exe' -File)
if ($setup.Count -ne 1) { throw 'Expected one Shardis setup file' }
$temp = [IO.Directory]::CreateTempSubdirectory('shardis-').FullName
$appDir = Join-Path $temp 'Shardis Программы'
$exe = Join-Path $appDir 'shardis.exe'
$database = Join-Path $homeDir 'queue.sqlite'
$first = Join-Path $temp 'Первый файл.torrent'
$second = Join-Path $temp 'Второй файл.TORRENT'

function Invoke-Installer($Path, $Options) {
    Write-Output "Running $(Split-Path -Leaf $Path)"
    $proc = Start-Process -FilePath $Path -ArgumentList "/VERYSILENT /SUPPRESSMSGBOXES /NORESTART $Options" -PassThru
    if (!$proc.WaitForExit(60000) -or $proc.ExitCode -ne 0) { throw 'Setup or uninstall failed or stalled' }
}

function Assert-Registration([bool]$Enabled) {
    $command = [Microsoft.Win32.Registry]::GetValue("$classes\$progId\shell\open\command", '', $null)
    $handler = [Microsoft.Win32.Registry]::GetValue("HKEY_CURRENT_USER\$capabilities\FileAssociations", '.torrent', $null)
    $registeredApp = [Microsoft.Win32.Registry]::GetValue($registered, 'Shardis', $null)
    $entry = [Microsoft.Win32.Registry]::GetValue($openWith, $progId, $null)
    if ($Enabled) {
        if ($command -ne ('"' + $exe + '" "%1"')) { throw 'Incorrect Open command' }
        if ($handler -ne $progId) { throw 'Missing Capabilities association' }
        if ($registeredApp -ne $capabilities) { throw 'Missing RegisteredApplications entry' }
        if ($null -eq $entry) { throw 'Missing OpenWithProgids registration' }
    } elseif ($command -or $handler -or $registeredApp -or $null -ne $entry) {
        throw 'Unexpected Shardis registration'
    }
    if ([Microsoft.Win32.Registry]::GetValue($choice, 'ProgId', $null) -ne $initialChoice -or
        [Microsoft.Win32.Registry]::GetValue("$classes\.torrent", '', $null) -ne $initialDefault -or
        [Microsoft.Win32.Registry]::GetValue($openWith, 'Other.TestHandler', $null) -ne 'sentinel') {
        throw 'Registration changed a user choice or another application'
    }
}

# Invoke the registered Open verb via the shell, exactly as with "Open with".
# Selecting the class explicitly avoids the default-app picker on fresh images.
Add-Type -TypeDefinition @'
using System;
using System.ComponentModel;
using System.Runtime.InteropServices;
public static class ShardisShell {
    [StructLayout(LayoutKind.Sequential, CharSet = CharSet.Unicode)]
    public struct ExecuteInfo {
        public int size, mask;
        public IntPtr hwnd;
        public string verb, file, parameters, directory;
        public int show;
        public IntPtr instance, item;
        public string className;
        public IntPtr key;
        public int hotKey;
        public IntPtr icon, process;
    }
    [DllImport("shell32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    static extern bool ShellExecuteEx(ref ExecuteInfo info);
    [DllImport("kernel32.dll")] static extern int GetProcessId(IntPtr handle);
    [DllImport("kernel32.dll")] static extern int WaitForSingleObject(IntPtr handle, int ms);
    [DllImport("kernel32.dll")] static extern bool GetExitCodeProcess(IntPtr handle, out int code);
    [DllImport("kernel32.dll")] static extern bool CloseHandle(IntPtr handle);
    [DllImport("user32.dll")] static extern bool PostMessageW(IntPtr hwnd, int message, IntPtr key, IntPtr data);
    public static int Open(string path, string handler, bool forwarded) {
        // CLASSNAME | NOCLOSEPROCESS | NOASYNC | FLAG_NO_UI
        var info = new ExecuteInfo { size = Marshal.SizeOf<ExecuteInfo>(), mask = 0x541,
            verb = "open", file = path, className = handler, show = 1 };
        if (!ShellExecuteEx(ref info)) throw new Win32Exception(Marshal.GetLastWin32Error());
        if (info.process == IntPtr.Zero) throw new Exception("Open verb did not launch a process");
        try {
            if (forwarded && (WaitForSingleObject(info.process, 30000) != 0 ||
                !GetExitCodeProcess(info.process, out int code) || code != 0))
                throw new Exception("Second process failed to hand off and exit");
            return GetProcessId(info.process);
        } finally { CloseHandle(info.process); }
    }
    public static void Escape(IntPtr window) {
        if (!PostMessageW(window, 0x100, (IntPtr)27, (IntPtr)0x10001) ||
            !PostMessageW(window, 0x101, (IntPtr)27, new IntPtr(unchecked((int)0xC0010001))))
            throw new Exception("Cannot dismiss the preview");
    }
}
'@

function Wait-ShardisTitle($Process, $Expected) {
    $clock = [Diagnostics.Stopwatch]::StartNew()
    while ($clock.Elapsed.TotalSeconds -lt 30) {
        $Process.Refresh()
        if ($Process.HasExited) { throw 'Primary process exited unexpectedly' }
        if ($Process.MainWindowTitle -eq $Expected) { return }
        Start-Sleep -Milliseconds 100
    }
    throw "Timeout waiting for '$Expected', last title '$($Process.MainWindowTitle)'"
}

# Seed a fresh, empty profile with update checks disabled. The Shardis backend
# does no peer discovery during local previews. Neither preview is confirmed.
New-Item -ItemType Directory -Path $homeDir | Out-Null
@'
import hashlib, json, sqlite3, sys
from pathlib import Path
db, folder, *samples = sys.argv[1:]
with sqlite3.connect(db) as con:
    con.executescript("""
        CREATE TABLE profile(id INTEGER PRIMARY KEY, session INTEGER, settings TEXT);
        CREATE TABLE queue(position INTEGER PRIMARY KEY, job TEXT);
        PRAGMA user_version=1;
    """)
    settings = dict(engine="Shardis", auto_start=False, minimize_to_tray=False, check_updates=False, default_directory=folder)
    con.execute("INSERT INTO profile VALUES(1,0,?)", (json.dumps(settings),))
for i, path in enumerate(samples):
    digest = hashlib.sha1(bytes([i])).digest()
    Path(path).write_bytes(b"d4:infod6:lengthi1e4:name5:%d.bin12:piece lengthi16384e6:pieces20:" % i + digest + b"ee")
'@ | python - $database $temp $first $second
if ($LASTEXITCODE) { throw 'Cannot prepare local fixtures' }

[Microsoft.Win32.Registry]::SetValue($openWith, 'Other.TestHandler', 'sentinel')
Assert-Registration $false
$destination = '/DIR="' + $appDir + '" '
Invoke-Installer $setup[0].FullName ($destination + '/TASKS=torrent')
Assert-Registration $true
Invoke-Installer $setup[0].FullName ($destination + '/MERGETASKS="!torrent"')
Assert-Registration $false
Invoke-Installer $setup[0].FullName ($destination + '/TASKS=torrent')
Assert-Registration $true
foreach ($file in $link, "$appDir\THIRD_PARTY.txt", "$appDir\msvcp140.dll", "$appDir\vcruntime140.dll", "$appDir\vcruntime140_1.dll") {
    if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw "Missing installed file $file" }
}
if ((Get-FileHash $exe).Hash -ne (Get-FileHash target/release/shardis.exe).Hash) { throw 'Installed binary changed' }

$app = Get-Process -Id ([ShardisShell]::Open($first, $progId, $false))
$null = $app.Handle # Keep a process handle for the exit status after closing.
Wait-ShardisTitle $app 'Добавить торрент — Shardis'
if ($app.Path -ne $exe) { throw 'Shell opened the wrong binary' }
[ShardisShell]::Escape($app.MainWindowHandle)
Wait-ShardisTitle $app 'Shardis'
$forwarder = [ShardisShell]::Open($second, $progId, $true)
if ($forwarder -eq $app.Id) { throw 'Expected a separate forwarding process' }
Wait-ShardisTitle $app 'Добавить торрент — Shardis'
[ShardisShell]::Escape($app.MainWindowHandle)
Wait-ShardisTitle $app 'Shardis'
if (!$app.CloseMainWindow() -or !$app.WaitForExit(30000) -or $app.ExitCode -ne 0) {
    throw 'Client did not exit cleanly'
}
Write-Output 'Shell previews passed for cold launch and forwarding to the same window'

$before = (Get-FileHash $database).Hash
Invoke-Installer "$appDir\unins000.exe" ''
Assert-Registration $false
if ((Test-Path $exe) -or (Test-Path $link) -or (Get-FileHash $database).Hash -ne $before) {
    throw 'Uninstall left the client installed or altered its profile'
}
@'
import sqlite3, sys
with sqlite3.connect(sys.argv[1]) as con:
    if con.execute("SELECT session, (SELECT count(*) FROM queue) FROM profile").fetchall() != [(1,0)]:
        raise SystemExit("Expected one profile session and no committed jobs")
'@ | python - $database
if ($LASTEXITCODE) { throw 'Profile check failed' }
Write-Output 'Uninstall preserved the profile, user choice and other handlers'
