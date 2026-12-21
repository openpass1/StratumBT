; Build with installer/build.ps1. The installer and the app updater use distinct asset names.
[Setup]
AppId={{A6C70CF8-EF40-4AA2-B9BC-1F7D965C0E90}
AppName=Shardis
AppVersion={#ShardisVersion}
VersionInfoVersion={#FileVersion}
VersionInfoTextVersion={#ShardisVersion}
AppPublisher=Shardis
AppSupportURL=https://github.com/openpass1/StratumBT/issues
MinVersion=10.0
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
PrivilegesRequired=lowest
DefaultDirName={localappdata}\Programs\Shardis
DisableProgramGroupPage=yes
UninstallDisplayIcon={app}\shardis.exe
ChangesAssociations=yes
RestartApplications=no
WizardStyle=modern
SetupIconFile={#ShardisIcon}
OutputDir=..\target\installer
OutputBaseFilename=Shardis-{#ShardisVersion}-Setup-x64
Compression=lzma2
SolidCompression=yes

[Languages]
Name: "russian"; MessagesFile: "compiler:Languages\Russian.isl"

[Tasks]
Name: "torrent"; Description: "Добавить Shardis в список программ для открытия файлов .torrent"
Name: "desktopicon"; Description: "Создать ярлык на рабочем столе"; Flags: unchecked

[Files]
Source: "..\target\release\shardis.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "..\THIRD_PARTY.txt"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#VCRedist}\*.dll"; DestDir: "{app}"

[Icons]
Name: "{userprograms}\Shardis"; Filename: "{app}\shardis.exe"
Name: "{userdesktop}\Shardis"; Filename: "{app}\shardis.exe"; Tasks: desktopicon

[Registry]
; Register a candidate for Default Apps without overriding another client or Windows UserChoice.
Root: HKCU; Subkey: "Software\Classes\Shardis.Torrent.1"; ValueType: string; ValueData: "Файл BitTorrent"; Flags: uninsdeletekey; Tasks: torrent
Root: HKCU; Subkey: "Software\Classes\Shardis.Torrent.1\DefaultIcon"; ValueType: string; ValueData: """{app}\shardis.exe"",0"; Tasks: torrent
Root: HKCU; Subkey: "Software\Classes\Shardis.Torrent.1\shell\open\command"; ValueType: string; ValueData: """{app}\shardis.exe"" ""%1"""; Tasks: torrent
Root: HKCU; Subkey: "Software\Classes\.torrent\OpenWithProgids"; ValueType: string; ValueName: "Shardis.Torrent.1"; ValueData: ""; Flags: uninsdeletevalue uninsdeletekeyifempty; Tasks: torrent
Root: HKCU; Subkey: "Software\Shardis\Capabilities"; ValueType: string; ValueName: "ApplicationName"; ValueData: "Shardis"; Flags: uninsdeletekey; Tasks: torrent
Root: HKCU; Subkey: "Software\Shardis\Capabilities"; ValueType: string; ValueName: "ApplicationDescription"; ValueData: "Торрент-клиент для загрузки и раздачи файлов"; Tasks: torrent
Root: HKCU; Subkey: "Software\Shardis\Capabilities"; ValueType: string; ValueName: "ApplicationIcon"; ValueData: """{app}\shardis.exe"",0"; Tasks: torrent
Root: HKCU; Subkey: "Software\Shardis\Capabilities\FileAssociations"; ValueType: string; ValueName: ".torrent"; ValueData: "Shardis.Torrent.1"; Tasks: torrent
Root: HKCU; Subkey: "Software\RegisteredApplications"; ValueType: string; ValueName: "Shardis"; ValueData: "Software\Shardis\Capabilities"; Flags: uninsdeletevalue; Tasks: torrent

; A repair install can also opt out. Only remove Shardis-owned entries.
Root: HKCU; Subkey: "Software\RegisteredApplications"; ValueName: "Shardis"; Flags: deletevalue dontcreatekey; Tasks: not torrent
Root: HKCU; Subkey: "Software\Classes\.torrent\OpenWithProgids"; ValueName: "Shardis.Torrent.1"; Flags: deletevalue dontcreatekey; Tasks: not torrent
Root: HKCU; Subkey: "Software\Shardis\Capabilities"; Flags: deletekey dontcreatekey; Tasks: not torrent
Root: HKCU; Subkey: "Software\Classes\Shardis.Torrent.1"; Flags: deletekey dontcreatekey; Tasks: not torrent

[Run]
Filename: "{app}\shardis.exe"; Description: "Запустить Shardis"; Flags: nowait postinstall skipifsilent
Filename: "ms-settings:defaultapps"; Description: "Открыть параметры Windows, чтобы выбрать Shardis для .torrent"; Flags: shellexec nowait postinstall skipifsilent; Tasks: torrent
