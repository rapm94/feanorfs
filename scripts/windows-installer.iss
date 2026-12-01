#ifndef AppVersion
  #error AppVersion must be supplied to ISCC
#endif
#ifndef SourceDir
  #error SourceDir must be supplied to ISCC
#endif
#ifndef RepoRoot
  #error RepoRoot must be supplied to ISCC
#endif
#ifndef OutputDir
  #error OutputDir must be supplied to ISCC
#endif

[Setup]
AppId={{BE72C172-5649-4F36-AF25-61213F46C8E1}
AppName=FeanorFS
AppVersion={#AppVersion}
AppPublisher=FeanorFS
AppPublisherURL=https://github.com/rapm94/feanorfs
AppSupportURL=https://github.com/rapm94/feanorfs/issues
AppUpdatesURL=https://github.com/rapm94/feanorfs/releases
DefaultDirName={localappdata}\Programs\FeanorFS
DefaultGroupName=FeanorFS
DisableProgramGroupPage=yes
PrivilegesRequired=lowest
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
CloseApplications=yes
RestartApplications=no
ChangesEnvironment=yes
Compression=lzma2
SolidCompression=yes
WizardStyle=modern
OutputDir={#OutputDir}
OutputBaseFilename=FeanorFS-windows-x86_64-setup
UninstallDisplayIcon={app}\feanorfs-tray.exe
VersionInfoVersion={#AppVersion}
VersionInfoCompany=FeanorFS
VersionInfoDescription=FeanorFS encrypted folder mirroring installer
VersionInfoProductName=FeanorFS
VersionInfoProductVersion={#AppVersion}

[Files]
Source: "{#SourceDir}\feanorfs.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#SourceDir}\feanorfs-tray.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#RepoRoot}\LICENSE"; DestDir: "{app}"; Flags: ignoreversion

[Icons]
Name: "{group}\FeanorFS"; Filename: "{app}\feanorfs-tray.exe"; WorkingDir: "{%USERPROFILE}"
Name: "{group}\Uninstall FeanorFS"; Filename: "{uninstallexe}"

[Run]
Filename: "{app}\feanorfs-tray.exe"; Parameters: "--first-run"; WorkingDir: "{%USERPROFILE}"; Description: "Open FeanorFS in the system tray"; Flags: nowait postinstall skipifsilent

[Code]
const
  UserEnvironmentKey = 'Environment';

function NormalizePathSegment(S: String): String;
var
  Done: Boolean;
begin
  Result := Trim(S);
  Done := False;
  while (not Done) and (Length(Result) > 0) do
  begin
    if Result[Length(Result)] = '\' then
      Delete(Result, Length(Result), 1)
    else
      Done := True;
  end;
end;

procedure AddInstallDirToPath;
var
  AppDir: String;
  CurrentPath: String;
  Remaining: String;
  Segment: String;
  Semi: Integer;
  Found: Boolean;
begin
  AppDir := ExpandConstant('{app}');
  if not RegQueryStringValue(HKCU, UserEnvironmentKey, 'Path', CurrentPath) then
    CurrentPath := '';
  Found := False;
  Remaining := CurrentPath;
  while (Remaining <> '') and (not Found) do
  begin
    Semi := Pos(';', Remaining);
    if Semi = 0 then
    begin
      Segment := Remaining;
      Remaining := '';
    end
    else
    begin
      Segment := Copy(Remaining, 1, Semi - 1);
      Remaining := Copy(Remaining, Semi + 1, Length(Remaining) - Semi);
    end;
    if CompareText(NormalizePathSegment(Segment), NormalizePathSegment(AppDir)) = 0 then
      Found := True;
  end;
  if Found then
    exit;
  if CurrentPath = '' then
    CurrentPath := AppDir
  else
  begin
    if CurrentPath[Length(CurrentPath)] <> ';' then
      CurrentPath := CurrentPath + ';';
    CurrentPath := CurrentPath + AppDir;
  end;
  if not RegWriteExpandStringValue(HKCU, UserEnvironmentKey, 'Path', CurrentPath) then
    RaiseException('FeanorFS was installed, but its CLI could not be added to your user PATH.');
end;

procedure RemoveInstallDirFromPath;
var
  AppDir: String;
  CurrentPath: String;
  Remaining: String;
  Segment: String;
  Rebuilt: String;
  Semi: Integer;
begin
  AppDir := NormalizePathSegment(ExpandConstant('{app}'));
  if not RegQueryStringValue(HKCU, UserEnvironmentKey, 'Path', CurrentPath) then
    exit;
  Rebuilt := '';
  Remaining := CurrentPath;
  while Remaining <> '' do
  begin
    Semi := Pos(';', Remaining);
    if Semi = 0 then
    begin
      Segment := Remaining;
      Remaining := '';
    end
    else
    begin
      Segment := Copy(Remaining, 1, Semi - 1);
      Remaining := Copy(Remaining, Semi + 1, Length(Remaining) - Semi);
    end;
    if (NormalizePathSegment(Segment) <> '') and
       (CompareText(NormalizePathSegment(Segment), AppDir) <> 0) then
    begin
      if Rebuilt <> '' then
        Rebuilt := Rebuilt + ';';
      Rebuilt := Rebuilt + Segment;
    end;
  end;
  RegWriteExpandStringValue(HKCU, UserEnvironmentKey, 'Path', Rebuilt);
end;

procedure CurStepChanged(CurStep: TSetupStep);
begin
  if CurStep = ssPostInstall then
    AddInstallDirToPath;
end;

procedure CurUninstallStepChanged(CurUninstallStep: TUninstallStep);
begin
  if CurUninstallStep = usUninstall then
    RemoveInstallDirFromPath;
end;
