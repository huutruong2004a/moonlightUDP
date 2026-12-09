#ifndef DefaultServerUrl
  #define DefaultServerUrl "https://stream.example.com:48003/agent"
#endif
#ifndef ApolloInstallerPath
  #define ApolloInstallerPath "Apollo-0.4.6.exe"
#endif
#ifndef AgentExePath
  #define AgentExePath "..\target\release\ml-agent.exe"
#endif
#ifndef OutputDir
  #define OutputDir "output"
#endif

[Setup]
AppId={{8D6B4F3B-4E12-4F6D-9B7A-12B9D3A1F001}
AppName=Moonlight Web Agent (Apollo + QUIC)
AppVersion=1.0.0
AppPublisher=Moonlight Web UDP
DefaultDirName={autopf}\MoonlightAgent
DisableProgramGroupPage=yes
PrivilegesRequired=admin
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
OutputDir={#OutputDir}
OutputBaseFilename=MoonlightAgent-Setup
Compression=lzma2
SolidCompression=yes
WizardStyle=modern
DisableWelcomePage=no

[Languages]
Name: "vi"; MessagesFile: "compiler:Default.isl"

[Messages]
vi.WelcomeLabel1=Cài đặt Moonlight Web Agent
vi.WelcomeLabel2=Trình cài đặt này sẽ tự động cài Apollo Host (bao gồm màn hình ảo Virtual Display) và Agent kết nối ngược WebTransport QUIC.%n%nSau khi cài xong, bạn chỉ cần mở trình duyệt vào web, ghép đôi PIN 1 lần là điều khiển được máy tính từ xa mà không cần mở port modem.
vi.ButtonNext=Tiếp tục >
vi.ButtonBack=< Quay lại
vi.ButtonInstall=Cài đặt
vi.ButtonFinish=Hoàn tất
vi.ButtonCancel=Hủy

[Files]
Source: "{#AgentExePath}"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#ApolloInstallerPath}"; DestDir: "{tmp}"; DestName: "ApolloSetup.exe"; Flags: deleteafterinstall

[Registry]
Root: HKCU; Subkey: "Software\Microsoft\Windows\CurrentVersion\Run"; ValueType: string; ValueName: "MoonlightAgent"; ValueData: """{app}\ml-agent.exe"" --background"; Flags: uninsdeletevalue

[Run]
Filename: "{tmp}\ApolloSetup.exe"; Parameters: "/S"; StatusMsg: "Đang cài đặt Apollo Host và driver màn hình ảo (SudoVDA)..."; Flags: waituntilterminated
Filename: "{app}\ml-agent.exe"; Parameters: "--background"; Description: "Khởi động Moonlight Web Agent chạy ngầm ngay"; Flags: nowait postinstall runasoriginaluser skipifsilent

[UninstallRun]
Filename: "taskkill.exe"; Parameters: "/F /IM ml-agent.exe"; Flags: runhidden; RunOnceId: "KillMoonlightAgent"

[Code]
var
  AgentConfigPage: TInputQueryWizardPage;

procedure InitializeWizard();
var
  CompName: string;
begin
  CompName := GetComputerNameString();
  if CompName = '' then
    CompName := 'My-PC';

  AgentConfigPage := CreateInputQueryPage(
    wpSelectDir,
    'Cấu hình kết nối tới Web Server',
    'Nhập thông tin tài khoản Web để máy tính này tự đăng ký lên trang quản lý.',
    'Agent sẽ chạy ngầm và tự kết nối lại mỗi khi bật Windows (không cần mở port modem).'
  );
  AgentConfigPage.Add('Địa chỉ Server Web (QUIC):', False);
  AgentConfigPage.Add('Tên đăng nhập trên Web:', False);
  AgentConfigPage.Add('Mật khẩu tài khoản Web:', True);
  AgentConfigPage.Add('Tên máy hiển thị:', False);

  AgentConfigPage.Values[0] := '{#DefaultServerUrl}';
  AgentConfigPage.Values[1] := '';
  AgentConfigPage.Values[2] := '';
  AgentConfigPage.Values[3] := CompName;
end;

function NextButtonClick(CurPageID: Integer): Boolean;
begin
  Result := True;
  if CurPageID = AgentConfigPage.ID then
  begin
    if Trim(AgentConfigPage.Values[0]) = '' then
    begin
      MsgBox('Vui lòng nhập địa chỉ Server Web.', mbError, MB_OK);
      Result := False;
      Exit;
    end;
    if Trim(AgentConfigPage.Values[1]) = '' then
    begin
      MsgBox('Vui lòng nhập Tên đăng nhập trên Web.', mbError, MB_OK);
      Result := False;
      Exit;
    end;
    if AgentConfigPage.Values[2] = '' then
    begin
      MsgBox('Vui lòng nhập Mật khẩu tài khoản Web.', mbError, MB_OK);
      Result := False;
      Exit;
    end;
  end;
end;

function JsonEscape(const S: string): string;
var
  I: Integer;
  Ch: Char;
begin
  Result := '';
  for I := 1 to Length(S) do
  begin
    Ch := S[I];
    case Ch of
      '\': Result := Result + '\\';
      '"': Result := Result + '\"';
      Chr(13): Result := Result + '\r';
      Chr(10): Result := Result + '\n';
      Chr(9): Result := Result + '\t';
    else if Ord(Ch) > 127 then
      Result := Result + '\u' + Format('%.4x', [Ord(Ch)])
    else
      Result := Result + Ch;
    end;
  end;
end;

procedure WriteAgentConfig();
var
  DirPath, FilePath, MachineName, JsonText: string;
begin
  DirPath := ExpandConstant('{userappdata}\MoonlightAgent');
  ForceDirectories(DirPath);
  FilePath := DirPath + '\agent.json';

  MachineName := Trim(AgentConfigPage.Values[3]);
  if MachineName = '' then
    MachineName := GetComputerNameString();

  JsonText :=
    '{' + #13#10 +
    '  "server": "' + JsonEscape(Trim(AgentConfigPage.Values[0])) + '",' + #13#10 +
    '  "username": "' + JsonEscape(Trim(AgentConfigPage.Values[1])) + '",' + #13#10 +
    '  "password": "' + JsonEscape(AgentConfigPage.Values[2]) + '",' + #13#10 +
    '  "machine_name": "' + JsonEscape(MachineName) + '",' + #13#10 +
    '  "apollo_http_port": 47989,' + #13#10 +
    '  "apollo_https_port": 47984,' + #13#10 +
    '  "insecure_skip_verify": false' + #13#10 +
    '}' + #13#10;

  SaveStringToFile(FilePath, AnsiString(JsonText), False);
end;

procedure EnsureApolloLowLatencyConfig();
var
  ConfDir, ConfPath, ConfText: string;
  RawAnsi: AnsiString;
begin
  ConfDir := ExpandConstant('{commonpf}\Apollo\config');
  if not DirExists(ExpandConstant('{commonpf}\Apollo')) then
    Exit;
  ForceDirectories(ConfDir);
  ConfPath := ConfDir + '\sunshine.conf';
  ConfText := '';
  if FileExists(ConfPath) then
  begin
    if LoadStringFromFile(ConfPath, RawAnsi) then
      ConfText := string(RawAnsi);
  end;

  if Pos('nvenc_preset', ConfText) = 0 then
  begin
    if (ConfText <> '') and (ConfText[Length(ConfText)] <> Chr(10)) then
      ConfText := ConfText + Chr(13) + Chr(10);
    ConfText := ConfText + 'nvenc_preset = 1' + Chr(13) + Chr(10);
    SaveStringToFile(ConfPath, AnsiString(ConfText), False);
  end;
end;

procedure CurStepChanged(CurStep: TSetupStep);
var
  ResultCode: Integer;
begin
  if CurStep = ssInstall then
  begin
    Exec('taskkill.exe', '/F /IM ml-agent.exe', '', SW_HIDE, ewWaitUntilTerminated, ResultCode);
  end
  else if CurStep = ssPostInstall then
  begin
    WriteAgentConfig();
    EnsureApolloLowLatencyConfig();
  end;
end;
