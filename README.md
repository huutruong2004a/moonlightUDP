# Moonlight Web UDP (WebTransport QUIC + WebCodecs)

Phiên bản tùy biến từ [MrCreativ3001/moonlight-web-stream](https://github.com/MrCreativ3001/moonlight-web-stream), tối ưu độ trễ thấp để điều khiển PC từ xa qua trình duyệt (Blender 3D, game FPS, làm việc từ xa) với giao diện Tiếng Việt hoàn chỉnh.

> **Lưu ý kiến trúc:** Repo này chỉ chạy phía web/relay (`web-server` + giao diện trình duyệt). Máy chủ phát hình (Host) vẫn dùng **Apollo** hoặc **Sunshine** bản gốc của tác giả, không cần chỉnh sửa hay cài thêm plugin.

---

## 1. Các nâng cấp chính so với bản gốc

- **WebTransport HTTP/3 QUIC trên UDP (mặc định trong chế độ `Tự động`):**
  - Video chạy theo từng GOP (`unidirectional stream 0x10`), tự hủy stream cũ ngay khi có khung IDR mới để tránh dồn độ trễ.
  - Âm thanh Opus chạy trên 1 `QUIC unidirectional stream` riêng (`0x11`), đúng thứ tự và tách biệt hoàn toàn khỏi luồng video.
  - Chuột/tay cầm gửi qua `QUIC datagram` (`0x21`) không chờ tái truyền (non-blocking), có cơ chế fallback `WebTransport → WebRTC → WebSocket` tự động theo điều kiện mạng.
- **Giải mã phần cứng WebCodecs (`4:2:0`):**
  - Chặn trình duyệt tự đàm phán nhầm sang profile `4:4:4` (`h265Rext10444`, vốn bị ép rơi xuống giải mã CPU trên nhiều máy văn phòng), ưu tiên H.264 / H.265 / AV1 4:2:0 GPU.
- **Chuột 1:1 độ trễ thấp (`pointerrawupdate`):**
  - Bắt trực tiếp `pointerrawupdate` + `getCoalescedEvents()`, gom chu kỳ `2ms` ở WebTransport (`3ms` ở WebRTC) và truyền `movementX / movementY` 1:1 khi khóa chuột (không nhân lệch theo kích thước cửa sổ / DPI).
- **Tối ưu đường truyền nội bộ tới Apollo (`127.0.0.1` / LAN):**
  - Tự nhận diện địa chỉ local/private để bật `StreamingConfig::Local` + `packet_size = 1392` thay vì băm nhỏ `1024B`, tránh rớt gói loopback và bão IDR gây nhòe hình.
- **Giao diện Tiếng Việt & HUD trực tiếp:**
  - Mặc định ngôn ngữ Tiếng Việt (`vi`), mở thanh kéo Bitrate tối đa lên `100.000 kbps`, thanh preset cấu hình nhanh (FPS 120Hz / Blender Nét / 4G), phím tắt `F8` bật/tắt HUD thông số, `Ctrl + Shift + I` toàn màn hình + khóa chuột.

---

## 2. Yêu cầu & Cài đặt Host (Apollo / Sunshine)

1. Cài đặt **Apollo** (khuyên dùng vì có sẵn Virtual Display `SudoVDA`) hoặc **Sunshine** bản gốc trên máy Windows cần điều khiển.
2. Cấu hình gợi ý trong Apollo Web UI (`https://localhost:47990`):
   - **NVENC Preset:** `P1` (tốc độ nhanh nhất, độ trễ thấp nhất).
   - **Two-pass mode / Spatial AQ:** có thể tắt nếu muốn giảm thêm vài ms độ trễ encode.
   - **Virtual Display:** nên dùng làm app chính để luôn khớp đúng độ phân giải `1920×1080` hoặc `2560×1440`.

---

## 3. Cách Build từ mã nguồn

### Yêu cầu môi trường
- **Rust** (`stable-x86_64-pc-windows-gnu` trên Windows với WinLibs MinGW-w64 UCRT, hoặc `stable` trên Linux)
- **Node.js** + **npm**

### Bước 1: Cài thư viện JS & Build Frontend (`dist/`)
```powershell
npm install
npx tsc --noEmit
npx webpack --mode=production
```

### Bước 2: Build Backend (`web-server`)
Trên **Windows (MinGW GNU toolchain)**:
```powershell
$env:RUSTUP_TOOLCHAIN = "stable-x86_64-pc-windows-gnu"
cargo test
cargo build --release --bin web-server
```
Trên **Linux**:
```bash
cargo test
cargo build --release --bin web-server
```

### Bước 3: Đóng gói thư mục chạy
Tạo một thư mục chạy (ví dụ `package/`) gồm:
- `web-server.exe` (từ `target/release/web-server.exe`) hoặc `web-server` trên Linux
- Toàn bộ nội dung thư mục `dist/` copy vào thư mục con `static/` đặt cạnh `web-server.exe`
- Thư mục `server/` (tạo sẵn hoặc để server tự sinh `server/data.json` khi chạy)

> Lưu ý: Binary `web-server` tìm giao diện tĩnh tại `./static` (thư mục làm việc hiện tại phải đứng trong thư mục chứa `web-server` và `static/`).

---

## 4. Cách Chạy Server

### Chế độ A — Chạy mạng nội bộ LAN (HTTP)
Chỉ thử nhanh trong mạng LAN:
```powershell
.\web-server.exe --bind-address 0.0.0.0:8080
```
*(Lưu ý: WebTransport, WebCodecs GPU, PointerLock toàn màn hình đầy đủ yêu cầu ngữ cảnh HTTPS — trừ khi truy cập `http://localhost:8080` trên chính máy đó.)*

### Chế độ B — Chạy qua Internet bằng HTTPS + WebTransport QUIC (Khuyên dùng)
WebTransport và WebCodecs cần chứng chỉ SSL hợp lệ cho tên miền (ví dụ Let's Encrypt lấy qua Caddy / Certbot / Acme).

```powershell
.\web-server.exe `
  --bind-address 0.0.0.0:47988 `
  --webtransport-bind-address 0.0.0.0:48003 `
  --webrtc-port-range 48004:48009 `
  --webrtc-nat-1to1-host <PUBLIC_IP> `
  --ssl-certificate <PATH_TO_FULLCHAIN_CRT> `
  --ssl-private-key <PATH_TO_PRIVKEY>
```

### Danh sách cờ CLI & Biến môi trường hỗ trợ WebTransport / Mạng

| Cờ CLI | Biến môi trường | Ý nghĩa |
|---|---|---|
| `--bind-address` | `BIND_ADDRESS` | Địa chỉ & cổng HTTP/HTTPS (ví dụ `0.0.0.0:47988`) |
| `--webtransport-bind-address` | `WEBTRANSPORT_BIND_ADDRESS` | Cổng UDP cho WebTransport HTTP/3 QUIC (ví dụ `0.0.0.0:48003`) |
| `--webtransport-public-port` | `WEBTRANSPORT_PUBLIC_PORT` | Cổng UDP public quảng bá ra trình duyệt nếu NAT đổi port |
| `--webtransport-public-host` | `WEBTRANSPORT_PUBLIC_HOST` | Hostname public (kiểm tra khớp `Origin` chống CSRF) |
| `--webrtc-port-range` | `WEBRTC_PORT_RANGE` | Dải cổng UDP dự phòng cho WebRTC (ví dụ `48004:48009`) |
| `--webrtc-nat-1to1-host` | `WEBRTC_NAT_1TO1_HOST` | IP WAN public cho WebRTC 1:1 NAT |
| `--ssl-certificate` | `SSL_CERTIFICATE` | Đường dẫn file chứng chỉ `.crt` / `.pem` |
| `--ssl-private-key` | `SSL_PRIVATE_KEY` | Đường dẫn file khóa riêng `.key` |

---

## 5. Mở Port Router (Port Forwarding) & Firewall

Chỉ mở đúng các cổng cho `web-server` về IP LAN máy chạy `web-server` (không cần mở cổng Web UI `47990` của Apollo ra Internet):

| Giao thức | Cổng | Mục đích |
|---|---|---|
| **TCP** | `47988` | Giao diện web HTTPS & API điều khiển phiên |
| **UDP** | `48003` | Kênh **WebTransport (HTTP/3 QUIC)** chính cho video/audio/input |
| **UDP** | `48004 – 48009` | Kênh WebRTC dự phòng khi mạng chặn QUIC |

Nếu lấy chứng chỉ Let's Encrypt lần đầu bằng HTTP-01 challenge, mở tạm **TCP `80`** trỏ về máy chủ trong lúc xin cert, xin xong có thể đóng lại nếu muốn (hoặc giữ cho gia hạn tự động). Trên Windows Firewall nhớ cho phép `web-server.exe` đi qua cả TCP và UDP.

---

## 6. Hướng dẫn Sử dụng

1. Truy cập `https://<TEN_MIEN>:47988` trên **Chrome** hoặc **Edge**.
2. **Lần đầu đăng nhập:** tài khoản đầu tiên tạo sẽ là **Admin** (dữ liệu lưu ở `server/data.json`).
3. Bấm **Thêm máy chủ (Host)**:
   - Nếu `web-server` chạy cùng máy với Apollo: nhập `127.0.0.1` (khuyên dùng để tự bật chế độ `Local / 1392B`).
   - Nếu chạy trên máy khác trong LAN: nhập IP LAN của máy cài Apollo.
4. Bấm vào biểu tượng máy chủ để lấy mã **PIN 4 số**, nhập vào trang Apollo (`https://localhost:47990` → tab *PIN*) để ghép đôi 1 lần.
5. **Cấu hình khuyên dùng trong Cài đặt:**
   - **Giao thức truyền tải:** `Tự động (Ưu tiên WebTransport QUIC)`
   - **Chuẩn nén Video (Codec):** `H264` (FPS siêu mượt, độ trễ thấp) hoặc `H265` (nét hơn cho Blender/chữ nhỏ ở cùng bitrate)
   - **Bitrate:** `20000 – 40000` Kbps cho mạng cáp quang; `8000 – 15000` Kbps cho 4G
   - **Vẽ qua Canvas:** Tắt (ưu tiên `<video>` phần cứng `VideoMediaStreamTrackGenerator`)
6. **Phím tắt khi đang stream:**
   - **Click chuột vào màn hình lần đầu:** mở khóa phát âm thanh của trình duyệt và tương tác.
   - **`Ctrl + Shift + I`:** bật/tắt Toàn màn hình + Khóa chuột 1:1 (dùng trong Blender / FPS).
   - **`F8`:** bật/tắt bảng HUD thông số (`RTT`, `FPS`, `Bitrate`, `Transport`).
   - **`Esc` (giữ hoặc nhấn):** thoát khóa chuột / toàn màn hình.

### Dùng cho nhóm 3–4 người (không cần mở port máy bạn bè)
- Vào mục **Quản trị** (Admin) để tạo tài khoản riêng cho từng thành viên và giới hạn `Bitrate tối đa` nếu cần.
- Đưa file cài đặt **`MoonlightAgent-Setup.exe`** (hoặc `ml-agent.exe`) cho bạn bè chạy trên máy họ — xem mục 7 bên dưới.

---

## 7. `ml-agent` & Bộ cài 1-Click (`MoonlightAgent-Setup.exe`)

`ml-agent` là agent kết nối ngược qua **QUIC (`UDP 48003 /agent`)**, dùng chung luôn cổng QUIC sẵn có của server để người dùng cuối **không cần mở port modem** và **không cần cài WireGuard / Tailscale**:

1. `ml-agent.exe` gọi trực tiếp tới `web-server` qua QUIC và tự đăng ký Host (`agent://<tên_máy>`) vào đúng tài khoản web của người đó.
2. Mọi thao tác ghép đôi PIN / lấy danh sách app đều đi qua đường hầm QUIC loopback tới Apollo `127.0.0.1` tại máy bạn.
3. Khi stream chạy, `ml-agent.exe` nhận frame từ Apollo ở chế độ `Local (1392B)` rồi đẩy luồng QUIC zero-parse qua `web-server` thẳng tới trình duyệt.

### Chạy `ml-agent.exe` trực tiếp bằng CLI (nếu đã tự cài Apollo)
```powershell
.\ml-agent.exe `
  --server https://<TEN_MIEN>:48003/agent `
  --username <TAI_KHOAN_WEB> `
  --password <MAT_KHAU> `
  --machine-name My-PC
```
*(Hoặc tạo file `%APPDATA%\MoonlightAgent\agent.json` với `server`, `username`, `password`, `machine_name` rồi chạy `ml-agent.exe --background`.)*

### Tự đóng gói bộ cài 1-Click `MoonlightAgent-Setup.exe`
Bộ cài Inno Setup ([`installer/MoonlightAgent.iss`](installer/MoonlightAgent.iss)) gộp sẵn:
- Bộ cài **Apollo gốc** (tự cài service + driver màn hình ảo `SudoVDA`, tự thêm `nvenc_preset = 1` nếu chưa có).
- **`ml-agent.exe`** (tự tạo `agent.json` theo thông tin nhập trong wizard, đăng ký tự chạy ngầm khi bật Windows).

Cách build bộ cài (cần cài sẵn [Inno Setup 6](https://jrsoftware.org/isinfo.php) và tải sẵn `Apollo-x.y.z.exe`):
```powershell
powershell -ExecutionPolicy Bypass -File .\installer\build-installer.ps1 `
  -DefaultServerUrl "https://<TEN_MIEN>:48003/agent" `
  -ApolloInstallerPath "C:\path\to\Apollo-0.4.6.exe"
```
File `MoonlightAgent-Setup.exe` xuất ra chỉ cần gửi cho bạn bè cài 1 lần (bấm *Yes* UAC cho driver Apollo), sau đó mở web đăng nhập và nhập mã PIN Apollo ở `https://localhost:47990` là dùng được ngay.
