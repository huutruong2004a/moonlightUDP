use serde::Serialize;

#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct CursorShapePayload {
    pub css: Option<String>,
    pub png_base64: Option<String>,
    pub hotspot_x: u16,
    pub hotspot_y: u16,
    pub visible: bool,
}

#[cfg(windows)]
mod imp {
    use std::{
        collections::HashMap,
        ffi::c_void,
        mem::{size_of, zeroed},
        ptr::null_mut,
    };

    use windows_sys::Win32::{
        Graphics::Gdi::{
            BI_RGB, BITMAP, BITMAPINFO, BITMAPINFOHEADER, CreateCompatibleDC, DIB_RGB_COLORS,
            DeleteDC, DeleteObject, GetDIBits, GetObjectW, HBITMAP, HDC,
        },
        System::Console::SetConsoleCtrlHandler,
        UI::WindowsAndMessaging::{
            CURSOR_SHOWING, CURSORINFO, CreateCursor, DestroyCursor, GetCursorInfo, GetIconInfo,
            HCURSOR, ICONINFO, LoadCursorW, SPI_SETCURSORS, SetSystemCursor, SystemParametersInfoW,
        },
    };

    use super::{CursorShapePayload, encode_base64, encode_rgba_png};

    const MAX_CURSOR_DIM: u32 = 64;
    const MAX_CUSTOM_CACHE_ENTRIES: usize = 64;

    const STANDARD_CURSORS: &[(u32, &str)] = &[
        (32512, "default"),     // OCR_NORMAL / IDC_ARROW
        (32513, "text"),        // OCR_IBEAM
        (32514, "wait"),        // OCR_WAIT
        (32515, "crosshair"),   // OCR_CROSS
        (32516, "n-resize"),    // OCR_UP
        (32642, "nwse-resize"), // OCR_SIZENWSE
        (32643, "nesw-resize"), // OCR_SIZENESW
        (32644, "ew-resize"),   // OCR_SIZEWE
        (32645, "ns-resize"),   // OCR_SIZENS
        (32646, "move"),        // OCR_SIZEALL
        (32648, "not-allowed"), // OCR_NO
        (32649, "pointer"),     // OCR_HAND
        (32650, "progress"),    // OCR_APPSTARTING
    ];

    struct DcGuard(HDC);

    impl Drop for DcGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe {
                    DeleteDC(self.0);
                }
            }
        }
    }

    struct IconInfoGuard(ICONINFO);

    impl Drop for IconInfoGuard {
        fn drop(&mut self) {
            unsafe {
                if !self.0.hbmColor.is_null() {
                    DeleteObject(self.0.hbmColor as *mut c_void);
                }
                if !self.0.hbmMask.is_null() {
                    DeleteObject(self.0.hbmMask as *mut c_void);
                }
            }
        }
    }

    unsafe extern "system" fn console_ctrl_handler(_ctrl_type: u32) -> i32 {
        restore_system_cursors();
        0
    }

    pub fn restore_system_cursors() {
        unsafe {
            SystemParametersInfoW(SPI_SETCURSORS, 0, null_mut(), 0);
        }
    }

    pub fn install_ctrl_handler() {
        unsafe {
            SetConsoleCtrlHandler(Some(console_ctrl_handler), 1);
        }
    }

    pub struct HostCursorSync {
        std_cursors: HashMap<isize, &'static str>,
        custom_cache: HashMap<isize, CursorShapePayload>,
        last_visible: Option<bool>,
        last_hcursor: Option<isize>,
    }

    impl HostCursorSync {
        /// Hides standard Windows system cursors and indexes their handles for CSS mapping.
        pub fn activate() -> Self {
            let and_mask = [0xFFu8; 128];
            let xor_mask = [0x00u8; 128];
            let mut std_cursors = HashMap::with_capacity(STANDARD_CURSORS.len());

            unsafe {
                for &(ocr_id, _) in STANDARD_CURSORS {
                    let blank = CreateCursor(
                        null_mut(),
                        0,
                        0,
                        32,
                        32,
                        and_mask.as_ptr().cast(),
                        xor_mask.as_ptr().cast(),
                    );
                    if !blank.is_null() && SetSystemCursor(blank, ocr_id) == 0 {
                        DestroyCursor(blank);
                    }
                }
                for &(ocr_id, css_name) in STANDARD_CURSORS {
                    let handle = LoadCursorW(null_mut(), ocr_id as usize as *const u16);
                    if !handle.is_null() {
                        std_cursors.insert(handle as isize, css_name);
                    }
                }
            }

            Self {
                std_cursors,
                custom_cache: HashMap::new(),
                last_visible: None,
                last_hcursor: None,
            }
        }

        /// Polls the current Windows cursor and returns a payload only when shape or visibility changes.
        pub fn poll_change(&mut self) -> Option<CursorShapePayload> {
            let mut ci: CURSORINFO = unsafe { zeroed() };
            ci.cbSize = size_of::<CURSORINFO>() as u32;
            if unsafe { GetCursorInfo(&mut ci) } == 0 {
                return None;
            }

            let visible = (ci.flags & CURSOR_SHOWING) != 0;
            let handle = ci.hCursor as isize;
            if self.last_visible == Some(visible) && (!visible || self.last_hcursor == Some(handle))
            {
                return None;
            }

            self.last_visible = Some(visible);
            self.last_hcursor = Some(handle);

            if !visible {
                return Some(CursorShapePayload {
                    css: None,
                    png_base64: None,
                    hotspot_x: 0,
                    hotspot_y: 0,
                    visible: false,
                });
            }

            if let Some(&css) = self.std_cursors.get(&handle) {
                return Some(CursorShapePayload {
                    css: Some(css.to_string()),
                    png_base64: None,
                    hotspot_x: 0,
                    hotspot_y: 0,
                    visible: true,
                });
            }

            if let Some(cached) = self.custom_cache.get(&handle) {
                return Some(cached.clone());
            }

            let shape = extract_custom_cursor(ci.hCursor).unwrap_or_else(|| CursorShapePayload {
                css: Some("default".to_string()),
                png_base64: None,
                hotspot_x: 0,
                hotspot_y: 0,
                visible: true,
            });
            if self.custom_cache.len() >= MAX_CUSTOM_CACHE_ENTRIES {
                self.custom_cache.clear();
            }
            self.custom_cache.insert(handle, shape.clone());
            Some(shape)
        }
    }

    impl Drop for HostCursorSync {
        fn drop(&mut self) {
            restore_system_cursors();
        }
    }

    fn read_bitmap_dimensions(hbm: HBITMAP) -> Option<(u32, u32)> {
        let mut bmp: BITMAP = unsafe { zeroed() };
        let read = unsafe {
            GetObjectW(
                hbm as *mut c_void,
                size_of::<BITMAP>() as i32,
                (&raw mut bmp).cast(),
            )
        };
        if read == 0 || bmp.bmWidth <= 0 || bmp.bmHeight <= 0 {
            return None;
        }
        Some((bmp.bmWidth as u32, bmp.bmHeight as u32))
    }

    fn read_topdown_bgra(hdc: HDC, hbm: HBITMAP, width: u32, height: u32) -> Option<Vec<u8>> {
        let mut bmi: BITMAPINFO = unsafe { zeroed() };
        bmi.bmiHeader = BITMAPINFOHEADER {
            biSize: size_of::<BITMAPINFOHEADER>() as u32,
            biWidth: width as i32,
            biHeight: -(height as i32),
            biPlanes: 1,
            biBitCount: 32,
            biCompression: BI_RGB,
            ..unsafe { zeroed() }
        };
        let mut buf = vec![0u8; (width * height * 4) as usize];
        let lines = unsafe {
            GetDIBits(
                hdc,
                hbm,
                0,
                height,
                buf.as_mut_ptr().cast(),
                &raw mut bmi,
                DIB_RGB_COLORS,
            )
        };
        if lines == 0 {
            return None;
        }
        Some(buf)
    }

    fn extract_custom_cursor(hcursor: HCURSOR) -> Option<CursorShapePayload> {
        if hcursor.is_null() {
            return None;
        }
        let mut raw_info: ICONINFO = unsafe { zeroed() };
        if unsafe { GetIconInfo(hcursor, &mut raw_info) } == 0 {
            return None;
        }
        let info = IconInfoGuard(raw_info);
        let hdc = DcGuard(unsafe { CreateCompatibleDC(null_mut()) });
        if hdc.0.is_null() {
            return None;
        }

        let (width, height, rgba) = if !info.0.hbmColor.is_null() {
            let (w, h) = read_bitmap_dimensions(info.0.hbmColor)?;
            if w == 0 || h == 0 || w > MAX_CURSOR_DIM || h > MAX_CURSOR_DIM {
                return None;
            }
            let bgra = read_topdown_bgra(hdc.0, info.0.hbmColor, w, h)?;
            let mut rgba = vec![0u8; bgra.len()];
            let mut has_alpha = false;
            for (src, dst) in bgra.chunks_exact(4).zip(rgba.chunks_exact_mut(4)) {
                dst[0] = src[2];
                dst[1] = src[1];
                dst[2] = src[0];
                dst[3] = src[3];
                if src[3] != 0 {
                    has_alpha = true;
                }
            }
            if !has_alpha && !info.0.hbmMask.is_null() {
                if let Some((mw, mh)) = read_bitmap_dimensions(info.0.hbmMask)
                    && mw >= w
                    && mh >= h
                    && let Some(mask_bgra) = read_topdown_bgra(hdc.0, info.0.hbmMask, w, h)
                {
                    for (m, px) in mask_bgra.chunks_exact(4).zip(rgba.chunks_exact_mut(4)) {
                        px[3] = if m[0] == 0 { 255 } else { 0 };
                    }
                }
            }
            (w, h, rgba)
        } else if !info.0.hbmMask.is_null() {
            let (w, mask_h) = read_bitmap_dimensions(info.0.hbmMask)?;
            let h = mask_h / 2;
            if w == 0 || h == 0 || w > MAX_CURSOR_DIM || h > MAX_CURSOR_DIM || mask_h < h * 2 {
                return None;
            }
            let mask_bgra = read_topdown_bgra(hdc.0, info.0.hbmMask, w, h * 2)?;
            let half = (w * h * 4) as usize;
            let and_plane = &mask_bgra[..half];
            let xor_plane = &mask_bgra[half..half * 2];
            let mut rgba = vec![0u8; half];
            for i in 0..(w * h) as usize {
                let off = i * 4;
                let and_set = and_plane[off] != 0;
                let xor_set = xor_plane[off] != 0;
                let pixel = match (and_set, xor_set) {
                    (true, false) => [0, 0, 0, 0],
                    (false, false) => [0, 0, 0, 255],
                    (false, true) => [255, 255, 255, 255],
                    (true, true) => [224, 224, 224, 220],
                };
                rgba[off..off + 4].copy_from_slice(&pixel);
            }
            (w, h, rgba)
        } else {
            return None;
        };

        if !rgba.chunks_exact(4).any(|px| px[3] > 0) {
            return None;
        }

        let png = encode_rgba_png(width, height, &rgba);
        let hotspot_x = (info.0.xHotspot.min(width.saturating_sub(1))) as u16;
        let hotspot_y = (info.0.yHotspot.min(height.saturating_sub(1))) as u16;
        Some(CursorShapePayload {
            css: None,
            png_base64: Some(encode_base64(&png)),
            hotspot_x,
            hotspot_y,
            visible: true,
        })
    }
}

#[cfg(not(windows))]
mod imp {
    use super::CursorShapePayload;

    pub fn restore_system_cursors() {}
    pub fn install_ctrl_handler() {}

    pub struct HostCursorSync;

    impl HostCursorSync {
        pub fn activate() -> Self {
            Self
        }

        pub fn poll_change(&mut self) -> Option<CursorShapePayload> {
            None
        }
    }
}

pub use imp::{HostCursorSync, install_ctrl_handler, restore_system_cursors};

#[cfg(any(windows, test))]
fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

#[cfg(any(windows, test))]
fn adler32(data: &[u8]) -> u32 {
    const MOD_ADLER: u32 = 65521;
    let mut s1 = 1u32;
    let mut s2 = 0u32;
    for &b in data {
        s1 = (s1 + u32::from(b)) % MOD_ADLER;
        s2 = (s2 + s1) % MOD_ADLER;
    }
    (s2 << 16) | s1
}

#[cfg(any(windows, test))]
fn push_png_chunk(out: &mut Vec<u8>, chunk_type: &[u8; 4], data: &[u8]) {
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    let crc_start = out.len();
    out.extend_from_slice(chunk_type);
    out.extend_from_slice(data);
    let crc = crc32_ieee(&out[crc_start..]);
    out.extend_from_slice(&crc.to_be_bytes());
}

#[cfg(any(windows, test))]
pub(crate) fn encode_rgba_png(width: u32, height: u32, rgba: &[u8]) -> Vec<u8> {
    let row_bytes = (width as usize) * 4;
    let raw_len = (row_bytes + 1) * (height as usize);
    let mut raw = Vec::with_capacity(raw_len);
    for row in rgba.chunks_exact(row_bytes).take(height as usize) {
        raw.push(0); // Filter type 0: None
        raw.extend_from_slice(row);
    }

    // Stored DEFLATE inside a standard zlib wrapper (cursor payloads are <= 16 KB)
    let mut zlib = Vec::with_capacity(raw.len() + 32);
    zlib.extend_from_slice(&[0x78, 0x01]);
    let chunks: Vec<&[u8]> = if raw.is_empty() {
        vec![&[][..]]
    } else {
        raw.chunks(65535).collect()
    };
    for (idx, block) in chunks.iter().enumerate() {
        let is_last = u8::from(idx + 1 == chunks.len());
        let len = block.len() as u16;
        zlib.push(is_last);
        zlib.extend_from_slice(&len.to_le_bytes());
        zlib.extend_from_slice(&(!len).to_le_bytes());
        zlib.extend_from_slice(block);
    }
    zlib.extend_from_slice(&adler32(&raw).to_be_bytes());

    let mut png = Vec::with_capacity(8 + 25 + zlib.len() + 24);
    png.extend_from_slice(&[137, 80, 78, 71, 13, 10, 26, 10]);

    let mut ihdr = [0u8; 13];
    ihdr[0..4].copy_from_slice(&width.to_be_bytes());
    ihdr[4..8].copy_from_slice(&height.to_be_bytes());
    ihdr[8] = 8; // Bit depth
    ihdr[9] = 6; // Color type: RGBA
    push_png_chunk(&mut png, b"IHDR", &ihdr);
    push_png_chunk(&mut png, b"IDAT", &zlib);
    push_png_chunk(&mut png, b"IEND", &[]);
    png
}

#[cfg(any(windows, test))]
pub(crate) fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        out.push(TABLE[(b0 >> 2) as usize] as char);
        out.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(((b1 & 0x0F) << 2) | (b2 >> 6)) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(b2 & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{encode_base64, encode_rgba_png};

    #[test]
    fn encodes_valid_png_and_base64() {
        let png = encode_rgba_png(1, 1, &[255, 0, 0, 255]);
        assert_eq!(&png[..8], &[137, 80, 78, 71, 13, 10, 26, 10]);
        assert_eq!(&png[12..16], b"IHDR");
        assert!(png.windows(4).any(|w| w == b"IDAT"));
        assert_eq!(&png[png.len() - 8..png.len() - 4], b"IEND");

        let b64 = encode_base64(&[0x4D, 0x61, 0x6E]);
        assert_eq!(b64, "TWFu");
        assert_eq!(encode_base64(&[0x4D]), "TQ==");
        assert_eq!(encode_base64(&[0x4D, 0x61]), "TWE=");
    }
}
