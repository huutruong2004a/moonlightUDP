use bytes::{BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MSG_TYPE_JSON: u8 = 0x01;
pub const MSG_TYPE_CONTROL: u8 = 0x02;

pub const AGENT_UNI_VIDEO: u8 = 0x10;
pub const AGENT_UNI_AUDIO: u8 = 0x11;
pub const AGENT_DATAGRAM_INPUT: u8 = 0x21;

pub const AGENT_STREAM_TCP_HTTP: u8 = 0x30;
pub const AGENT_STREAM_TCP_HTTPS: u8 = 0x31;
pub const AGENT_STREAM_START: u8 = 0x32;

pub const MAX_AGENT_CONTROL_BYTES: usize = 128 * 1024;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct AgentHello {
    pub username: String,
    pub password: String,
    pub machine_name: String,
    pub apollo_http_port: u16,
    pub apollo_https_port: u16,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct AgentHelloResponse {
    pub ok: bool,
    pub host_id: Option<u32>,
    pub machine_id: Option<String>,
    pub error: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct AgentStartStreamRequest {
    pub session_id: u32,
    pub app_id: u32,
    pub width: u32,
    pub height: u32,
    pub fps: u32,
    pub bitrate: u32,
    pub hdr: bool,
    pub local_audio_play_mode: bool,
    pub supported_video_formats: u32,
    pub client_unique_id: String,
    pub client_private_key_pem: String,
    pub client_certificate_pem: String,
    pub server_certificate_pem: String,
    #[serde(default)]
    pub hide_host_cursor: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct AgentStreamSetup {
    pub video_codec: u32,
    pub audio_sample_rate: u32,
    pub audio_channel_count: u32,
    pub audio_streams: u32,
    pub audio_coupled_streams: u32,
    pub audio_samples_per_frame: u32,
    pub audio_mapping: [u8; 8],
    pub app_name: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct AgentStartStreamResponse {
    pub ok: bool,
    pub response: Option<AgentStreamSetup>,
    pub error: Option<String>,
}

pub fn sanitize_machine_id(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(48));
    for ch in raw.trim().chars() {
        if out.len() >= 48 {
            break;
        }
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
        } else if (ch.is_whitespace() || ch == '.') && !out.ends_with('-') && !out.is_empty() {
            out.push('-');
        }
    }
    let trimmed = out.trim_matches(['-', '_']).to_string();
    if trimmed.is_empty() {
        "pc".to_string()
    } else {
        trimmed
    }
}

pub fn encode_agent_frame(msg_type: u8, payload: &[u8]) -> Option<Vec<u8>> {
    let payload_len = u32::try_from(payload.len()).ok()?;
    let mut buf = BytesMut::with_capacity(5 + payload.len());
    buf.put_u8(msg_type);
    buf.put_u32(payload_len);
    buf.extend_from_slice(payload);
    Some(buf.to_vec())
}

pub async fn write_agent_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    msg_type: u8,
    payload: &[u8],
) -> Result<(), anyhow::Error> {
    let frame = encode_agent_frame(msg_type, payload)
        .ok_or_else(|| anyhow::anyhow!("agent frame exceeded u32 limit"))?;
    writer.write_all(&frame).await?;
    Ok(())
}

pub async fn read_agent_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_len: usize,
) -> Result<(u8, Vec<u8>), anyhow::Error> {
    let mut hdr = [0u8; 5];
    reader.read_exact(&mut hdr).await?;
    let msg_type = hdr[0];
    let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    if len > max_len {
        return Err(anyhow::anyhow!("agent frame too large: {len} > {max_len}"));
    }
    let mut payload = vec![0u8; len];
    if len > 0 {
        reader.read_exact(&mut payload).await?;
    }
    Ok((msg_type, payload))
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

/// Rewrites `<HttpsPort>...</HttpsPort>` inside an HTTP `/serverinfo` XML response
/// and recalculates the HTTP `Content-Length` header if present.
pub fn rewrite_http_serverinfo_https_port(raw_http: &[u8], new_https_port: u16) -> Vec<u8> {
    let Some(header_end) = find_subslice(raw_http, b"\r\n\r\n") else {
        return raw_http.to_vec();
    };
    let header_bytes = &raw_http[..header_end];
    let body_bytes = &raw_http[header_end + 4..];

    let Ok(body_str) = std::str::from_utf8(body_bytes) else {
        return raw_http.to_vec();
    };
    let Some(start_tag) = body_str.find("<HttpsPort>") else {
        return raw_http.to_vec();
    };
    let value_start = start_tag + "<HttpsPort>".len();
    let Some(rel_end) = body_str[value_start..].find("</HttpsPort>") else {
        return raw_http.to_vec();
    };
    let value_end = value_start + rel_end;

    let mut new_body = String::with_capacity(body_str.len() + 8);
    new_body.push_str(&body_str[..value_start]);
    new_body.push_str(&new_https_port.to_string());
    new_body.push_str(&body_str[value_end..]);

    let header_str = String::from_utf8_lossy(header_bytes);
    let mut lines: Vec<String> = Vec::new();
    for line in header_str.split("\r\n") {
        if let Some((name, _)) = line.split_once(':')
            && name.trim().eq_ignore_ascii_case("Content-Length")
        {
            lines.push(format!("Content-Length: {}", new_body.len()));
        } else {
            lines.push(line.to_string());
        }
    }

    let mut out = Vec::with_capacity(header_bytes.len() + 16 + new_body.len());
    out.extend_from_slice(lines.join("\r\n").as_bytes());
    out.extend_from_slice(b"\r\n\r\n");
    out.extend_from_slice(new_body.as_bytes());
    out
}

/// Ensures an HTTP/1.1 request closes after one response so tunneled HTTP/1.1 sockets
/// do not hang waiting for keep-alive reuse.
pub fn force_http_connection_close(raw_req: &[u8]) -> Vec<u8> {
    let Some(header_end) = find_subslice(raw_req, b"\r\n\r\n") else {
        return raw_req.to_vec();
    };
    let header_bytes = &raw_req[..header_end];
    let rest = &raw_req[header_end + 4..];

    let header_str = String::from_utf8_lossy(header_bytes);
    let mut saw_connection = false;
    let mut lines: Vec<String> = Vec::new();
    for line in header_str.split("\r\n") {
        if let Some((name, _)) = line.split_once(':')
            && name.trim().eq_ignore_ascii_case("Connection")
        {
            lines.push("Connection: close".to_string());
            saw_connection = true;
        } else {
            lines.push(line.to_string());
        }
    }
    if !saw_connection {
        lines.push("Connection: close".to_string());
    }

    let mut out = Vec::with_capacity(raw_req.len() + 24);
    out.extend_from_slice(lines.join("\r\n").as_bytes());
    out.extend_from_slice(b"\r\n\r\n");
    out.extend_from_slice(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::{
        force_http_connection_close, rewrite_http_serverinfo_https_port, sanitize_machine_id,
    };

    #[test]
    fn sanitizes_machine_ids_safely() {
        assert_eq!(sanitize_machine_id("  Ban-Cua-Toi PC  "), "Ban-Cua-Toi-PC");
        assert_eq!(sanitize_machine_id("///..."), "pc");
        assert_eq!(sanitize_machine_id("PC_01.home"), "PC_01-home");
        assert_eq!(sanitize_machine_id(&"a".repeat(80)).len(), 48);
    }

    #[test]
    fn rewrites_https_port_and_content_length_in_serverinfo() {
        let xml = "<root><Hostname>PC</Hostname><HttpsPort>47984</HttpsPort></root>";
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\ncontent-length: {}\r\n\r\n{}",
            xml.len(),
            xml
        );
        let rewritten = rewrite_http_serverinfo_https_port(resp.as_bytes(), 51234);
        let rewritten_str = String::from_utf8(rewritten).unwrap();
        assert!(rewritten_str.contains("<HttpsPort>51234</HttpsPort>"));
        let expected_xml = "<root><Hostname>PC</Hostname><HttpsPort>51234</HttpsPort></root>";
        assert!(rewritten_str.contains(&format!("Content-Length: {}", expected_xml.len())));
        assert!(rewritten_str.ends_with(expected_xml));
    }

    #[test]
    fn forces_connection_close_header() {
        let req = b"GET /serverinfo HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n";
        let out = String::from_utf8(force_http_connection_close(req)).unwrap();
        assert!(out.contains("Connection: close\r\n"));
        assert!(!out.contains("keep-alive"));

        let req2 = b"GET /serverinfo HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n";
        let out2 = String::from_utf8(force_http_connection_close(req2)).unwrap();
        assert!(out2.contains("Connection: close\r\n\r\n"));
    }
}
