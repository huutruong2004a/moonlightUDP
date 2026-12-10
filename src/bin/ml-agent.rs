#[path = "../agent_proto.rs"]
mod agent_proto;
#[path = "../cursor_sync.rs"]
mod cursor_sync;

use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::PathBuf,
    pin::pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use agent_proto::{
    AGENT_DATAGRAM_INPUT, AGENT_STREAM_START, AGENT_STREAM_TCP_HTTP, AGENT_STREAM_TCP_HTTPS,
    AGENT_UNI_AUDIO, AGENT_UNI_VIDEO, AgentHello, AgentHelloResponse, AgentStartStreamRequest,
    AgentStartStreamResponse, AgentStreamSetup, MAX_AGENT_CONTROL_BYTES, MSG_TYPE_CONTROL,
    MSG_TYPE_JSON, encode_agent_frame, read_agent_frame, write_agent_frame,
};
use bytes::{BufMut, Bytes, BytesMut};
use clap::Parser;
use moonlight_common::{
    AppId, ServerVersion,
    crypto::rustcrypto::RustCryptoBackend,
    high::tokio::MoonlightHost,
    http::{ClientIdentifier, ClientSecret, ServerIdentifier, client::tokio::TokioClient},
    stream::{
        AesIv, AesKey, EncryptionFlags, MoonlightStreamSettings, StreamingConfig,
        audio::AudioConfig,
        control::ActiveGamepads,
        proto::{
            MoonlightStreamSetup,
            audio::stream::AudioStreamEvent,
            control::{
                packet::{ControlPacket, ControlPacketConfig, PacketDirection},
                stream::ControlStreamEvent,
            },
            video::stream::VideoStreamEvent,
        },
        tokio::{MoonlightStream, MoonlightStreamEvent},
        video::{ColorRange, ColorSpace, VideoCapabilities, VideoFormats},
    },
};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    select,
    sync::mpsc,
    time::{Instant, interval, sleep, timeout},
};
use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;
use wtransport::{ClientConfig, Endpoint, RecvStream, SendStream, VarInt};

const PACKET_SIZE_LOCAL: u32 = 1392;
const VIDEO_QUEUE_CAPACITY: usize = 12;
const AUDIO_QUEUE_CAPACITY: usize = 64;
const IDR_REQUEST_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Parser, Debug)]
#[command(name = "ml-agent", about = "Moonlight Web Reverse QUIC Agent")]
struct Args {
    /// Path to agent JSON config file
    #[arg(long)]
    config: Option<PathBuf>,
    /// Server address or URL (e.g. https://domain:48003/agent)
    #[arg(long)]
    server: Option<String>,
    /// Web account username
    #[arg(long)]
    username: Option<String>,
    /// Web account password
    #[arg(long)]
    password: Option<String>,
    /// Display name for this PC on the web dashboard
    #[arg(long)]
    machine_name: Option<String>,
    /// Local Apollo HTTP port
    #[arg(long)]
    apollo_http_port: Option<u16>,
    /// Local Apollo HTTPS port
    #[arg(long)]
    apollo_https_port: Option<u16>,
    /// Skip TLS certificate verification (for self-signed servers only)
    #[arg(long)]
    insecure_skip_verify: bool,
    /// Detach console window on Windows and log only to file
    #[arg(long)]
    background: bool,
    /// Attempt one connection and exit instead of reconnecting forever
    #[arg(long)]
    once: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
struct AgentFileConfig {
    #[serde(default)]
    server: String,
    #[serde(default)]
    username: String,
    #[serde(default)]
    password: String,
    #[serde(default)]
    machine_name: String,
    #[serde(default)]
    apollo_http_port: Option<u16>,
    #[serde(default)]
    apollo_https_port: Option<u16>,
    #[serde(default)]
    insecure_skip_verify: Option<bool>,
}

#[derive(Debug, Clone)]
struct RuntimeConfig {
    server_url: String,
    username: String,
    password: String,
    machine_name: String,
    apollo_http_port: u16,
    apollo_https_port: u16,
    insecure_skip_verify: bool,
}

#[derive(Deserialize, Debug)]
enum AgentStatsServerbound {
    Ping(u32),
}

#[derive(Deserialize, Debug)]
enum AgentServerboundMessage {
    Stats(AgentStatsServerbound),
}

#[derive(Serialize, Debug)]
enum AgentStatsClientbound {
    Pong(u32),
    RelayRtt { rtt_ms: u32, rtt_variance_ms: u32 },
}

#[derive(Serialize, Debug)]
enum AgentClientboundMessage {
    Stats(AgentStatsClientbound),
    CursorShape(cursor_sync::CursorShapePayload),
}

struct AgentVideoFrame {
    is_idr: bool,
    packet: Bytes,
}

type ActiveInputSink = Arc<Mutex<Option<(u32, mpsc::Sender<Vec<u8>>)>>>;

fn default_app_dir() -> PathBuf {
    #[cfg(windows)]
    {
        if let Some(appdata) = std::env::var_os("APPDATA") {
            return PathBuf::from(appdata).join("MoonlightAgent");
        }
    }
    if let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")) {
        return PathBuf::from(home).join(".config").join("moonlight-agent");
    }
    PathBuf::from(".")
}

fn default_machine_name() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "My-PC".to_string())
}

fn normalize_server_url(raw: &str) -> String {
    let trimmed = raw.trim();
    let with_scheme = if trimmed.starts_with("https://") || trimmed.starts_with("http://") {
        trimmed.replacen("http://", "https://", 1)
    } else {
        format!("https://{trimmed}")
    };
    if let Some(scheme_end) = with_scheme.find("://") {
        let rest = &with_scheme[scheme_end + 3..];
        if let Some(slash) = rest.find('/') {
            let path = &rest[slash..];
            if path == "/" || path.is_empty() {
                return format!("{}agent", with_scheme.trim_end_matches('/').to_string() + "/");
            }
            return with_scheme;
        }
        return format!("{with_scheme}/agent");
    }
    with_scheme
}

fn create_control_packet_config() -> ControlPacketConfig {
    let mut config =
        ControlPacketConfig::new(ServerVersion::new(7, 0, 0, 0), true).expect("control config");
    config.web_state = Some(
        moonlight_common::stream::proto::control::packet::RawControlPacketType(0x7001),
    );
    config
}

fn encode_video_frame_packet(is_idr: bool, timestamp_us: u32, raw: &[u8]) -> Option<Bytes> {
    let payload_len = u32::try_from(5usize.checked_add(raw.len())?).ok()?;
    let mut buf = BytesMut::with_capacity(4 + 5 + raw.len());
    buf.put_u32(payload_len);
    buf.put_u8(u8::from(is_idr));
    buf.put_u32(timestamp_us);
    buf.extend_from_slice(raw);
    Some(buf.freeze())
}

fn load_runtime_config(args: &Args) -> Result<RuntimeConfig, anyhow::Error> {
    let app_dir = default_app_dir();
    let config_path = args
        .config
        .clone()
        .unwrap_or_else(|| app_dir.join("agent.json"));

    let file_cfg = match fs::read_to_string(&config_path) {
        Ok(raw) => {
            let clean = raw.trim_start_matches('\u{feff}');
            serde_json::from_str::<AgentFileConfig>(clean)?
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => AgentFileConfig::default(),
        Err(err) => return Err(err.into()),
    };

    let server_raw = args
        .server
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(file_cfg.server);
    let username = args
        .username
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(file_cfg.username);
    let password = args
        .password
        .clone()
        .unwrap_or(file_cfg.password);
    let machine_name = args
        .machine_name
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| (!file_cfg.machine_name.trim().is_empty()).then_some(file_cfg.machine_name))
        .unwrap_or_else(default_machine_name);

    if server_raw.trim().is_empty() {
        return Err(anyhow::anyhow!(
            "Chua cau hinh server (thieu --server hoac 'server' trong {})",
            config_path.display()
        ));
    }
    if username.trim().is_empty() || password.is_empty() {
        return Err(anyhow::anyhow!(
            "Thieu username hoac password trong {} hoac tham so CLI",
            config_path.display()
        ));
    }

    Ok(RuntimeConfig {
        server_url: normalize_server_url(&server_raw),
        username,
        password,
        machine_name,
        apollo_http_port: args
            .apollo_http_port
            .or(file_cfg.apollo_http_port)
            .unwrap_or(47989),
        apollo_https_port: args
            .apollo_https_port
            .or(file_cfg.apollo_https_port)
            .unwrap_or(47984),
        insecure_skip_verify: args.insecure_skip_verify
            || file_cfg.insecure_skip_verify.unwrap_or(false),
    })
}

async fn handle_tcp_tunnel(
    mut quic_send: SendStream,
    mut quic_recv: RecvStream,
    target_port: u16,
    close_on_either_eof: bool,
) -> Result<(), anyhow::Error> {
    let tcp = TcpStream::connect(("127.0.0.1", target_port)).await?;
    let (mut tcp_read, mut tcp_write) = tcp.into_split();

    let to_apollo = async {
        let mut buf = [0u8; 16 * 1024];
        loop {
            let Some(n) = quic_recv.read(&mut buf).await? else {
                let _ = tcp_write.shutdown().await;
                break;
            };
            if n == 0 {
                let _ = tcp_write.shutdown().await;
                break;
            }
            tcp_write.write_all(&buf[..n]).await?;
        }
        Ok::<(), anyhow::Error>(())
    };

    let from_apollo = async {
        let mut buf = [0u8; 16 * 1024];
        loop {
            let n = tcp_read.read(&mut buf).await?;
            if n == 0 {
                let _ = quic_send.finish().await;
                break;
            }
            quic_send.write_all(&buf[..n]).await?;
        }
        Ok::<(), anyhow::Error>(())
    };

    if close_on_either_eof {
        select! {
            _ = to_apollo => {}
            _ = from_apollo => {}
        }
    } else {
        let _ = tokio::join!(to_apollo, from_apollo);
    }
    Ok(())
}

async fn start_local_apollo_stream(
    apollo_http_port: u16,
    req: &AgentStartStreamRequest,
) -> Result<(MoonlightStream, Option<String>), anyhow::Error> {
    let host = MoonlightHost::<TokioClient>::new(
        "127.0.0.1".to_string(),
        apollo_http_port,
        Some(req.client_unique_id.clone()),
    )?;

    let client_cert = pem::parse(&req.client_certificate_pem)?;
    let client_key = pem::parse(&req.client_private_key_pem)?;
    let server_cert = pem::parse(&req.server_certificate_pem)?;
    host.set_identity(
        ClientIdentifier::from_pem(client_cert),
        ClientSecret::from_pem(client_key),
        ServerIdentifier::from_pem(server_cert),
    )
    .await?;

    let app_id = AppId(req.app_id);
    let apps = host.app_list().await?;
    let app_title = apps
        .into_iter()
        .find(|app| app.id == app_id)
        .map(|app| app.title);

    let mut settings = MoonlightStreamSettings {
        width: req.width,
        height: req.height,
        fps: req.fps,
        fps_x100: req.fps.saturating_mul(100),
        bitrate: req.bitrate,
        packet_size: PACKET_SIZE_LOCAL,
        encryption_flags: EncryptionFlags::AUDIO | EncryptionFlags::FOUNDATION_MICROPHONE,
        streaming_remotely: StreamingConfig::Local,
        sops: true,
        hdr: req.hdr,
        supported_video_formats: VideoFormats::from_bits_truncate(req.supported_video_formats),
        color_space: ColorSpace::Rec709,
        color_range: ColorRange::Limited,
        local_audio_play_mode: req.local_audio_play_mode,
        audio_config: AudioConfig::STEREO,
        gamepads_attached: ActiveGamepads::empty(),
        gamepads_persist_after_disconnect: false,
        enable_mic: false,
    };

    let server_version = host.version().await?;
    let gfe_version = host.gfe_version().await?;
    let server_codec_mode_support = host.server_codec_mode_support().await?;
    settings.adjust_for_server(server_version, &gfe_version, server_codec_mode_support)?;

    let aes_key = AesKey::new_random(&RustCryptoBackend)?;
    let aes_iv = AesIv::new_random(&RustCryptoBackend)?;
    let config = host
        .start_stream(
            app_id,
            &settings,
            aes_key,
            aes_iv,
            MoonlightStreamSetup::launch_query_parameters(),
        )
        .await?;

    let stream = MoonlightStream::connect(
        config,
        settings,
        Arc::new(RustCryptoBackend),
        VideoCapabilities::default(),
    )
    .await?;

    Ok((stream, app_title))
}

async fn handle_stream_session(
    conn: wtransport::Connection,
    mut agent_send: SendStream,
    mut agent_recv: RecvStream,
    apollo_http_port: u16,
    active_input: ActiveInputSink,
) -> Result<(), anyhow::Error> {
    let (msg_type, req_bytes) = timeout(
        Duration::from_secs(10),
        read_agent_frame(&mut agent_recv, MAX_AGENT_CONTROL_BYTES),
    )
    .await??;
    if msg_type != MSG_TYPE_JSON {
        return Err(anyhow::anyhow!("unexpected stream start frame type"));
    }
    let req: AgentStartStreamRequest = serde_json::from_slice(&req_bytes)?;
    let session_id = req.session_id;

    let mut stream = match start_local_apollo_stream(apollo_http_port, &req).await {
        Ok((stream, app_name)) => {
            let audio_setup = stream.audio_setup();
            let video_setup = stream.video_setup();
            let resp = AgentStartStreamResponse {
                ok: true,
                response: Some(AgentStreamSetup {
                    video_codec: video_setup.format as u32,
                    audio_sample_rate: audio_setup.sample_rate,
                    audio_channel_count: audio_setup.channel_count,
                    audio_streams: audio_setup.streams,
                    audio_coupled_streams: audio_setup.coupled_streams,
                    audio_samples_per_frame: audio_setup.samples_per_frame,
                    audio_mapping: audio_setup.mapping,
                    app_name,
                }),
                error: None,
            };
            let bytes = serde_json::to_vec(&resp)?;
            write_agent_frame(&mut agent_send, MSG_TYPE_JSON, &bytes).await?;
            stream
        }
        Err(err) => {
            let resp = AgentStartStreamResponse {
                ok: false,
                response: None,
                error: Some(err.to_string()),
            };
            if let Ok(bytes) = serde_json::to_vec(&resp) {
                let _ = write_agent_frame(&mut agent_send, MSG_TYPE_JSON, &bytes).await;
            }
            return Err(err);
        }
    };

    let control_config = create_control_packet_config();
    let (input_tx, mut input_rx) = mpsc::channel::<Vec<u8>>(256);
    {
        let mut guard = active_input.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some((session_id, input_tx));
    }

    let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<Bytes>(64);
    let ctrl_writer_task = tokio::spawn(async move {
        while let Some(frame) = ctrl_rx.recv().await {
            if agent_send.write_all(&frame).await.is_err() {
                break;
            }
        }
    });

    let (client_ctrl_tx, mut client_ctrl_rx) = mpsc::channel::<(u8, Vec<u8>)>(64);
    let ctrl_reader_task = tokio::spawn(async move {
        while let Ok(frame) = read_agent_frame(&mut agent_recv, MAX_AGENT_CONTROL_BYTES).await {
            if client_ctrl_tx.send(frame).await.is_err() {
                break;
            }
        }
    });

    let (video_tx, mut video_rx) = mpsc::channel::<AgentVideoFrame>(VIDEO_QUEUE_CAPACITY);
    let video_conn = conn.clone();
    let video_writer_task = tokio::spawn(async move {
        let mut current_uni: Option<SendStream> = None;
        let mut gop_id: u32 = 0;

        while let Some(vf) = video_rx.recv().await {
            if vf.is_idr {
                if let Some(mut old) = current_uni.take() {
                    let _ = old.reset(VarInt::from_u32(0));
                }
                gop_id = gop_id.wrapping_add(1);
                let Ok(opening) = video_conn.open_uni().await else {
                    break;
                };
                let Ok(mut uni) = opening.await else {
                    break;
                };
                let mut hdr = [0u8; 9];
                hdr[0] = AGENT_UNI_VIDEO;
                hdr[1..5].copy_from_slice(&session_id.to_be_bytes());
                hdr[5..9].copy_from_slice(&gop_id.to_be_bytes());
                if uni.write_all(&hdr).await.is_err() {
                    break;
                }
                current_uni = Some(uni);
            }
            if let Some(uni_stream) = current_uni.as_mut()
                && uni_stream.write_all(&vf.packet).await.is_err()
            {
                current_uni = None;
                break;
            }
        }

        if let Some(mut old) = current_uni.take() {
            let _ = old.finish().await;
        }
    });

    let (audio_tx, mut audio_rx) = mpsc::channel::<Bytes>(AUDIO_QUEUE_CAPACITY);
    let audio_conn = conn.clone();
    let audio_writer_task = tokio::spawn(async move {
        let mut audio_uni: Option<SendStream> = None;
        while let Some(frame) = audio_rx.recv().await {
            let Ok(frame_len) = u16::try_from(frame.len()) else {
                continue;
            };
            if frame_len == 0 {
                continue;
            }
            if audio_uni.is_none() {
                let Ok(opening) = audio_conn.open_uni().await else {
                    break;
                };
                let Ok(mut uni) = opening.await else {
                    break;
                };
                let mut hdr = [0u8; 5];
                hdr[0] = AGENT_UNI_AUDIO;
                hdr[1..5].copy_from_slice(&session_id.to_be_bytes());
                if uni.write_all(&hdr).await.is_err() {
                    break;
                }
                audio_uni = Some(uni);
            }
            if let Some(uni) = audio_uni.as_mut() {
                let mut pkt = BytesMut::with_capacity(2 + frame.len());
                pkt.put_u16(frame_len);
                pkt.extend_from_slice(&frame);
                if uni.write_all(&pkt).await.is_err() {
                    audio_uni = None;
                    break;
                }
            }
        }
        if let Some(mut uni) = audio_uni.take() {
            let _ = uni.finish().await;
        }
    });

    let mut relay_stats_ticker = pin!(interval(Duration::from_secs(1)));
    let mut cursor_sync = req
        .hide_host_cursor
        .then(cursor_sync::HostCursorSync::activate);
    let mut cursor_ticker = pin!(interval(Duration::from_millis(33)));
    cursor_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut waiting_for_idr = false;
    let mut last_idr_request: Option<Instant> = None;

    info!(
        session_id,
        width = req.width,
        height = req.height,
        fps = req.fps,
        bitrate = req.bitrate,
        hide_host_cursor = req.hide_host_cursor,
        "agent stream started"
    );

    loop {
        if !stream.is_alive() {
            break;
        }

        select! {
            result = stream.drive() => {
                let event = match result {
                    Ok(ev) => ev,
                    Err(err) => {
                        debug!(error = %err, "apollo stream ended");
                        break;
                    }
                };
                match event {
                    MoonlightStreamEvent::Audio(AudioStreamEvent::OnFrame(frame)) => {
                        if !frame.buffer.is_empty() {
                            let _ = audio_tx.try_send(Bytes::copy_from_slice(&frame.buffer));
                        }
                    }
                    MoonlightStreamEvent::Video(VideoStreamEvent::SignalIdr) => {
                        let _ = stream.send_raw(ControlPacket::RequestIdr);
                    }
                    MoonlightStreamEvent::Video(VideoStreamEvent::OnFrame(frame)) => {
                        let is_idr = frame.metadata().frame_type.serialize() == 2;
                        if waiting_for_idr {
                            if !is_idr {
                                continue;
                            }
                            waiting_for_idr = false;
                        }
                        let ts_us = frame.metadata().timestamp.as_micros() as u32;
                        let Some(packet) = encode_video_frame_packet(is_idr, ts_us, frame.raw()) else {
                            continue;
                        };
                        match video_tx.try_send(AgentVideoFrame { is_idr, packet }) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                waiting_for_idr = true;
                                let now = Instant::now();
                                if last_idr_request.is_none_or(|prev| now.duration_since(prev) >= IDR_REQUEST_INTERVAL) {
                                    last_idr_request = Some(now);
                                    let _ = stream.send_raw(ControlPacket::RequestIdr);
                                }
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => break,
                        }
                    }
                    MoonlightStreamEvent::Control(ControlStreamEvent::Packet(packet)) => {
                        let mut raw_buf = [0u8; ControlPacket::MAX_SIZE];
                        if let Ok(len) = packet.serialize(&control_config, &mut raw_buf)
                            && let Some(framed) = encode_agent_frame(MSG_TYPE_CONTROL, &raw_buf[..len])
                            && matches!(ctrl_tx.try_send(framed.into()), Err(mpsc::error::TrySendError::Closed(_)))
                        {
                            break;
                        }
                    }
                    _ => {}
                }
            }
            maybe_input = input_rx.recv() => {
                let Some(raw) = maybe_input else { break; };
                if let Some(packet) = ControlPacket::deserialize(PacketDirection::ServerBound, &control_config, &raw) {
                    let _ = stream.send_raw(packet);
                }
            }
            client_frame = client_ctrl_rx.recv() => {
                let Some((msg_type, payload)) = client_frame else {
                    break;
                };
                match msg_type {
                    MSG_TYPE_JSON => {
                        if let Ok(AgentServerboundMessage::Stats(AgentStatsServerbound::Ping(id))) =
                            serde_json::from_slice::<AgentServerboundMessage>(&payload)
                        {
                            let msg = AgentClientboundMessage::Stats(AgentStatsClientbound::Pong(id));
                            if let Ok(bytes) = serde_json::to_vec(&msg)
                                && let Some(framed) = encode_agent_frame(MSG_TYPE_JSON, &bytes)
                                && matches!(ctrl_tx.try_send(framed.into()), Err(mpsc::error::TrySendError::Closed(_)))
                            {
                                break;
                            }
                        }
                    }
                    MSG_TYPE_CONTROL => {
                        if let Some(packet) = ControlPacket::deserialize(PacketDirection::ServerBound, &control_config, &payload) {
                            let _ = stream.send_raw(packet);
                        }
                    }
                    _ => {}
                }
            }
            _ = cursor_ticker.tick(), if cursor_sync.is_some() => {
                if let Some(sync) = cursor_sync.as_mut()
                    && let Some(shape) = sync.poll_change()
                {
                    let msg = AgentClientboundMessage::CursorShape(shape);
                    if let Ok(bytes) = serde_json::to_vec(&msg)
                        && let Some(framed) = encode_agent_frame(MSG_TYPE_JSON, &bytes)
                        && matches!(ctrl_tx.try_send(framed.into()), Err(mpsc::error::TrySendError::Closed(_)))
                    {
                        break;
                    }
                }
            }
            _ = relay_stats_ticker.tick() => {
                let Ok(rtt) = stream.estimated_rtt() else {
                    break;
                };
                let msg = AgentClientboundMessage::Stats(AgentStatsClientbound::RelayRtt {
                    rtt_ms: rtt.rtt.as_millis() as u32,
                    rtt_variance_ms: rtt.rtt_variance.as_millis() as u32,
                });
                if let Ok(bytes) = serde_json::to_vec(&msg)
                    && let Some(framed) = encode_agent_frame(MSG_TYPE_JSON, &bytes)
                    && matches!(ctrl_tx.try_send(framed.into()), Err(mpsc::error::TrySendError::Closed(_)))
                {
                    break;
                }
            }
        }
    }

    drop(cursor_sync);

    {
        let mut guard = active_input.lock().unwrap_or_else(|e| e.into_inner());
        if guard.as_ref().is_some_and(|(sid, _)| *sid == session_id) {
            *guard = None;
        }
    }

    let _ = stream.disconnect();
    let _ = timeout(Duration::from_millis(150), async {
        while stream.is_alive() {
            if stream.drive().await.is_err() {
                break;
            }
        }
    })
    .await;

    drop(video_tx);
    drop(audio_tx);
    drop(ctrl_tx);
    ctrl_reader_task.abort();
    let _ = ctrl_writer_task.await;
    let _ = video_writer_task.await;
    let _ = audio_writer_task.await;

    info!(session_id, "agent stream closed");
    Ok(())
}

async fn run_connection_once(cfg: &RuntimeConfig) -> Result<bool, anyhow::Error> {
    let builder = ClientConfig::builder().with_bind_default();
    let builder = if cfg.insecure_skip_verify {
        builder.with_no_cert_validation()
    } else {
        builder.with_native_certs()
    };
    let client_config = builder
        .keep_alive_interval(Some(Duration::from_secs(5)))
        .max_idle_timeout(Some(Duration::from_secs(30)))?
        .build();

    let endpoint = Endpoint::client(client_config)?;
    let conn = endpoint.connect(&cfg.server_url).await?;

    let (mut ctrl_send, mut ctrl_recv) = conn.open_bi().await?.await?;
    let hello = AgentHello {
        username: cfg.username.clone(),
        password: cfg.password.clone(),
        machine_name: cfg.machine_name.clone(),
        apollo_http_port: cfg.apollo_http_port,
        apollo_https_port: cfg.apollo_https_port,
    };
    let hello_bytes = serde_json::to_vec(&hello)?;
    write_agent_frame(&mut ctrl_send, MSG_TYPE_JSON, &hello_bytes).await?;

    let (msg_type, resp_bytes) = timeout(
        Duration::from_secs(10),
        read_agent_frame(&mut ctrl_recv, MAX_AGENT_CONTROL_BYTES),
    )
    .await??;
    if msg_type != MSG_TYPE_JSON {
        return Err(anyhow::anyhow!("unexpected hello response frame type"));
    }

    let hello_resp: AgentHelloResponse = serde_json::from_slice(&resp_bytes)?;
    if !hello_resp.ok {
        let err_msg = hello_resp
            .error
            .unwrap_or_else(|| "authentication rejected".to_string());
        error!("Dang nhap server that bai: {err_msg}");
        return Ok(false);
    }

    info!(
        host_id = ?hello_resp.host_id,
        machine_id = ?hello_resp.machine_id,
        server = %cfg.server_url,
        "Da ket noi toi server thanh cong! San sang nhan ket noi."
    );

    let active_input: ActiveInputSink = Arc::new(Mutex::new(None));
    let dgram_conn = conn.clone();
    let dgram_input = active_input.clone();
    let dgram_task = tokio::spawn(async move {
        while let Ok(dgram) = dgram_conn.receive_datagram().await {
            let payload = dgram.payload();
            if payload.len() > 5 && payload[0] == AGENT_DATAGRAM_INPUT {
                let sid = u32::from_be_bytes([payload[1], payload[2], payload[3], payload[4]]);
                let tx_opt = {
                    let guard = dgram_input.lock().unwrap_or_else(|e| e.into_inner());
                    guard
                        .as_ref()
                        .and_then(|(active_sid, tx)| (*active_sid == sid).then(|| tx.clone()))
                };
                if let Some(tx) = tx_opt {
                    let _ = tx.try_send(payload[5..].to_vec());
                }
            }
        }
    });

    loop {
        select! {
            _ = conn.closed() => break,
            ctrl_frame = read_agent_frame(&mut ctrl_recv, MAX_AGENT_CONTROL_BYTES) => {
                if ctrl_frame.is_err() {
                    break;
                }
            }
            accepted = conn.accept_bi() => {
                let Ok((send, mut recv)) = accepted else {
                    break;
                };
                let conn_clone = conn.clone();
                let http_port = cfg.apollo_http_port;
                let https_port = cfg.apollo_https_port;
                let sink_clone = active_input.clone();
                tokio::spawn(async move {
                    let mut tag = [0u8; 1];
                    if recv.read_exact(&mut tag).await.is_err() {
                        return;
                    }
                    match tag[0] {
                        AGENT_STREAM_TCP_HTTP => {
                            let _ = handle_tcp_tunnel(send, recv, http_port, false).await;
                        }
                        AGENT_STREAM_TCP_HTTPS => {
                            let _ = handle_tcp_tunnel(send, recv, https_port, true).await;
                        }
                        AGENT_STREAM_START => {
                            if let Err(err) = handle_stream_session(conn_clone, send, recv, http_port, sink_clone).await {
                                warn!(error = %err, "agent stream session ended with error");
                            }
                        }
                        _ => {}
                    }
                });
            }
        }
    }

    dgram_task.abort();
    conn.close(VarInt::from_u32(0), b"agent shutdown");
    Ok(true)
}

#[cfg(windows)]
fn detach_console_if_needed(background: bool) {
    if background {
        unsafe {
            windows_sys::Win32::System::Console::FreeConsole();
        }
    }
}

#[cfg(not(windows))]
fn detach_console_if_needed(_background: bool) {}

fn init_logging(background: bool) {
    let log_dir = default_app_dir();
    let _ = fs::create_dir_all(&log_dir);
    let log_path = log_dir.join("agent.log");

    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
        .ok();

    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    if let Some(f) = file {
        if background {
            let shared = Arc::new(Mutex::new(f));
            let _ = tracing_subscriber::fmt()
                .with_env_filter(env_filter)
                .with_ansi(false)
                .with_writer(move || SharedLogWriter(shared.clone()))
                .try_init();
            return;
        }
    }
    let _ = tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .with_ansi(!background)
        .try_init();
}

struct SharedLogWriter(Arc<Mutex<std::fs::File>>);

impl Write for SharedLogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut guard = self.0.lock().unwrap_or_else(|e| e.into_inner());
        guard.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let mut guard = self.0.lock().unwrap_or_else(|e| e.into_inner());
        guard.flush()
    }
}

fn main() {
    let args = Args::parse();
    detach_console_if_needed(args.background);
    init_logging(args.background);
    cursor_sync::restore_system_cursors();
    cursor_sync::install_ctrl_handler();

    let cfg = match load_runtime_config(&args) {
        Ok(c) => c,
        Err(err) => {
            error!("{err}");
            std::process::exit(1);
        }
    };

    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("failed to install ring crypto provider");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");

    rt.block_on(async move {
        let backoffs = [1u64, 2, 5, 15];
        let mut attempt = 0usize;

        loop {
            info!(server = %cfg.server_url, machine = %cfg.machine_name, "Dang ket noi toi server...");
            match run_connection_once(&cfg).await {
                Ok(true) => {
                    attempt = 0;
                    if args.once {
                        break;
                    }
                    warn!("Mat ket noi toi server, dang thu ket noi lai...");
                }
                Ok(false) => {
                    if args.once {
                        std::process::exit(2);
                    }
                    attempt = (attempt + 1).min(backoffs.len() - 1);
                }
                Err(err) => {
                    warn!(error = %err, "Loi ket noi server");
                    if args.once {
                        std::process::exit(3);
                    }
                }
            }

            let delay_secs = backoffs[attempt];
            attempt = (attempt + 1).min(backoffs.len() - 1);
            sleep(Duration::from_secs(delay_secs)).await;
        }
    });
}
