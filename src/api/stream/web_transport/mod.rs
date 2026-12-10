use std::{
    collections::HashMap,
    net::SocketAddr,
    pin::pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use actix_web::{
    post,
    web::{Data, Json},
};
use bytes::{BufMut, Bytes, BytesMut};
use moonlight_common::stream::{
    proto::{
        audio::stream::AudioStreamEvent,
        control::{
            packet::{ControlPacket, ControlPacketConfig, PacketDirection},
            stream::ControlStreamEvent,
        },
        video::stream::VideoStreamEvent,
    },
    tokio::{MoonlightStream, MoonlightStreamEvent},
    video::VideoFormats,
};
use serde::Deserialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    select,
    sync::{Notify, Semaphore, mpsc},
    time::{Instant, interval, timeout},
};
use tracing::{debug, info, instrument, warn};
use uuid::Uuid;
use wtransport::{
    Endpoint, Identity, RecvStream, SendStream, ServerConfig, VarInt, endpoint::IncomingSession,
};

use crate::{
    agent_proto::{
        AGENT_DATAGRAM_INPUT, AGENT_STREAM_START, AGENT_UNI_AUDIO, AGENT_UNI_VIDEO, AgentHello,
        AgentHelloResponse, AgentStartStreamRequest, AgentStartStreamResponse,
        MAX_AGENT_CONTROL_BYTES, read_agent_frame, sanitize_machine_id, write_agent_frame,
    },
    api::{
        bindings::{
            StreamPermissions, StreamStatsClientboundMessage, StreamStatsServerboundMessage,
            WebSocketClientboundMessage, WebSocketServerboundMessage, WebSocketStreamRequest,
            WebSocketStreamResponse, WebTransportTicketResponse,
        },
        stream::{
            create_control_packet_config, open_data_moonlight_stream, select_data_video_formats,
        },
    },
    app::{
        App, AppError,
        agent::{ActiveBrowserRelay, LiveAgent, spawn_agent_tcp_proxies},
        auth::UserAuth,
        host::HostId,
        storage::StorageHost,
        user::{AuthenticatedUser, UserId},
    },
    config::{Config, ConfigSsl},
};

const TICKET_TTL: Duration = Duration::from_secs(30);
const MAX_PENDING_TICKETS: usize = 256;
const MAX_PENDING_TICKETS_PER_USER: usize = 8;
const MAX_WT_SESSIONS: usize = 32;
const MAX_CONTROL_FRAME_BYTES: usize = 65_536;
const MAX_START_FRAME_BYTES: usize = 16_384;
const IDR_REQUEST_INTERVAL: Duration = Duration::from_millis(250);
const VIDEO_QUEUE_CAPACITY: usize = 12;
const AUDIO_QUEUE_CAPACITY: usize = 64;

const MSG_TYPE_JSON: u8 = 0x01;
const MSG_TYPE_CONTROL: u8 = 0x02;
const WT_VIDEO_STREAM_MAGIC: u8 = 0x10;
const WT_AUDIO_STREAM_MAGIC: u8 = 0x11;
const WT_INPUT_DATAGRAM_TAG: u8 = 0x21;

#[derive(Debug, Clone)]
struct TicketEntry {
    user_id: UserId,
    expires_at: Instant,
}

#[derive(Debug, Default)]
pub struct WebTransportTicketStore {
    tickets: Mutex<HashMap<String, TicketEntry>>,
}

impl WebTransportTicketStore {
    fn issue_at(&self, user_id: UserId, now: Instant) -> Option<String> {
        let mut guard = self.tickets.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|_, entry| entry.expires_at > now);

        while guard
            .values()
            .filter(|entry| entry.user_id == user_id)
            .count()
            >= MAX_PENDING_TICKETS_PER_USER
        {
            if let Some(oldest_user_key) = guard
                .iter()
                .filter(|(_, entry)| entry.user_id == user_id)
                .min_by_key(|(_, entry)| entry.expires_at)
                .map(|(k, _)| k.clone())
            {
                guard.remove(&oldest_user_key);
            } else {
                break;
            }
        }

        if guard.len() >= MAX_PENDING_TICKETS {
            return None;
        }

        let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        guard.insert(
            token.clone(),
            TicketEntry {
                user_id,
                expires_at: now + TICKET_TTL,
            },
        );
        Some(token)
    }

    pub fn issue(&self, user_id: UserId) -> Option<String> {
        self.issue_at(user_id, Instant::now())
    }

    pub fn consume(&self, token: &str) -> Option<UserId> {
        self.consume_at(token, Instant::now())
    }

    fn consume_at(&self, token: &str, now: Instant) -> Option<UserId> {
        let mut guard = self.tickets.lock().unwrap_or_else(|e| e.into_inner());
        let entry = guard.remove(token)?;
        if entry.expires_at <= now {
            return None;
        }
        Some(entry.user_id)
    }
}

#[derive(Clone)]
pub struct WebTransportState {
    pub enabled: bool,
    pub port: Option<u16>,
    pub host: Option<String>,
    pub tickets: Arc<WebTransportTicketStore>,
}

impl WebTransportState {
    pub fn from_config(config: &Config) -> Self {
        let enabled =
            config.webtransport.bind_address.is_some() && config.web_server.certificate.is_some();
        let port = if enabled {
            config
                .webtransport
                .public_port
                .or_else(|| config.webtransport.bind_address.map(|a| a.port()))
        } else {
            None
        };
        let host = if enabled {
            config.webtransport.public_host.clone()
        } else {
            None
        };

        Self {
            enabled,
            port,
            host,
            tickets: Arc::new(WebTransportTicketStore::default()),
        }
    }
}

#[post("/host/stream/webtransport/ticket")]
#[instrument(skip(user, wt_state), fields(user = %user.id()))]
pub async fn web_transport_ticket(
    mut user: AuthenticatedUser,
    wt_state: Data<WebTransportState>,
) -> Result<Json<WebTransportTicketResponse>, AppError> {
    let permissions = user.role().await?.permissions().await?;
    if !permissions.allow_transport_webrtc {
        return Err(AppError::Forbidden);
    }

    if !wt_state.enabled {
        return Ok(Json(WebTransportTicketResponse {
            enabled: false,
            port: None,
            host: None,
            ticket: None,
        }));
    }

    let Some(ticket) = wt_state.tickets.issue(user.id()) else {
        return Err(AppError::Forbidden);
    };
    Ok(Json(WebTransportTicketResponse {
        enabled: true,
        port: wt_state.port,
        host: wt_state.host.clone(),
        ticket: Some(ticket),
    }))
}

#[derive(Deserialize)]
struct WtStartRequest {
    ticket: String,
    request: WebSocketStreamRequest,
}

struct WtVideoFrame {
    is_idr: bool,
    packet: Bytes,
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

fn encode_wt_control_frame(msg_type: u8, payload: &[u8]) -> Option<Bytes> {
    let payload_len = u32::try_from(payload.len()).ok()?;
    let mut buf = BytesMut::with_capacity(5 + payload.len());
    buf.put_u8(msg_type);
    buf.put_u32(payload_len);
    buf.extend_from_slice(payload);
    Some(buf.freeze())
}

async fn read_wt_frame(
    recv: &mut RecvStream,
    max_len: usize,
) -> Result<(u8, Vec<u8>), anyhow::Error> {
    let mut hdr = [0u8; 5];
    recv.read_exact(&mut hdr).await?;
    let msg_type = hdr[0];
    let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    if len > max_len {
        return Err(anyhow::anyhow!(
            "webtransport frame too large: {len} > {max_len}"
        ));
    }
    let mut payload = vec![0u8; len];
    if len > 0 {
        recv.read_exact(&mut payload).await?;
    }
    Ok((msg_type, payload))
}

fn extract_host_from_authority(authority: &str) -> &str {
    if authority.starts_with('[') {
        authority
            .split(']')
            .next()
            .map(|h| h.trim_start_matches('['))
            .unwrap_or(authority)
    } else {
        authority.split(':').next().unwrap_or(authority)
    }
}

fn is_allowed_origin(
    headers: &HashMap<String, String>,
    authority: &str,
    expected_host: Option<&str>,
) -> bool {
    let Some(origin) = headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("origin"))
        .map(|(_, v)| v.as_str())
    else {
        return false;
    };

    let Some(origin_authority) = origin.strip_prefix("https://") else {
        return false;
    };
    if origin_authority.is_empty()
        || origin_authority.contains(['/', '?', '#', '@'])
        || origin_authority.chars().any(char::is_whitespace)
    {
        return false;
    }

    let origin_host = extract_host_from_authority(origin_authority);
    let req_host = extract_host_from_authority(authority);
    if origin_host.is_empty() || req_host.is_empty() {
        return false;
    }
    if let Some(expected) = expected_host
        && !req_host.eq_ignore_ascii_case(expected)
    {
        return false;
    }

    origin_host.eq_ignore_ascii_case(req_host)
}

pub async fn spawn_webtransport_server(
    app: Data<App>,
    wt_state: Data<WebTransportState>,
    bind_addr: SocketAddr,
    cert: ConfigSsl,
) -> Result<(), anyhow::Error> {
    let identity = Identity::load_pemfiles(&cert.certificate_pem, &cert.private_key_pem).await?;
    let server_config = ServerConfig::builder()
        .with_bind_address(bind_addr)
        .with_identity(identity)
        .max_idle_timeout(Some(Duration::from_secs(30)))?
        .keep_alive_interval(Some(Duration::from_secs(5)))
        .build();

    let server = Endpoint::server(server_config)?;
    let session_semaphore = Arc::new(Semaphore::new(MAX_WT_SESSIONS));
    info!("[WebTransport]: Listening on {bind_addr}");

    tokio::spawn(async move {
        loop {
            let incoming = server.accept().await;
            let Ok(permit) = session_semaphore.clone().try_acquire_owned() else {
                warn!("max concurrent webtransport sessions reached ({MAX_WT_SESSIONS}), dropping incoming");
                drop(incoming);
                continue;
            };
            let app = app.clone();
            let wt_state = wt_state.clone();
            tokio::spawn(async move {
                let _permit = permit;
                if let Err(err) = handle_incoming_session(app, wt_state, incoming).await {
                    warn!(error = %err, "webtransport session ended with error");
                }
            });
        }
    });

    Ok(())
}

async fn handle_incoming_session(
    app: Data<App>,
    wt_state: Data<WebTransportState>,
    incoming: IncomingSession,
) -> Result<(), anyhow::Error> {
    let session_req = timeout(Duration::from_secs(5), incoming).await??;
    if session_req.path() == "/agent" {
        return handle_agent_session(app, session_req).await;
    }

    if session_req.path() != "/stream"
        || !is_allowed_origin(
            session_req.headers(),
            session_req.authority(),
            wt_state.host.as_deref(),
        )
    {
        warn!(path = %session_req.path(), "rejected unauthorized webtransport session");
        session_req.forbidden().await;
        return Ok(());
    }

    let conn = session_req.accept().await?;
    let (mut ctrl_send, mut ctrl_recv) =
        timeout(Duration::from_secs(5), conn.accept_bi()).await??;

    let (msg_type, start_payload) = timeout(
        Duration::from_secs(5),
        read_wt_frame(&mut ctrl_recv, MAX_START_FRAME_BYTES),
    )
    .await??;
    if msg_type != MSG_TYPE_JSON {
        return Err(anyhow::anyhow!("unexpected initial webtransport frame type"));
    }

    let start_req: WtStartRequest = serde_json::from_slice(&start_payload)?;
    let Some(user_id) = wt_state.tickets.consume(&start_req.ticket) else {
        return Err(anyhow::anyhow!("invalid or expired webtransport ticket"));
    };

    let mut user = app.authenticated_user_for_ticket(user_id).await?;
    let permissions = user.role().await?.permissions().await?;
    if !permissions.allow_transport_webrtc {
        return Err(anyhow::anyhow!(
            "webtransport disallowed by role permissions"
        ));
    }

    let host_id = HostId(start_req.request.host_id);
    let mut host = user.host(host_id).await?;
    let snapshot = host.storage_snapshot().await?;
    if let Some(machine_id) = snapshot.address.strip_prefix("agent://") {
        let owner_id = snapshot.owner.unwrap_or(user.id());
        let Some(live_agent) = app.agent_registry().get(owner_id, machine_id).await else {
            return Err(anyhow::anyhow!("agent host is offline"));
        };
        return run_agent_browser_stream(
            &mut user,
            &permissions,
            &snapshot,
            &start_req.request,
            live_agent,
            conn,
            ctrl_send,
            ctrl_recv,
        )
        .await;
    }

    let (stream, app_title) =
        open_data_moonlight_stream(&mut user, &permissions, &start_req.request).await?;
    let audio_setup = stream.audio_setup();
    let video_setup = stream.video_setup();

    let response = WebSocketClientboundMessage::Response(WebSocketStreamResponse {
        video_codec: video_setup.format as u32,
        audio_sample_rate: audio_setup.sample_rate,
        audio_channel_count: audio_setup.channel_count,
        audio_streams: audio_setup.streams,
        audio_coupled_streams: audio_setup.coupled_streams,
        audio_samples_per_frame: audio_setup.samples_per_frame,
        audio_mapping: audio_setup.mapping,
        app_name: app_title,
    });
    let response_bytes = serde_json::to_vec(&response)?;
    if let Some(frame) = encode_wt_control_frame(MSG_TYPE_JSON, &response_bytes) {
        ctrl_send.write_all(&frame).await?;
    } else {
        return Err(anyhow::anyhow!("response control frame exceeded u32 limit"));
    }

    let control_config = create_control_packet_config();
    if let Err(err) = run_wt_loop(conn, ctrl_send, ctrl_recv, stream, control_config).await {
        debug!(error = %err, "webtransport main loop exited");
    }

    Ok(())
}

async fn handle_agent_session(
    app: Data<App>,
    session_req: wtransport::endpoint::SessionRequest,
) -> Result<(), anyhow::Error> {
    let conn = session_req.accept().await?;
    let (mut ctrl_send, mut ctrl_recv) =
        timeout(Duration::from_secs(5), conn.accept_bi()).await??;

    let (msg_type, hello_bytes) = timeout(
        Duration::from_secs(5),
        read_agent_frame(&mut ctrl_recv, MAX_AGENT_CONTROL_BYTES),
    )
    .await??;
    if msg_type != MSG_TYPE_JSON {
        return Err(anyhow::anyhow!("unexpected initial agent frame type"));
    }

    let hello: AgentHello = serde_json::from_slice(&hello_bytes)?;
    let mut user = match app
        .user_by_auth(UserAuth::UserPassword {
            username: hello.username.clone(),
            password: hello.password.clone(),
        })
        .await
    {
        Ok(u) => u,
        Err(_) => {
            warn!(
                username = %hello.username,
                machine = %hello.machine_name,
                "agent authentication failed"
            );
            let resp = AgentHelloResponse {
                ok: false,
                host_id: None,
                machine_id: None,
                error: Some("Sai ten dang nhap hoac mat khau".to_string()),
            };
            if let Ok(bytes) = serde_json::to_vec(&resp) {
                let _ = write_agent_frame(&mut ctrl_send, MSG_TYPE_JSON, &bytes).await;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            return Ok(());
        }
    };

    let machine_id = sanitize_machine_id(&hello.machine_name);
    let host_id = app
        .ensure_agent_host(
            &mut user,
            &machine_id,
            &hello.machine_name,
            hello.apollo_http_port,
        )
        .await?;

    let cancel = Arc::new(Notify::new());
    let (local_addr, local_http_port, local_https_port) =
        spawn_agent_tcp_proxies(conn.clone(), cancel.clone(), hello.apollo_https_port).await?;

    let live_agent = Arc::new(LiveAgent::new(
        user.id(),
        host_id,
        machine_id.clone(),
        local_addr.clone(),
        local_http_port,
        local_https_port,
        conn.clone(),
        cancel.clone(),
    ));

    if let Some(prev) = app.agent_registry().register(live_agent.clone()).await {
        prev.shutdown();
    }

    let resp = AgentHelloResponse {
        ok: true,
        host_id: Some(host_id.0),
        machine_id: Some(machine_id.clone()),
        error: None,
    };
    let resp_bytes = serde_json::to_vec(&resp)?;
    write_agent_frame(&mut ctrl_send, MSG_TYPE_JSON, &resp_bytes).await?;

    info!(
        user = %user.id(),
        host_id = host_id.0,
        machine_id = %machine_id,
        local_addr = %local_addr,
        local_http_port,
        local_https_port,
        "agent connected"
    );

    let uni_agent = live_agent.clone();
    let uni_conn = conn.clone();
    let uni_task = tokio::spawn(async move {
        while let Ok(mut agent_recv) = uni_conn.accept_uni().await {
            let agent = uni_agent.clone();
            tokio::spawn(async move {
                let mut magic = [0u8; 1];
                if agent_recv.read_exact(&mut magic).await.is_err() {
                    return;
                }
                match magic[0] {
                    AGENT_UNI_VIDEO => {
                        let mut hdr = [0u8; 8];
                        if agent_recv.read_exact(&mut hdr).await.is_err() {
                            return;
                        }
                        let session_id = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
                        let gop_id = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
                        let Some(relay) = agent.active_relay() else {
                            return;
                        };
                        if relay.session_id != session_id {
                            return;
                        }

                        let my_cancel = Arc::new(Notify::new());
                        relay.replace_video_cancel(my_cancel.clone());

                        let Ok(opening) = relay.browser_conn.open_uni().await else {
                            return;
                        };
                        let Ok(mut browser_send) = opening.await else {
                            return;
                        };

                        let mut out_hdr = [0u8; 5];
                        out_hdr[0] = WT_VIDEO_STREAM_MAGIC;
                        out_hdr[1..5].copy_from_slice(&gop_id.to_be_bytes());
                        if browser_send.write_all(&out_hdr).await.is_err() {
                            return;
                        }

                        select! {
                            _ = my_cancel.notified() => {
                                let _ = browser_send.reset(VarInt::from_u32(0));
                            }
                            res = tokio::io::copy(&mut agent_recv, &mut browser_send) => {
                                if res.is_ok() {
                                    let _ = browser_send.finish().await;
                                }
                            }
                        }
                    }
                    AGENT_UNI_AUDIO => {
                        let mut hdr = [0u8; 4];
                        if agent_recv.read_exact(&mut hdr).await.is_err() {
                            return;
                        }
                        let session_id = u32::from_be_bytes(hdr);
                        let Some(relay) = agent.active_relay() else {
                            return;
                        };
                        if relay.session_id != session_id {
                            return;
                        }

                        let Ok(opening) = relay.browser_conn.open_uni().await else {
                            return;
                        };
                        let Ok(mut browser_send) = opening.await else {
                            return;
                        };
                        if browser_send
                            .write_all(&[WT_AUDIO_STREAM_MAGIC])
                            .await
                            .is_err()
                        {
                            return;
                        }
                        if tokio::io::copy(&mut agent_recv, &mut browser_send)
                            .await
                            .is_ok()
                        {
                            let _ = browser_send.finish().await;
                        }
                    }
                    _ => {}
                }
            });
        }
    });

    loop {
        select! {
            _ = cancel.notified() => break,
            _ = conn.closed() => break,
            frame = read_agent_frame(&mut ctrl_recv, MAX_AGENT_CONTROL_BYTES) => {
                if frame.is_err() {
                    break;
                }
            }
        }
    }

    uni_task.abort();
    live_agent.shutdown();
    app.agent_registry().unregister_if_same(&live_agent).await;
    info!(machine_id = %live_agent.machine_id, "agent disconnected");

    Ok(())
}

async fn run_agent_browser_stream(
    user: &mut AuthenticatedUser,
    permissions: &StreamPermissions,
    snapshot: &StorageHost,
    stream_request: &WebSocketStreamRequest,
    live_agent: Arc<LiveAgent>,
    conn: wtransport::Connection,
    mut ctrl_send: SendStream,
    mut ctrl_recv: RecvStream,
) -> Result<(), anyhow::Error> {
    let Some(pair_info) = snapshot.pair_info.as_ref() else {
        return Err(AppError::HostNotPaired.into());
    };

    let mut effective_bitrate = stream_request.bitrate;
    if let Some(max_br) = permissions.maximum_bitrate_kbps
        && effective_bitrate > max_br
    {
        effective_bitrate = max_br;
    }

    let mut allowed_codecs = VideoFormats::from_bits_truncate(stream_request.supported_codecs);
    if !permissions.allow_codec_h264 {
        allowed_codecs &= !VideoFormats::MASK_H264;
    }
    if !permissions.allow_codec_h265 {
        allowed_codecs &= !VideoFormats::MASK_H265;
    }
    if !permissions.allow_codec_av1 {
        allowed_codecs &= !VideoFormats::MASK_AV1;
    }
    let selected_codecs = select_data_video_formats(
        allowed_codecs,
        VideoFormats::from_bits_truncate(stream_request.preferred_codecs),
    );
    if selected_codecs.is_empty() {
        return Err(AppError::WebRtcClientCodecNotSupported.into());
    }
    let effective_hdr = permissions.allow_hdr && stream_request.hdr;

    let mut session_id = (Uuid::new_v4().as_u128() & 0xFFFF_FFFF) as u32;
    if session_id == 0 {
        session_id = 1;
    }

    let relay = Arc::new(ActiveBrowserRelay::new(session_id, conn.clone()));
    live_agent.set_active_relay(Some(relay));

    let client_unique_id = user.host_unique_id().await?;
    let start_req = AgentStartStreamRequest {
        session_id,
        app_id: stream_request.app_id,
        width: stream_request.width,
        height: stream_request.height,
        fps: stream_request.fps,
        bitrate: effective_bitrate,
        hdr: effective_hdr,
        local_audio_play_mode: stream_request.local_audio_play_mode,
        supported_video_formats: selected_codecs.bits(),
        client_unique_id,
        client_private_key_pem: pair_info.client_private_key.to_string(),
        client_certificate_pem: pair_info.client_certificate.to_string(),
        server_certificate_pem: pair_info.server_certificate.to_string(),
        hide_host_cursor: stream_request.hide_host_cursor,
    };

    let (mut agent_send, mut agent_recv) =
        match timeout(Duration::from_secs(10), live_agent.conn.open_bi()).await {
            Ok(Ok(opening)) => match opening.await {
                Ok(pair) => pair,
                Err(err) => {
                    live_agent.set_active_relay(None);
                    return Err(err.into());
                }
            },
            Ok(Err(err)) => {
                live_agent.set_active_relay(None);
                return Err(err.into());
            }
            Err(err) => {
                live_agent.set_active_relay(None);
                return Err(err.into());
            }
        };

    if let Err(err) = async {
        agent_send.write_all(&[AGENT_STREAM_START]).await?;
        let req_bytes = serde_json::to_vec(&start_req)?;
        write_agent_frame(&mut agent_send, MSG_TYPE_JSON, &req_bytes).await?;

        let (resp_type, resp_bytes) = timeout(
            Duration::from_secs(15),
            read_agent_frame(&mut agent_recv, MAX_AGENT_CONTROL_BYTES),
        )
        .await??;
        if resp_type != MSG_TYPE_JSON {
            return Err(anyhow::anyhow!("unexpected agent stream start response type"));
        }
        let agent_resp: AgentStartStreamResponse = serde_json::from_slice(&resp_bytes)?;
        if !agent_resp.ok {
            return Err(anyhow::anyhow!(
                agent_resp
                    .error
                    .unwrap_or_else(|| "agent failed to start stream".to_string())
            ));
        }
        let setup = agent_resp
            .response
            .ok_or_else(|| anyhow::anyhow!("missing agent stream setup"))?;
        let response = WebSocketClientboundMessage::Response(WebSocketStreamResponse {
            video_codec: setup.video_codec,
            audio_sample_rate: setup.audio_sample_rate,
            audio_channel_count: setup.audio_channel_count,
            audio_streams: setup.audio_streams,
            audio_coupled_streams: setup.audio_coupled_streams,
            audio_samples_per_frame: setup.audio_samples_per_frame,
            audio_mapping: setup.audio_mapping,
            app_name: setup.app_name,
        });
        let response_bytes = serde_json::to_vec(&response)?;
        let frame = encode_wt_control_frame(MSG_TYPE_JSON, &response_bytes)
            .ok_or_else(|| anyhow::anyhow!("response control frame exceeded u32 limit"))?;
        ctrl_send.write_all(&frame).await?;
        info!(
            session_id,
            machine_id = %live_agent.machine_id,
            app_id = stream_request.app_id,
            "agent browser stream relay started"
        );
        Ok::<(), anyhow::Error>(())
    }
    .await
    {
        live_agent.set_active_relay(None);
        return Err(err);
    }

    let b2a = async {
        let _ = tokio::io::copy(&mut ctrl_recv, &mut agent_send).await;
        let _ = agent_send.finish().await;
    };
    let a2b = async {
        let _ = tokio::io::copy(&mut agent_recv, &mut ctrl_send).await;
        let _ = ctrl_send.finish().await;
    };
    let dgram_relay = async {
        while let Ok(dgram) = conn.receive_datagram().await {
            let payload = dgram.payload();
            if payload.len() > 1 && payload[0] == WT_INPUT_DATAGRAM_TAG {
                let mut out = Vec::with_capacity(5 + payload.len() - 1);
                out.push(AGENT_DATAGRAM_INPUT);
                out.extend_from_slice(&session_id.to_be_bytes());
                out.extend_from_slice(&payload[1..]);
                let _ = live_agent.conn.send_datagram(&out);
            }
        }
    };

    let reason = select! {
        _ = b2a => "browser_ctrl_eof",
        _ = a2b => "agent_ctrl_eof",
        _ = dgram_relay => "browser_dgram_closed",
    };

    info!(
        session_id,
        machine_id = %live_agent.machine_id,
        reason,
        "agent browser stream relay ended"
    );
    live_agent.set_active_relay(None);
    conn.close(VarInt::from_u32(0), b"stream closed");
    Ok(())
}

async fn run_wt_loop(
    conn: wtransport::Connection,
    mut ctrl_send: SendStream,
    mut ctrl_recv: RecvStream,
    mut stream: MoonlightStream,
    control_config: ControlPacketConfig,
) -> Result<(), anyhow::Error> {
    // Outgoing reliable control writer
    let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<Bytes>(64);
    let ctrl_writer_task = tokio::spawn(async move {
        while let Some(frame) = ctrl_rx.recv().await {
            if ctrl_send.write_all(&frame).await.is_err() {
                break;
            }
        }
    });

    // Cancel-safe reliable control reader
    let (client_ctrl_tx, mut client_ctrl_rx) = mpsc::channel::<(u8, Vec<u8>)>(64);
    let ctrl_reader_task = tokio::spawn(async move {
        while let Ok(frame) = read_wt_frame(&mut ctrl_recv, MAX_CONTROL_FRAME_BYTES).await {
            if client_ctrl_tx.send(frame).await.is_err() {
                break;
            }
        }
    });

    // Per-GOP unidirectional video writer
    let (video_tx, mut video_rx) = mpsc::channel::<WtVideoFrame>(VIDEO_QUEUE_CAPACITY);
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
                let uni = match video_conn.open_uni().await {
                    Ok(opening) => match opening.await {
                        Ok(s) => s,
                        Err(err) => {
                            debug!(error = %err, "webtransport open_uni stream init failed");
                            break;
                        }
                    },
                    Err(err) => {
                        debug!(error = %err, "webtransport open_uni failed");
                        break;
                    }
                };
                current_uni = Some(uni);
                if let Some(uni_stream) = current_uni.as_mut() {
                    let mut hdr = [0u8; 5];
                    hdr[0] = WT_VIDEO_STREAM_MAGIC;
                    hdr[1..5].copy_from_slice(&gop_id.to_be_bytes());
                    if uni_stream.write_all(&hdr).await.is_err() {
                        current_uni = None;
                        break;
                    }
                }
            }

            if let Some(uni_stream) = current_uni.as_mut() {
                if uni_stream.write_all(&vf.packet).await.is_err() {
                    current_uni = None;
                    break;
                }
            }
        }

        if let Some(mut old) = current_uni.take() {
            let _ = old.finish().await;
        }
    });

    // Reliable ordered QUIC unidirectional audio writer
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
                let Ok(mut stream) = opening.await else {
                    break;
                };
                if stream.write_all(&[WT_AUDIO_STREAM_MAGIC]).await.is_err() {
                    break;
                }
                audio_uni = Some(stream);
            }
            if let Some(stream) = audio_uni.as_mut() {
                let mut packet = BytesMut::with_capacity(2 + frame.len());
                packet.put_u16(frame_len);
                packet.extend_from_slice(&frame);
                if stream.write_all(&packet).await.is_err() {
                    audio_uni = None;
                    break;
                }
            }
        }
        if let Some(mut stream) = audio_uni.take() {
            let _ = stream.finish().await;
        }
    });

    let mut relay_stats_ticker = pin!(interval(Duration::from_secs(1)));
    let mut waiting_for_idr = false;
    let mut last_idr_request: Option<Instant> = None;

    loop {
        if !stream.is_alive() {
            break;
        }

        select! {
            result = stream.drive() => {
                let event = match result {
                    Ok(ev) => ev,
                    Err(err) => {
                        debug!(error = %err, "moonlight stream ended");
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
                        if let Err(err) = stream.send_raw(ControlPacket::RequestIdr) {
                            warn!(error = %err, "failed to request idr");
                        }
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
                            warn!("video frame exceeded u32 length cap, dropping");
                            continue;
                        };
                        match video_tx.try_send(WtVideoFrame { is_idr, packet }) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                waiting_for_idr = true;
                                let now = Instant::now();
                                if last_idr_request.is_none_or(|prev| now.duration_since(prev) >= IDR_REQUEST_INTERVAL) {
                                    last_idr_request = Some(now);
                                    let _ = stream.send_raw(ControlPacket::RequestIdr);
                                }
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                debug!("webtransport video writer task closed");
                                break;
                            }
                        }
                    }
                    MoonlightStreamEvent::Control(ControlStreamEvent::Packet(packet)) => {
                        let mut raw_buf = [0u8; ControlPacket::MAX_SIZE];
                        if let Ok(len) = packet.serialize(&control_config, &mut raw_buf)
                            && let Some(framed) = encode_wt_control_frame(MSG_TYPE_CONTROL, &raw_buf[..len])
                            && matches!(ctrl_tx.try_send(framed), Err(mpsc::error::TrySendError::Closed(_)))
                        {
                            break;
                        }
                    }
                    _ => {}
                }
            }
            dgram = conn.receive_datagram() => {
                match dgram {
                    Ok(datagram) => {
                        let payload = datagram.payload();
                        if payload.len() > 1 && payload[0] == WT_INPUT_DATAGRAM_TAG {
                            if let Some(packet) = ControlPacket::deserialize(
                                PacketDirection::ServerBound,
                                &control_config,
                                &payload[1..],
                            ) {
                                let _ = stream.send_raw(packet);
                            }
                        }
                    }
                    Err(err) => {
                        debug!(error = %err, "webtransport connection closed on datagram");
                        break;
                    }
                }
            }
            client_frame = client_ctrl_rx.recv() => {
                let Some((msg_type, payload)) = client_frame else {
                    info!("webtransport control stream closed by client");
                    break;
                };

                match msg_type {
                    MSG_TYPE_JSON => {
                        if let Ok(WebSocketServerboundMessage::Stats(StreamStatsServerboundMessage::Ping(id))) =
                            serde_json::from_slice::<WebSocketServerboundMessage>(&payload)
                        {
                            let msg = WebSocketClientboundMessage::Stats(StreamStatsClientboundMessage::Pong(id));
                            if let Ok(bytes) = serde_json::to_vec(&msg)
                                && let Some(framed) = encode_wt_control_frame(MSG_TYPE_JSON, &bytes)
                                && matches!(ctrl_tx.try_send(framed), Err(mpsc::error::TrySendError::Closed(_)))
                            {
                                break;
                            }
                        }
                    }
                    MSG_TYPE_CONTROL => {
                        if let Some(packet) = ControlPacket::deserialize(
                            PacketDirection::ServerBound,
                            &control_config,
                            &payload,
                        ) {
                            let _ = stream.send_raw(packet);
                        }
                    }
                    _ => {}
                }
            }
            _ = relay_stats_ticker.tick() => {
                let Ok(rtt) = stream.estimated_rtt() else {
                    break;
                };
                let msg = WebSocketClientboundMessage::Stats(StreamStatsClientboundMessage::RelayRtt {
                    rtt_ms: rtt.rtt.as_millis() as u32,
                    rtt_variance_ms: rtt.rtt_variance.as_millis() as u32,
                });
                if let Ok(bytes) = serde_json::to_vec(&msg)
                    && let Some(framed) = encode_wt_control_frame(MSG_TYPE_JSON, &bytes)
                    && matches!(ctrl_tx.try_send(framed), Err(mpsc::error::TrySendError::Closed(_)))
                {
                    break;
                }
            }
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
    conn.close(VarInt::from_u32(0), b"stream closed");
    ctrl_reader_task.abort();
    let _ = ctrl_writer_task.await;
    let _ = video_writer_task.await;
    let _ = audio_writer_task.await;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        MAX_PENDING_TICKETS_PER_USER, MSG_TYPE_CONTROL, TICKET_TTL, WebTransportTicketStore,
        encode_video_frame_packet, encode_wt_control_frame, is_allowed_origin,
    };
    use crate::app::user::UserId;
    use std::{collections::HashMap, time::Duration};
    use tokio::time::Instant;

    #[test]
    fn ticket_issue_and_single_use_consume() {
        let store = WebTransportTicketStore::default();
        let now = Instant::now();
        let token = store.issue_at(UserId(42), now).unwrap();
        assert_eq!(token.len(), 64);
        assert_eq!(store.consume_at(&token, now), Some(UserId(42)));
        assert_eq!(store.consume_at(&token, now), None);
    }

    #[test]
    fn ticket_expires_after_ttl() {
        let store = WebTransportTicketStore::default();
        let now = Instant::now();
        let token = store.issue_at(UserId(7), now).unwrap();
        assert_eq!(
            store.consume_at(&token, now + TICKET_TTL + Duration::from_secs(1)),
            None
        );
    }

    #[test]
    fn ticket_store_evicts_per_user_only_without_blocking_others() {
        let store = WebTransportTicketStore::default();
        let now = Instant::now();
        let victim = store.issue_at(UserId(99), now).unwrap();
        let mut attacker_tokens = Vec::new();
        for i in 0..(MAX_PENDING_TICKETS_PER_USER + 4) {
            attacker_tokens.push(
                store
                    .issue_at(UserId(1), now + Duration::from_millis(i as u64 + 1))
                    .unwrap(),
            );
        }
        assert_eq!(
            store.consume_at(&victim, now + Duration::from_secs(5)),
            Some(UserId(99))
        );
        assert_eq!(
            store.consume_at(&attacker_tokens[0], now + Duration::from_secs(5)),
            None
        );
        assert!(
            store
                .consume_at(attacker_tokens.last().unwrap(), now + Duration::from_secs(5))
                .is_some()
        );
    }

    #[test]
    fn wire_encoding_matches_expected_layout() {
        let pkt = encode_video_frame_packet(true, 0x0102_0304, &[0xAA, 0xBB]).unwrap();
        assert_eq!(&pkt[0..4], &7u32.to_be_bytes());
        assert_eq!(pkt[4], 1);
        assert_eq!(&pkt[5..9], &0x0102_0304u32.to_be_bytes());
        assert_eq!(&pkt[9..11], &[0xAA, 0xBB]);

        let ctrl = encode_wt_control_frame(MSG_TYPE_CONTROL, &[1, 2, 3]).unwrap();
        assert_eq!(ctrl[0], MSG_TYPE_CONTROL);
        assert_eq!(&ctrl[1..5], &3u32.to_be_bytes());
        assert_eq!(&ctrl[5..8], &[1, 2, 3]);
    }

    #[test]
    fn origin_validation_matches_https_host_and_rejects_spoofs() {
        let mut headers = HashMap::new();
        headers.insert(
            "Origin".to_string(),
            "https://stream.example.com:47988".to_string(),
        );
        assert!(is_allowed_origin(
            &headers,
            "stream.example.com:48003",
            Some("stream.example.com")
        ));
        assert!(!is_allowed_origin(
            &headers,
            "evil.example.com:48003",
            Some("stream.example.com")
        ));

        headers.insert(
            "Origin".to_string(),
            "https://stream.example.com@evil.example.com".to_string(),
        );
        assert!(!is_allowed_origin(
            &headers,
            "stream.example.com:48003",
            None
        ));

        headers.insert(
            "Origin".to_string(),
            "http://stream.example.com:47988".to_string(),
        );
        assert!(!is_allowed_origin(
            &headers,
            "stream.example.com:48003",
            None
        ));
    }
}
