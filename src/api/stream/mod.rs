use std::{net::IpAddr, sync::Arc};

use moonlight_common::{
    AppId, ServerVersion,
    crypto::rustcrypto::RustCryptoBackend,
    stream::{
        AesIv, AesKey, EncryptionFlags, MoonlightStreamSettings, StreamingConfig,
        audio::AudioConfig,
        control::ActiveGamepads,
        proto::{
            MoonlightStreamSetup,
            control::packet::{ControlPacketConfig, RawControlPacketType},
        },
        tokio::MoonlightStream,
        video::{ColorRange, ColorSpace, VideoCapabilities, VideoFormats},
    },
};

use crate::{
    api::bindings::{StreamPermissions, WebSocketStreamRequest},
    app::{AppError, host::HostId, user::AuthenticatedUser},
};

pub mod web_socket;
pub mod web_transport;
pub mod webrtc;

const PACKET_SIZE: u32 = 1024;
const LAN_PACKET_SIZE: u32 = 1392;

fn is_local_host_address(addr: &str) -> bool {
    let trimmed = addr.trim();
    let host = if let Some(inner) = trimmed.strip_prefix('[') {
        inner.split(']').next().unwrap_or(inner)
    } else {
        trimmed
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) => ip.is_loopback() || ip.is_private() || ip.is_link_local(),
        Ok(IpAddr::V6(ip)) => ip.is_loopback(),
        Err(_) => false,
    }
}

fn server_version() -> ServerVersion {
    ServerVersion::new(7, 0, 0, 0)
}
fn create_control_packet_config() -> ControlPacketConfig {
    let mut config =
        ControlPacketConfig::new(server_version(), true).expect("control packet config");

    config.web_state = Some(RawControlPacketType(0x7001));

    config
}

/// Intersects the role-filtered supported formats with the client's
/// preferred formats when non-empty, preserving the allowed fallback otherwise.
pub(super) fn select_data_video_formats(
    allowed_supported: VideoFormats,
    preferred: VideoFormats,
) -> VideoFormats {
    let intersected = allowed_supported & preferred;
    if !preferred.is_empty() && !intersected.is_empty() {
        intersected
    } else {
        allowed_supported
    }
}

/// Shared host/app/codec validation and stream startup for data transports (WebSocket / WebTransport).
pub(super) async fn open_data_moonlight_stream(
    user: &mut AuthenticatedUser,
    permissions: &StreamPermissions,
    stream_request: &WebSocketStreamRequest,
) -> Result<(MoonlightStream, Option<String>), AppError> {
    let host_id = HostId(stream_request.host_id);
    let mut host = user.host(host_id).await?;
    let host_address = host.address().await?;
    let is_local = is_local_host_address(&host_address);
    let host = host.use_host(user).await?;

    if !host.is_paired().await.map_err(AppError::from)? {
        return Err(AppError::HostNotPaired);
    }

    let app_id = AppId(stream_request.app_id);
    let apps = host.app_list().await?;
    let app_title = apps
        .into_iter()
        .find(|app| app.id == app_id)
        .map(|app| app.title);

    let mut settings = MoonlightStreamSettings {
        width: stream_request.width,
        height: stream_request.height,
        fps: stream_request.fps,
        fps_x100: stream_request.fps.saturating_mul(100),
        bitrate: stream_request.bitrate,
        packet_size: if is_local {
            LAN_PACKET_SIZE
        } else {
            PACKET_SIZE
        },
        encryption_flags: EncryptionFlags::AUDIO | EncryptionFlags::FOUNDATION_MICROPHONE,
        streaming_remotely: if is_local {
            StreamingConfig::Local
        } else {
            StreamingConfig::Auto
        },
        sops: true,
        hdr: stream_request.hdr,
        supported_video_formats: VideoFormats::from_bits_truncate(stream_request.supported_codecs),
        color_space: ColorSpace::Rec709,
        color_range: ColorRange::Limited,
        local_audio_play_mode: stream_request.local_audio_play_mode,
        audio_config: AudioConfig::STEREO,
        gamepads_attached: ActiveGamepads::empty(),
        gamepads_persist_after_disconnect: false,
        enable_mic: false,
    };

    apply_role_restrictions(permissions, &mut settings);
    settings.supported_video_formats = select_data_video_formats(
        settings.supported_video_formats,
        VideoFormats::from_bits_truncate(stream_request.preferred_codecs),
    );
    if settings.supported_video_formats.is_empty() {
        return Err(AppError::WebRtcClientCodecNotSupported);
    }

    let server_version = host.version().await?;
    let gfe_version = host.gfe_version().await?;
    let server_codec_mode_support = host.server_codec_mode_support().await?;
    settings.adjust_for_server(server_version, &gfe_version, server_codec_mode_support)?;

    let aes_key = AesKey::new_random(&RustCryptoBackend)?;
    let aes_iv = AesIv::new_random(&RustCryptoBackend)?;

    tracing::info!(settings = ?settings, "starting stream");

    let config = host
        .start_stream(
            app_id,
            &settings,
            aes_key,
            aes_iv,
            MoonlightStreamSetup::launch_query_parameters(),
        )
        .await?;

    tracing::info!(address = %config.address, version = ?config.version, "connecting to host");

    let stream = MoonlightStream::connect(
        config,
        settings,
        Arc::new(RustCryptoBackend),
        VideoCapabilities::default(),
    )
    .await?;

    Ok((stream, app_title))
}

/// IMPORTANT: This doesn't handle transport restrictions!
pub fn apply_role_restrictions(
    permissions: &StreamPermissions,
    settings: &mut MoonlightStreamSettings,
) {
    let StreamPermissions {
        allow_add_hosts: _,
        maximum_bitrate_kbps,
        allow_codec_h264,
        allow_codec_h265,
        allow_codec_av1,
        allow_hdr,
        allow_transport_webrtc: _,
        allow_transport_websockets: _,
    } = permissions;

    if let Some(maximum_bitrate) = maximum_bitrate_kbps
        && settings.bitrate > *maximum_bitrate
    {
        settings.bitrate = *maximum_bitrate;
    }

    let mut supported_formats = settings.supported_video_formats;
    if !allow_codec_h264 {
        supported_formats &= !VideoFormats::MASK_H264;
    }
    if !allow_codec_h265 {
        supported_formats &= !VideoFormats::MASK_H265;
    }
    if !allow_codec_av1 {
        supported_formats &= !VideoFormats::MASK_AV1;
    }
    settings.supported_video_formats = supported_formats;

    if !allow_hdr {
        settings.hdr = false;
    }
}

#[cfg(test)]
mod tests {
    use super::is_local_host_address;

    #[test]
    fn detects_local_host_addresses() {
        assert!(is_local_host_address("127.0.0.1"));
        assert!(is_local_host_address("localhost"));
        assert!(is_local_host_address("LOCALHOST"));
        assert!(is_local_host_address("192.168.1.70"));
        assert!(is_local_host_address("[::1]"));
        assert!(!is_local_host_address("203.0.113.10"));
    }
}
