use std::{collections::HashMap, future::pending, mem::swap, sync::Arc};

use bytes::{Bytes, BytesMut};
use moonlight_common::{
    crypto::rustcrypto::RustCryptoBackend,
    http::pair::PairingCryptoBackend,
    stream::{
        proto::video::frame::OwnedVideoFrame,
        video::{SunshineHdrMetadata, VideoFormat, VideoFormats, VideoSetup},
    },
    webrtc::sdp::Session,
};
use rtc::{
    media_stream::MediaStreamTrack,
    peer_connection::configuration::media_engine::{MIME_TYPE_AV1, MIME_TYPE_H264, MIME_TYPE_HEVC},
    rtcp::payload_feedbacks::{
        full_intra_request::FullIntraRequest,
        picture_loss_indication::PictureLossIndication,
        receiver_estimated_maximum_bitrate::ReceiverEstimatedMaximumBitrate,
    },
    rtp::{
        Header, Packet,
        codec::{av1::Av1Payloader, h264::H264Payloader, h265::RTP_OUTBOUND_MTU},
        extension::{HeaderExtension, playout_delay_extension::PlayoutDelayExtension},
        packetizer::Payloader,
    },
    rtp_transceiver::{
        SSRC,
        rtp_sender::{
            RTCPFeedback, RTCRtpCodec, RTCRtpCodecParameters, RTCRtpCodingParameters,
            RTCRtpEncodingParameters, RTCRtpFecParameters, RtpCodecKind,
        },
    },
};
use tokio::{
    select, spawn,
    sync::{
        Notify,
        mpsc::{self, UnboundedReceiver, unbounded_channel},
        watch,
    },
};
use tracing::{Instrument, debug, debug_span, info, warn};
use webrtc::{
    media_stream::track_local::{TrackLocal, TrackLocalEvent, static_rtp::TrackLocalStaticRTP},
    peer_connection::PeerConnection,
};

use crate::{
    api::stream::webrtc::{ext_color_space::ColorSpaceExtension, video::h265::H265Payloader},
    app::AppError,
};

mod h265;

pub enum VideoChannelEvent {
    SignalIdr,
}

enum State {
    SelectVideoFormat,
    Panic,
    Sending {
        frame_sender: mpsc::Sender<OwnedVideoFrame>,
        hdr_sender: watch::Sender<Option<SunshineHdrMetadata>>,
        idr_notify: Arc<Notify>,
        drop_reported: bool,
        event_receiver: UnboundedReceiver<TrackLocalEvent>,
    },
}

pub struct VideoChannel {
    video_formats: HashMap<VideoFormat, RTCRtpCodecParameters>,
    state: State,
}

impl VideoChannel {
    pub fn new(sdp: &Session, preferred_formats: VideoFormats) -> Result<Self, AppError> {
        let mut video_formats_mapping = get_video_formats(sdp);

        // Remove all not preferred codecs
        for format in VideoFormat::all() {
            if !format.contained_in(preferred_formats) {
                video_formats_mapping.remove(&format);
            }
        }

        debug!(formats = ?video_formats_mapping, "found video codecs");

        Ok(Self {
            video_formats: video_formats_mapping,
            state: State::SelectVideoFormat,
        })
    }

    pub fn supported_video_formats(&self) -> &HashMap<VideoFormat, RTCRtpCodecParameters> {
        &self.video_formats
    }

    pub async fn on_video_format_selected(
        &mut self,
        setup: VideoSetup,
        peer: &dyn PeerConnection,
    ) -> Result<(), AppError> {
        let mut new_state = State::Panic;
        swap(&mut new_state, &mut self.state);

        // Check video format
        let format = setup.format;
        let Some(codec) = self.video_formats.remove(&format) else {
            return Err(AppError::WebRtcClientCodecNotSupported);
        };

        // Create video track
        let mut ssrc = [0; 4];
        RustCryptoBackend.random_bytes(&mut ssrc)?;
        let ssrc = SSRC::from_ne_bytes(ssrc);

        let mut fec_ssrc = [0; 4];
        RustCryptoBackend.random_bytes(&mut fec_ssrc)?;
        let fec_ssrc = SSRC::from_ne_bytes(fec_ssrc);

        let payload_type = codec.payload_type;
        let clock_rate = codec.rtp_codec.clock_rate;

        let track = Arc::new(TrackLocalStaticRTP::new(MediaStreamTrack::new(
            "video".to_string(),
            "moonlight".to_string(),
            "video".to_string(),
            RtpCodecKind::Video,
            vec![RTCRtpEncodingParameters {
                rtp_coding_parameters: RTCRtpCodingParameters {
                    ssrc: Some(ssrc),
                    fec: Some(RTCRtpFecParameters { ssrc: fec_ssrc }),
                    ..Default::default()
                },
                codec: codec.rtp_codec.clone(),
                ..Default::default()
            }],
        )));

        peer.add_track(Arc::clone(&track) as Arc<dyn TrackLocal>)
            .await?;

        let mut payloader = if format.contained_in(VideoFormats::MASK_H264) {
            Box::new(H264Payloader::default()) as Box<dyn Payloader + Send + Sync>
        } else if format.contained_in(VideoFormats::MASK_H265) {
            Box::new(H265Payloader::default()) as Box<dyn Payloader + Send + Sync>
        } else {
            Box::new(Av1Payloader::default()) as Box<dyn Payloader + Send + Sync>
        };

        debug!(codec = ?format, webrtc_codec = ?codec, "webrtc video channel codec selected");

        let (frame_sender, mut frame_receiver) = mpsc::channel(4);
        let (hdr_sender, hdr_receiver) = watch::channel(None);
        let idr_notify = Arc::new(Notify::new());
        let (event_sender, event_receiver) = unbounded_channel();

        self.state = State::Sending {
            frame_sender,
            hdr_sender,
            idr_notify,
            drop_reported: false,
            event_receiver,
        };

        spawn({
            let track = track.clone();

            async move {
                while let Some(event) = track.poll().await {
                    if let Err(err) = event_sender.send(event) {
                        debug!(error = %err, "stopping event poller");
                        break;
                    }
                }
            }
            .instrument(debug_span!("video track event poller"))
        });

        spawn(
            async move {
                let mut sequence_number = 0u16;

                while let Some(frame) = frame_receiver.recv().await {
                    let hdr_metadata = *hdr_receiver.borrow();
                    let frame = frame.as_ref();

                    let timestamp =
                        (frame.metadata.timestamp.as_millis() * clock_rate as u128 / 1000) as u32;

                    let mut payloads = Vec::with_capacity(10);

                    // Create RTP Packets based on codec
                    match format {
                        // H264 / H265
                        VideoFormat::H264
                        | VideoFormat::H264High8_444
                        | VideoFormat::H265
                        | VideoFormat::H265Main10
                        | VideoFormat::H265Rext8_444
                        | VideoFormat::H265Rext10_444 => {
                            // Each buffer is one nalu, beginning with start code
                            for buffer in &frame.buffers {
                                // strip start code
                                let data = if buffer.data.starts_with(&[0, 0, 1]) {
                                    &buffer.data[3..]
                                } else if buffer.data.starts_with(&[0, 0, 0, 1]) {
                                    &buffer.data[4..]
                                } else {
                                    warn!(
                                        data_start = ?&buffer.data[..buffer.data.len().min(10)],
                                        "got h264 or h265 annex b data without a 3 or 4 byte start code"
                                    );
                                    buffer.data
                                };

                                let nal_payloads = payloader
                                    .payload(RTP_OUTBOUND_MTU - 12, &Bytes::copy_from_slice(data))
                                    .expect("failed to payload frame");

                                payloads.extend(nal_payloads);
                            }
                        }
                        VideoFormat::Av1Main8
                        | VideoFormat::Av1Main10
                        | VideoFormat::Av1High8_444
                        | VideoFormat::Av1High10_444 => {
                            // Put all buffers inside one array and let the payloader payload
                            let full_frame = if frame.buffers.len() == 1 {
                                // fast path
                                Bytes::copy_from_slice(frame.buffers[0].data)
                            } else {
                                let mut full_frame = BytesMut::new();

                                for buffer in &frame.buffers {
                                    full_frame.extend_from_slice(buffer.data);
                                }

                                full_frame.freeze()
                            };

                            let nal_payloads = payloader
                                .payload(RTP_OUTBOUND_MTU, &full_frame)
                                .expect("failed to payload frame");

                            payloads.extend(nal_payloads);
                        }
                    }

                    let len = payloads.len();
                    for (i, payload) in payloads.into_iter().enumerate() {
                        sequence_number = sequence_number.wrapping_add(1);

                        let is_last = i == len - 1;

                        let extensions: &[HeaderExtension] =
                            if is_last && let Some(_metadata) = &hdr_metadata {
                                // TODO: find correct hdr fields
                                let _color_space = ColorSpaceExtension::default();

                                &[
                                    HeaderExtension::PlayoutDelay(PlayoutDelayExtension {
                                        min_delay: 0,
                                        max_delay: 0,
                                    }),
                                    // HeaderExtension::Custom {
                                    //     uri: Cow::Borrowed(COLOR_SPACE_URI),
                                    //     extension: Box::new(ColorSpaceExtension {}),
                                    // },
                                ]
                            } else {
                                &[HeaderExtension::PlayoutDelay(PlayoutDelayExtension {
                                    min_delay: 0,
                                    max_delay: 0,
                                })]
                            };

                        if let Err(err) = track.write_rtp_with_extensions(
                                Packet {
                                    header: Header {
                                        version: 2,
                                        // Marker needs to mark the end of one frame
                                        marker: is_last,
                                        sequence_number,
                                        timestamp,
                                        payload_type,
                                        ssrc,
                                        ..Default::default()
                                    },
                                    payload,
                                },
                                extensions,
                            )
                            .await
                        {
                            warn!(error = %err, "failed to send video packet");
                        }
                    }
                }
            }
            .instrument(debug_span!("video frame relay")),
        );

        info!(setup = ?setup, codec = ?codec, "finished video track setup");

        Ok(())
    }

    pub fn on_frame(&mut self, frame: OwnedVideoFrame) {
        match &mut self.state {
            State::SelectVideoFormat | State::Panic => {
                panic!("VideoChannel is in an invalid state")
            }
            State::Sending {
                frame_sender,
                idr_notify,
                drop_reported,
                ..
            } => match frame_sender.try_send(frame) {
                Ok(()) => *drop_reported = false,
                Err(mpsc::error::TrySendError::Full(_)) => {
                    debug!("dropping queued video frame because webrtc sender channel is full");
                    if !*drop_reported {
                        *drop_reported = true;
                        idr_notify.notify_one();
                    }
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {}
            },
        }
    }

    pub fn set_hdr_enabled(&mut self, _enabled: bool, metadata: Option<SunshineHdrMetadata>) {
        match &mut self.state {
            State::SelectVideoFormat | State::Panic => {
                panic!("VideoChannel is in an invalid state")
            }
            State::Sending { hdr_sender, .. } => {
                let _ = hdr_sender.send(metadata);
            }
        }
    }

    pub async fn drive(&mut self) -> Result<VideoChannelEvent, AppError> {
        loop {
            let State::Sending {
                event_receiver,
                idr_notify,
                ..
            } = &mut self.state
            else {
                panic!("VideoChannel is in an invalid state");
            };

            select! {
                _ = idr_notify.notified() => {
                    return Ok(VideoChannelEvent::SignalIdr);
                }
                // This function seems cancel safe
                result = event_receiver.recv(), if !event_receiver.is_closed() => {
                    let Some(event) = result else {
                        continue;
                    };

                    if let TrackLocalEvent::OnRtcpPacket(packets) = event {
                        for packet in packets {
                            debug!(packet = %packet, "got rtcp packet");

                            let packet = packet.as_any();

                            if packet.downcast_ref::<PictureLossIndication>().is_some()
                                || packet.downcast_ref::<FullIntraRequest>().is_some()
                            {
                                debug!("got keyframe request (PLI/FIR), set need idr flag");
                                return Ok(VideoChannelEvent::SignalIdr);
                            } else if let Some(ReceiverEstimatedMaximumBitrate { .. }) =
                                packet.downcast_ref::<ReceiverEstimatedMaximumBitrate>()
                            {
                                // TODO
                            }
                        }
                    }
                },
                _ = pending::<()>() => unreachable!(),
            }
        }
    }
}

/// Scores an H.264 `sdp_fmtp_line` deterministically so High profile (`64`) and
/// higher levels (e.g. Level 4.2 `2a` / 5.0 `32`) win over Level 3.1 (`1f`) or Baseline (`42`).
fn score_h264_fmtp(sdp_fmtp_line: &str) -> (VideoFormat, u32) {
    let mut format = VideoFormat::H264;
    let mut profile_score = 50u32;
    let mut level_score = 0u32;

    for (attribute, value) in sdp_fmtp_line
        .split(';')
        .filter_map(|pair| pair.trim().split_once('='))
    {
        if attribute.trim().eq_ignore_ascii_case("profile-level-id") {
            let v = value.trim();
            if v.is_ascii() && v.len() >= 2 {
                let profile_prefix = &v[..2];
                if profile_prefix.eq_ignore_ascii_case("64") {
                    format = VideoFormat::H264;
                    profile_score = 300;
                } else if profile_prefix.eq_ignore_ascii_case("f4") {
                    format = VideoFormat::H264High8_444;
                    profile_score = 300;
                } else if profile_prefix.eq_ignore_ascii_case("4d") {
                    profile_score = 200;
                } else if profile_prefix.eq_ignore_ascii_case("42") {
                    profile_score = 100;
                } else {
                    debug!(profile_level_id = ?v, "found unknown h264 profile-level-id");
                }
            }
            if v.is_ascii()
                && v.len() >= 6
                && let Ok(level) = u8::from_str_radix(&v[v.len() - 2..], 16)
            {
                level_score = level as u32;
            }
        }
    }

    (format, profile_score * 1000 + level_score)
}

/// Scores an H.265 `sdp_fmtp_line` deterministically by `level-id` within its `profile-id`.
fn score_h265_fmtp(sdp_fmtp_line: &str) -> (VideoFormat, u32) {
    let mut format = VideoFormat::H265;
    let mut level_score = 0u32;

    for (attribute, value) in sdp_fmtp_line
        .split(';')
        .filter_map(|pair| pair.trim().split_once('='))
    {
        let key = attribute.trim();
        let val = value.trim();
        if key.eq_ignore_ascii_case("profile-id") {
            match val {
                "1" => format = VideoFormat::H265,
                "2" => format = VideoFormat::H265Main10,
                _ => debug!(profile_id = ?val, "unknown h265 profile-id"),
            }
        } else if key.eq_ignore_ascii_case("level-id")
            && let Ok(level) = val.parse::<u32>()
        {
            level_score = level;
        }
    }

    (format, level_score)
}

fn insert_if_better(
    formats: &mut HashMap<VideoFormat, RTCRtpCodecParameters>,
    best_scores: &mut HashMap<VideoFormat, (u32, u8)>,
    format: VideoFormat,
    score: u32,
    params: RTCRtpCodecParameters,
) {
    let candidate_key = (score, u8::MAX - params.payload_type);
    if best_scores
        .get(&format)
        .is_none_or(|&prev| candidate_key > prev)
    {
        best_scores.insert(format, candidate_key);
        formats.insert(format, params);
    }
}

fn get_video_formats(sdp: &Session) -> HashMap<VideoFormat, RTCRtpCodecParameters> {
    let mut formats = HashMap::default();
    let mut best_scores = HashMap::default();

    // -- Find and extract codec and sdp fmtp line
    let mut codec_and_clock_rate = HashMap::<_, (&str, _)>::default();
    let mut sdp_fmtp_lines = HashMap::<_, &str>::default();

    for media in &sdp.medias {
        for attribute in &media.attributes {
            let Some(value) = &attribute.value else {
                continue;
            };

            match attribute.attribute.as_str() {
                "rtpmap" => {
                    let Some((pt, codec, clock_rate)) = parse_rtpmap(value) else {
                        warn!(attribute = ?attribute, "failed to parse rtpmap");
                        continue;
                    };

                    codec_and_clock_rate.insert(pt, (codec, clock_rate));
                }
                "fmtp" => {
                    let Some((pt, sdp_fmtp_line)) = parse_fmtp(value) else {
                        warn!(attribute = ?attribute, "failed to parse fmtp");
                        continue;
                    };

                    sdp_fmtp_lines.insert(pt, sdp_fmtp_line);
                }
                _ => {}
            }
        }
    }

    // -- Add all recognized codecs deterministically keeping highest profile/level
    for (pt, (codec, clock_rate)) in &codec_and_clock_rate {
        let sdp_fmtp_line = sdp_fmtp_lines.get(pt).unwrap_or(&"");
        debug!(pt = *pt, codec = ?codec, clock_rate = ?clock_rate, sdp_fmtp_line = ?sdp_fmtp_line, "got codec");

        if codec.eq_ignore_ascii_case("H264") {
            if !sdp_fmtp_line
                .split(';')
                .any(|pair| pair.trim().eq_ignore_ascii_case("packetization-mode=1"))
            {
                // Single NAL mode is not supported
                continue;
            }

            let (format, score) = score_h264_fmtp(sdp_fmtp_line);
            insert_if_better(
                &mut formats,
                &mut best_scores,
                format,
                score,
                RTCRtpCodecParameters {
                    rtp_codec: RTCRtpCodec {
                        mime_type: MIME_TYPE_H264.to_string(),
                        sdp_fmtp_line: sdp_fmtp_line.to_string(),
                        clock_rate: *clock_rate,
                        rtcp_feedback: video_rtcp_feedback(),
                        ..Default::default()
                    },
                    payload_type: *pt,
                },
            );
        } else if codec.eq_ignore_ascii_case("H265") {
            let (format, score) = score_h265_fmtp(sdp_fmtp_line);
            insert_if_better(
                &mut formats,
                &mut best_scores,
                format,
                score,
                RTCRtpCodecParameters {
                    rtp_codec: RTCRtpCodec {
                        mime_type: MIME_TYPE_HEVC.to_string(),
                        sdp_fmtp_line: sdp_fmtp_line.to_string(),
                        clock_rate: *clock_rate,
                        rtcp_feedback: video_rtcp_feedback(),
                        ..Default::default()
                    },
                    payload_type: *pt,
                },
            );
        } else if codec.eq_ignore_ascii_case("AV1") {
            let mut format = VideoFormat::Av1Main8;

            for (attribute, value) in sdp_fmtp_line
                .split(';')
                .filter_map(|pair| pair.trim().split_once('='))
            {
                if attribute.trim() == "profile" {
                    match value.trim() {
                        "1" => format = VideoFormat::Av1Main8,
                        "2" => format = VideoFormat::Av1High8_444,
                        "4" => {
                            // TODO: range extensions
                        }
                        _ => debug!(profile = ?value, "unknown av1 profile"),
                    }
                }
            }

            insert_if_better(
                &mut formats,
                &mut best_scores,
                format,
                1,
                RTCRtpCodecParameters {
                    rtp_codec: RTCRtpCodec {
                        mime_type: MIME_TYPE_AV1.to_string(),
                        sdp_fmtp_line: sdp_fmtp_line.to_string(),
                        clock_rate: *clock_rate,
                        rtcp_feedback: video_rtcp_feedback(),
                        ..Default::default()
                    },
                    payload_type: *pt,
                },
            );
        }
    }

    formats
}
fn parse_rtpmap(attribute_value: &str) -> Option<(u8, &str, u32)> {
    let (pt_str, full_codec) = attribute_value.split_once(' ')?;
    let pt = pt_str.parse::<u8>().ok()?;

    // identify codec
    let (codec_str, clock_rate_str) = full_codec.split_once('/')?;

    let clock_rate = clock_rate_str.parse::<u32>().ok()?;

    Some((pt, codec_str, clock_rate))
}
fn parse_fmtp(attribute_value: &str) -> Option<(u8, &str)> {
    let (pt_str, sdp_fmtp_line) = attribute_value.split_once(' ')?;
    let pt = pt_str.parse::<u8>().ok()?;

    Some((pt, sdp_fmtp_line))
}

pub(super) fn video_rtcp_feedback() -> Vec<RTCPFeedback> {
    vec![
        RTCPFeedback {
            // negative acknowledgement
            typ: "nack".to_string(),
            parameter: "".to_string(),
        },
        RTCPFeedback {
            // picture loss indicator (idr)
            typ: "nack".to_string(),
            parameter: "pli".to_string(),
        },
        RTCPFeedback {
            // receiver estimated maximum bitrate
            typ: "goog-remb".to_string(),
            parameter: "".to_string(),
        },
    ]
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::get_video_formats;
    use moonlight_common::{stream::video::VideoFormat, webrtc::sdp::Session};

    #[test]
    fn prefers_highest_h264_high_profile_level_over_baseline_or_level31() {
        let sdp_text = "v=0\r\n\
            o=- 1 1 IN IP4 127.0.0.1\r\n\
            s=-\r\n\
            t=0 0\r\n\
            m=video 9 UDP/TLS/RTP/SAVPF 96 98 100 102\r\n\
            a=rtpmap:96 H264/90000\r\n\
            a=fmtp:96 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42001f\r\n\
            a=rtpmap:98 H264/90000\r\n\
            a=fmtp:98 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=64001f\r\n\
            a=rtpmap:100 H264/90000\r\n\
            a=fmtp:100 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=64002a\r\n\
            a=rtpmap:102 H264/90000\r\n\
            a=fmtp:102 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=4d001f\r\n";

        let session = Session::parse(sdp_text.as_bytes()).unwrap();
        let formats = get_video_formats(&session);
        let h264 = formats.get(&VideoFormat::H264).unwrap();

        assert_eq!(h264.payload_type, 100);
        assert!(h264.rtp_codec.sdp_fmtp_line.contains("profile-level-id=64002a"));
    }

    #[test]
    fn non_ascii_profile_level_id_does_not_panic() {
        let sdp_text = "v=0\r\n\
            o=- 1 1 IN IP4 127.0.0.1\r\n\
            s=-\r\n\
            t=0 0\r\n\
            m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
            a=rtpmap:96 H264/90000\r\n\
            a=fmtp:96 packetization-mode=1;profile-level-id=🦀abc\r\n";

        let session = Session::parse(sdp_text.as_bytes()).unwrap();
        let formats = get_video_formats(&session);
        assert!(formats.contains_key(&VideoFormat::H264));
    }
}
