pub mod compress;
pub mod delay;
pub mod encrypt;
pub mod extract_clip;
pub mod merge_clips;
pub mod ptz_move;
pub mod render_notification;
pub mod set_stream_quality;
pub mod skip;
pub mod snapshot;
pub mod start_recording;
pub mod stop_recording;
#[cfg(test)]
pub(crate) mod test_clips;
pub(crate) mod text_image;
pub mod transcode;
pub mod trigger_alarm_output;
pub mod watermark;

/// The codec of a job without a codec setting (`watermark`, `merge_clips`):
/// H.264 when a GPU encoder or Cisco's OpenH264 is there, else AV1.
pub(crate) fn default_codec() -> vms_media::reeflow_encode::EncodeCodec {
    use vms_media::reeflow_encode::{h264_available, EncodeCodec};
    if h264_available() {
        EncodeCodec::H264
    } else {
        tracing::info!("no H.264 encoder (GPU or Cisco's OpenH264), encoding AV1 instead");
        EncodeCodec::Av1
    }
}
