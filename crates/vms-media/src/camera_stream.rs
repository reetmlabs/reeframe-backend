use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use gstreamer::prelude::*;
use tokio::sync::mpsc;
use uuid::Uuid;
use vms_core::{RecordingChunkEvent, VmsError};

// -- Supported codecs --

pub(crate) struct CodecElements {
    pub(crate) depay_factory: &'static str,
    pub(crate) parse_factory: &'static str,
    /// Mime type for [`byte_stream_au_caps`]; `None` where no such
    /// distinction exists (e.g. JPEG).
    pub(crate) parse_caps_mime: Option<&'static str>,
}

pub(crate) fn codec_for(encoding_name: &str) -> Option<CodecElements> {
    match encoding_name.to_uppercase().as_str() {
        "H264" => Some(CodecElements {
            depay_factory: "rtph264depay",
            parse_factory: "h264parse",
            parse_caps_mime: Some("video/x-h264"),
        }),
        "H265" | "HEVC" => Some(CodecElements {
            depay_factory: "rtph265depay",
            parse_factory: "h265parse",
            parse_caps_mime: Some("video/x-h265"),
        }),
        // Motion JPEG, RTP encoding name per RFC 2435
        "JPEG" => Some(CodecElements {
            depay_factory: "rtpjpegdepay",
            parse_factory: "jpegparse",
            parse_caps_mime: None,
        }),
        // AV1, RTP encoding name per RFC 9671
        "AV1" => Some(CodecElements {
            depay_factory: "rtpav1depay",
            parse_factory: "av1parse",
            parse_caps_mime: None,
        }),
        _ => None,
    }
}

/// Forces inline, repeated SPS/PPS and one access unit per buffer. Left
/// unconstrained, a parser can negotiate `avc`, which carries config data
/// out-of-band and breaks re-muxing the buffers on their own later.
fn byte_stream_au_caps(mime: &str) -> gstreamer::Caps {
    gstreamer::Caps::builder(mime)
        .field("stream-format", "byte-stream")
        .field("alignment", "au")
        .build()
}

/// Repeats SPS/PPS before every keyframe, if the parser supports it.
fn set_config_interval_if_supported(parse: &gstreamer::Element) {
    if parse.has_property("config-interval") {
        parse.set_property("config-interval", -1);
    }
}

// -- Camera stream builder --

/// State shared by the codec-detection `pad-added` handler, the recording
/// branch's `format-location-full` naming callback (see
/// [`attach_recording_branch`]) and the reconnect monitor.
///
/// They must agree on the session's filename timestamp prefix, and the naming
/// callback also needs the codec the pad-added handler last detected from the
/// SDP. Populated as soon as the live pipeline connects, whether or not
/// recording is attached.
pub(crate) struct ChunkNaming {
    session_ts: Mutex<String>,
    codec: Mutex<Option<String>>,
    /// Path of the fragment currently open, if any, set by
    /// `format-location-full`. Lets a graceful drain (see
    /// `watch_current_close`) wait for this exact fragment instead of any
    /// fragment that happens to close at the same time.
    current_path: Mutex<Option<String>>,
    /// Registered by a graceful drain, fired by `handle_fragment_closed`
    /// once `current_path`'s fragment closes.
    close_ack: Mutex<Option<(String, std::sync::mpsc::SyncSender<()>)>>,
    /// Serializes attaching, rebuilding and detaching the recording branch.
    /// The API, recording-intent resume and reconnect monitor can all reach
    /// it at once, and its elements have fixed names.
    recording_branch: Mutex<()>,
    /// Set while a detached recording branch finalizes its file. The EOS
    /// pushed into it can be the pipeline's last sink going EOS, which the
    /// bus reports as the whole pipeline ending; the monitor must not treat
    /// that as the camera dropping.
    finalizing_recording: std::sync::atomic::AtomicBool,
}

impl ChunkNaming {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            session_ts: Mutex::new(session_timestamp()),
            codec: Mutex::new(None),
            current_path: Mutex::new(None),
            close_ack: Mutex::new(None),
            recording_branch: Mutex::new(()),
            finalizing_recording: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Called by the reconnect monitor so chunks opened after a reconnect
    /// get a new filename prefix. The fragment index restarts at 0, which
    /// would otherwise collide with the previous session's chunk 0 on disk.
    pub(crate) fn refresh_session(&self) {
        *self.session_ts.lock().unwrap() = session_timestamp();
    }

    /// Register interest in the open fragment's close, so a graceful
    /// stop/reconnect can wait for it before tearing the branch down. `None`
    /// if no fragment is open.
    fn watch_current_close(&self) -> Option<std::sync::mpsc::Receiver<()>> {
        let path = self.current_path.lock().unwrap().clone()?;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        *self.close_ack.lock().unwrap() = Some((path, tx));
        Some(rx)
    }

    /// The fragment currently open, if any, without registering a drain wait.
    /// Lets a timed-out drain still index the fragment it gave up on (see
    /// `drain_recording_branch`).
    fn current_path(&self) -> Option<String> {
        self.current_path.lock().unwrap().clone()
    }

    /// The main stream's RTP encoding name (e.g. `H264`), once its SDP has
    /// been negotiated.
    pub(crate) fn codec(&self) -> Option<String> {
        self.codec.lock().unwrap().clone()
    }
}

/// Build a per-camera live GStreamer pipeline, `rtspsrc -> [depay|parse] ->
/// tee`, with nothing written to disk.
///
/// The codec is not known at build time. When `rtspsrc` connects and exposes
/// an RTP src pad, the `pad-added` callback reads `encoding-name` from the SDP
/// caps and inserts the matching depayloader and parser:
///
/// ```text
/// rtspsrc --(pad-added)---> [rtph264depay|rtph265depay] ---> [h264parse|h265parse] ---> tee
/// ```
///
/// Every consumer attaches to the `tee` as an independent branch: recording
/// ([`attach_recording_branch`]), the RTSP restream (`restream_bridge::attach`),
/// motion detection (`motion_branch::attach`), thumbnail capture
/// (`thumbnail_branch::attach`) and the ring buffer
/// (`ring_buffer_branch::attach`). None of them requires recording.
pub(crate) fn build_camera_stream(
    camera_id: Uuid,
    rtsp_url: &str,
) -> Result<(gstreamer::Pipeline, Arc<ChunkNaming>), VmsError> {
    let gst_pipeline = gstreamer::Pipeline::new();
    let naming = ChunkNaming::new();

    // -- rtspsrc --
    let src = gstreamer::ElementFactory::make("rtspsrc")
        .name(format!("cam_{}_src", camera_id.as_simple()))
        .property("location", rtsp_url)
        .property("latency", 200u32)
        .build()
        .map_err(|e| VmsError::Media(format!("rtspsrc: {e}")))?;

    // -- Tee (recording, restream, ring buffer and analytics all tap this) --
    // `allow-not-linked`: every consumer attaches at runtime, so the tee must
    // tolerate having none. Otherwise its first buffer fails with
    // `not-linked` and the pipeline reconnects.
    let tee = gstreamer::ElementFactory::make("tee")
        .name(format!("cam_{}_tee", camera_id.as_simple()))
        .property("allow-not-linked", true)
        .build()
        .map_err(|e| VmsError::Media(format!("tee: {e}")))?;

    // -- Assemble static part of the pipeline --
    // Depayloader and parser are created in the pad-added callback once the
    // codec is known from the camera's SDP.
    gst_pipeline
        .add_many([&src, &tee])
        .map_err(|e| VmsError::Media(format!("add_many: {e}")))?;

    // -- Dynamic codec wiring --
    // rtspsrc only exposes src pads after it receives the SDP from the camera,
    // so we must wire the depay+parse chain at pad-added time.
    //
    // On reconnect rtspsrc removes and re-adds its src pad. The depay/parse
    // elements from the first connection are still in the pipeline, so only
    // the rtspsrc src pad needs re-linking to the depay sink.
    let pipeline_weak = gst_pipeline.downgrade();
    let tee_weak = tee.downgrade();
    let cam_id = camera_id;
    let naming_for_pad_added = naming.clone();

    src.connect_pad_added(move |_src, src_pad| {
        // Only handle RTP src pads
        let caps = match src_pad.current_caps() {
            Some(c) => c,
            None => return,
        };
        let structure = match caps.structure(0) {
            Some(s) => s,
            None => return,
        };
        if !structure.name().starts_with("application/x-rtp") {
            return;
        }

        // The pipeline is video-only. Skipping `media=audio` here avoids
        // "unsupported encoding" warnings for cameras that also stream audio.
        if structure.get::<&str>("media").ok() == Some("audio") {
            tracing::debug!(
                camera_id = %cam_id,
                encoding = structure.get::<&str>("encoding-name").unwrap_or("unknown"),
                "Audio stream detected, skipped (video-only pipeline)",
            );
            return;
        }

        let encoding = match structure.get::<&str>("encoding-name") {
            Ok(e) => e.to_owned(),
            Err(_) => return,
        };
        *naming_for_pad_added.codec.lock().unwrap() = Some(encoding.clone());

        let Some(gst_pipeline) = pipeline_weak.upgrade() else {
            return;
        };
        let Some(tee) = tee_weak.upgrade() else { return };

        let depay_name = format!("cam_{}_depay", cam_id.as_simple());
        let parse_name = format!("cam_{}_parse", cam_id.as_simple());

        // -- Reconnect path: elements exist, just re-link the src pad --
        if let Some(depay) = gst_pipeline.by_name(&depay_name) {
            let sink = match depay.static_pad("sink") {
                Some(p) => p,
                None => return,
            };
            if !sink.is_linked() {
                if let Err(e) = src_pad.link(&sink) {
                    tracing::error!(camera_id = %cam_id, "re-link rtspsrc->depay: {e}");
                }
            }
            return;
        }

        // -- First connection: create depay + parse for the negotiated codec --
        let Some(codec) = codec_for(&encoding) else {
            tracing::warn!(camera_id = %cam_id, encoding, "Unsupported RTP encoding, camera feed ignored");
            return;
        };

        let depay = match gstreamer::ElementFactory::make(codec.depay_factory).name(&depay_name).build() {
            Ok(e) => e,
            Err(e) => {
                tracing::error!(camera_id = %cam_id, "create {}: {e}", codec.depay_factory);
                return;
            }
        };
        let parse = match gstreamer::ElementFactory::make(codec.parse_factory).name(&parse_name).build() {
            Ok(e) => e,
            Err(e) => {
                tracing::error!(camera_id = %cam_id, "create {}: {e}", codec.parse_factory);
                return;
            }
        };
        set_config_interval_if_supported(&parse);

        if let Err(e) = gst_pipeline.add_many([&depay, &parse]) {
            tracing::error!(camera_id = %cam_id, "add depay+parse: {e}");
            return;
        }

        // depay -> parse -> tee
        let link_result = match codec.parse_caps_mime {
            Some(mime) => depay
                .link(&parse)
                .and_then(|()| parse.link_filtered(&tee, &byte_stream_au_caps(mime))),
            None => gstreamer::Element::link_many([&depay, &parse, &tee]),
        };
        if let Err(e) = link_result {
            tracing::error!(camera_id = %cam_id, "link depay->parse->tee: {e}");
            // Remove the half-wired elements. Otherwise the next reconnect
            // finds `depay`, assumes the chain is wired (see the reconnect
            // path above) and never retries the link.
            for el in [&depay, &parse] {
                el.set_state(gstreamer::State::Null).ok();
                gst_pipeline.remove(el).ok();
            }
            return;
        }

        // Bring new elements up to the pipeline's current state
        for el in [&depay, &parse] {
            el.sync_state_with_parent().ok();
        }

        // Link rtspsrc src pad -> depay sink
        let sink = match depay.static_pad("sink") {
            Some(p) => p,
            None => return,
        };
        if let Err(e) = src_pad.link(&sink) {
            tracing::error!(camera_id = %cam_id, encoding, "rtspsrc->depay link: {e}");
            return;
        }

        tracing::info!(camera_id = %cam_id, encoding, "Codec wired");
    });

    Ok((gst_pipeline, naming))
}

// -- Recording branch (queue -> splitmuxsink) --

// HTTP Range streaming needs `moov` before `mdat`, so the muxer reserves header
// space at the front of each chunk and rewrites the `moov` there as it goes. It
// is passed through splitmuxsink's `muxer` property: `muxer-properties` needs
// `async-finalize=true`, with which every reconnect fails with "Queued GOP time
// is negative".

/// Header space reserved beyond the chunk duration, since a chunk only ends at
/// a keyframe and can run past it.
const RESERVED_MOOV_MARGIN: Duration = Duration::from_secs(120);

/// How often the muxer rewrites the `moov`, which bounds how much of a chunk is
/// unreadable after a crash.
const MOOV_UPDATE_PERIOD: Duration = Duration::from_secs(10);

/// Header bytes reserved per second: 24 bytes per frame at 60 fps, for
/// `stts` (8), `ctts` (8), `stsz` (4) and the rest of the sample tables.
const RESERVED_MOOV_BYTES_PER_SEC: u32 = 24 * 60;

/// Remaining header space, as reported by the muxer, below which the chunk is
/// split at the next keyframe. `mp4mux` fails when the space runs out.
const RESERVED_MOOV_LOW: gstreamer::ClockTime = gstreamer::ClockTime::from_seconds(45);

/// The `mp4mux` that writes one recording's chunks.
fn build_recording_muxer(
    camera_id: Uuid,
    chunk_duration_secs: u64,
) -> Result<gstreamer::Element, VmsError> {
    let reserved = Duration::from_secs(chunk_duration_secs) + RESERVED_MOOV_MARGIN;
    gstreamer::ElementFactory::make("mp4mux")
        .name(format!("cam_{}_recmux", camera_id.as_simple()))
        .property("reserved-max-duration", reserved.as_nanos() as u64)
        .property(
            "reserved-moov-update-period",
            MOOV_UPDATE_PERIOD.as_nanos() as u64,
        )
        .property("reserved-bytes-per-sec", RESERVED_MOOV_BYTES_PER_SEC)
        .build()
        .map_err(|e| VmsError::Media(format!("recording mp4mux: {e}")))
}

/// How far into a chunk the muxer's remaining-space estimate is trusted. It is
/// far too low while only a few frames have been counted.
const RESERVED_MOOV_SETTLE: gstreamer::ClockTime = gstreamer::ClockTime::from_seconds(30);

/// Split the chunk when a keyframe leaving `queue` finds `muxer` low on header
/// space, so the chunk closes before the space runs out. Asks once per chunk.
fn split_when_header_is_low(
    camera_id: Uuid,
    naming: &Arc<ChunkNaming>,
    queue: &gstreamer::Element,
    muxer: &gstreamer::Element,
    splitmux: &gstreamer::Element,
) {
    let Some(src) = queue.static_pad("src") else {
        return;
    };
    let naming = naming.clone();
    let (muxer, splitmux) = (muxer.downgrade(), splitmux.downgrade());
    // The open chunk, when it was first seen, and whether it was asked to split.
    let chunk: Mutex<(Option<String>, Option<gstreamer::ClockTime>, bool)> = Mutex::default();
    src.add_probe(gstreamer::PadProbeType::BUFFER, move |_, info| {
        let (Some(buffer), Some(muxer), Some(splitmux)) =
            (info.buffer(), muxer.upgrade(), splitmux.upgrade())
        else {
            return gstreamer::PadProbeReturn::Ok;
        };
        if buffer.flags().contains(gstreamer::BufferFlags::DELTA_UNIT) {
            return gstreamer::PadProbeReturn::Ok;
        }
        let path = naming.current_path();
        let mut chunk = chunk.lock().unwrap();
        if chunk.0 != path {
            *chunk = (path, buffer.pts(), false);
        }
        let age = buffer
            .pts()
            .zip(chunk.1)
            .map(|(now, start)| now.saturating_sub(start));
        let settled = age.is_some_and(|age| age >= RESERVED_MOOV_SETTLE);
        if settled
            && !chunk.2
            && muxer.property::<u64>("reserved-duration-remaining") < RESERVED_MOOV_LOW.nseconds()
        {
            chunk.2 = true;
            drop(chunk);
            tracing::warn!(camera_id = %camera_id, "Chunk header space is low, starting a new chunk");
            splitmux.emit_by_name::<()>("split-now", &[]);
        }
        gstreamer::PadProbeReturn::Ok
    });
}

/// Build the unattached recording branch, `queue -> [recparse ->]
/// splitmuxsink`, with `format-location-full` wired to chunk naming and chunk
/// events. Used when attaching recording and when rebuilding it on reconnect
/// (`rebuild_recording_branch`); the caller adds the elements to the pipeline
/// and links them to `tee`.
///
/// `recparse` (`Some` for H264/H265) converts `tee`'s byte-stream/au feed back
/// to `avc`/`avc3`, the only H264/H265 format `splitmuxsink`'s muxer accepts.
/// The shared parser is forced to byte-stream for `extract_clip` (see
/// `byte_stream_au_caps`), so recording needs its own parser.
fn build_recording_branch(
    camera_id: Uuid,
    recording_dir: &Path,
    chunk_duration_secs: u64,
    naming: &Arc<ChunkNaming>,
    chunk_event_tx: &mpsc::UnboundedSender<RecordingChunkEvent>,
) -> Result<
    (
        gstreamer::Element,
        Option<gstreamer::Element>,
        gstreamer::Element,
    ),
    VmsError,
> {
    // Clear any path left from a previous recording session, so a drain
    // issued before this branch opens its first fragment does not wait on a
    // fragment that will never close (see `watch_current_close`).
    *naming.current_path.lock().unwrap() = None;

    let recparse = match naming.codec.lock().unwrap().as_deref().and_then(codec_for) {
        Some(codec) if codec.parse_caps_mime.is_some() => Some(
            gstreamer::ElementFactory::make(codec.parse_factory)
                .name(format!("cam_{}_recparse", camera_id.as_simple()))
                .build()
                .map_err(|e| VmsError::Media(format!("recording {}: {e}", codec.parse_factory)))?,
        ),
        _ => None,
    };

    let queue = gstreamer::ElementFactory::make("queue")
        .name(format!("cam_{}_recqueue", camera_id.as_simple()))
        .property("max-size-time", 10_000_000_000u64) // 10 s jitter buffer
        .property("max-size-buffers", 0u32)
        .property("max-size-bytes", 0u32)
        .build()
        .map_err(|e| VmsError::Media(format!("queue: {e}")))?;
    crate::branch_drop::install_keyframe_gate(&queue, camera_id, "recording");

    let camera_dir = camera_recording_dir(recording_dir, camera_id);
    std::fs::create_dir_all(&camera_dir).map_err(|e| {
        VmsError::Media(format!(
            "create recording dir {}: {e}",
            camera_dir.display()
        ))
    })?;
    let location = recording_location(recording_dir, camera_id);
    let chunk_ns = chunk_duration_secs * 1_000_000_000;

    let muxer = build_recording_muxer(camera_id, chunk_duration_secs)?;
    let splitmux = gstreamer::ElementFactory::make("splitmuxsink")
        .name(format!("cam_{}_splitmux", camera_id.as_simple()))
        .property("muxer", &muxer)
        .property("location", &location)
        .property("max-size-time", chunk_ns)
        .build()
        .map_err(|e| VmsError::Media(format!("splitmuxsink: {e}")))?;
    split_when_header_is_low(camera_id, naming, &queue, &muxer, &splitmux);

    // -- Chunk-open naming + indexing --
    // `format-location-full` fires synchronously right before splitmuxsink
    // opens each fragment, so it gives the real wall-clock start of the
    // chunk. Deriving it from the chunk index would drift across reconnects.
    // The returned path overrides the `location` property's `%05d` pattern.
    {
        let naming = naming.clone();
        let tx = chunk_event_tx.clone();
        let cam_id = camera_id;
        let recording_dir = recording_dir.to_path_buf();
        splitmux.connect("format-location-full", false, move |values| {
            let fragment_id = values[1].get::<u32>().unwrap_or(0);
            let session_ts = naming.session_ts.lock().unwrap().clone();
            let codec = naming.codec.lock().unwrap().clone();
            let file_path = chunk_location(&recording_dir, cam_id, &session_ts, fragment_id);
            *naming.current_path.lock().unwrap() = Some(file_path.clone());

            let _ = tx.send(RecordingChunkEvent::Opened {
                camera_id: cam_id,
                file_path: file_path.clone(),
                chunk_index: fragment_id as i32,
                start_time: chrono::Utc::now(),
                codec,
            });

            Some(file_path.to_value())
        });
    }

    Ok((queue, recparse, splitmux))
}

fn tee_name(camera_id: Uuid) -> String {
    format!("cam_{}_tee", camera_id.as_simple())
}

/// Bring an element added to a camera pipeline to the state the pipeline is
/// heading for. Camera pipelines only target `Null` or `Playing`, but while an
/// async sink like `splitmuxsink` prerolls the pipeline reports `Paused`, and a
/// branch synced to that waits for a preroll that its own full queue prevents.
pub(crate) fn sync_branch_state(el: &gstreamer::Element) -> Result<(), gstreamer::glib::BoolError> {
    let parent_state = el
        .parent()
        .and_then(|p| p.downcast::<gstreamer::Element>().ok())
        .map(|p| p.current_state());
    match parent_state {
        Some(gstreamer::State::Paused | gstreamer::State::Playing) => el
            .set_state(gstreamer::State::Playing)
            .map(|_| ())
            .map_err(|e| gstreamer::glib::bool_error!("set {} to Playing: {e}", el.name())),
        _ => el.sync_state_with_parent(),
    }
}

/// How long to wait for the video codec to link into `tee`. SDP negotiation
/// normally takes under a second.
const CODEC_WIRE_TIMEOUT: Duration = Duration::from_secs(5);
const CODEC_WIRE_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Wait until the live pipeline's video codec is linked into `tee`.
///
/// If the recording branch attaches first, `splitmuxsink` narrows `tee`'s
/// negotiable caps and the video link in `build_camera_stream`'s pad-added
/// handler can fail for good. Errors after `CODEC_WIRE_TIMEOUT`, because a
/// branch built then would also lack its converting parser and never write
/// a file.
pub(crate) async fn wait_for_codec_wired(
    gst_pipeline: &gstreamer::Pipeline,
    camera_id: Uuid,
) -> Result<(), VmsError> {
    let tee_name = tee_name(camera_id);
    let deadline = tokio::time::Instant::now() + CODEC_WIRE_TIMEOUT;
    loop {
        let linked = gst_pipeline
            .by_name(&tee_name)
            .and_then(|tee| tee.static_pad("sink"))
            .is_some_and(|p| p.is_linked());
        if linked {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(VmsError::Media(format!(
                "camera {camera_id} stream not connected after {}s",
                CODEC_WIRE_TIMEOUT.as_secs()
            )));
        }
        tokio::time::sleep(CODEC_WIRE_POLL_INTERVAL).await;
    }
}

/// Encoding name ("H264", "H265", "JPEG", "AV1") of the video flowing into
/// the tee `tee_name`, read from the caps negotiated on the elements feeding
/// it. `None` until the stream has connected and negotiated.
pub(crate) fn tee_codec(gst_pipeline: &gstreamer::Pipeline, tee_name: &str) -> Option<String> {
    let mut pad = gst_pipeline.by_name(tee_name)?.static_pad("sink")?.peer()?;
    loop {
        if let Some(codec) = pad.current_caps().as_ref().and_then(caps_codec) {
            return Some(codec);
        }
        pad = pad.parent_element()?.static_pad("sink")?.peer()?;
    }
}

fn caps_codec(caps: &gstreamer::Caps) -> Option<String> {
    let s = caps.structure(0)?;
    let codec = match s.name().as_str() {
        "application/x-rtp" => return s.get::<&str>("encoding-name").ok().map(str::to_uppercase),
        "video/x-h264" => "H264",
        "video/x-h265" => "H265",
        "image/jpeg" => "JPEG",
        "video/x-av1" => "AV1",
        _ => return None,
    };
    Some(codec.to_owned())
}

/// Wait up to `timeout` for [`tee_codec`] to know the codec. `None` if it
/// still doesn't by then.
pub(crate) async fn wait_for_tee_codec(
    gst_pipeline: &gstreamer::Pipeline,
    tee_name: &str,
    timeout: Duration,
) -> Option<String> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let codec = tee_codec(gst_pipeline, tee_name);
        if codec.is_some() || tokio::time::Instant::now() >= deadline {
            return codec;
        }
        tokio::time::sleep(CODEC_WIRE_POLL_INTERVAL).await;
    }
}

fn recqueue_name(camera_id: Uuid) -> String {
    format!("cam_{}_recqueue", camera_id.as_simple())
}

fn recparse_name(camera_id: Uuid) -> String {
    format!("cam_{}_recparse", camera_id.as_simple())
}

fn splitmux_name(camera_id: Uuid) -> String {
    format!("cam_{}_splitmux", camera_id.as_simple())
}

/// Return `true` if a recording branch is attached to `camera_id`'s live
/// pipeline. The `splitmuxsink` element's presence is the state flag, since
/// only the attach/rebuild/detach functions here add or remove it.
pub(crate) fn is_recording_attached(camera_id: Uuid, gst_pipeline: &gstreamer::Pipeline) -> bool {
    gst_pipeline.by_name(&splitmux_name(camera_id)).is_some()
}

/// Attach the recording branch (`queue -> splitmuxsink`) to the tee of an
/// already-running live pipeline. No-op if a recording branch is already
/// attached. Safe to call while the pipeline is `Playing`, using the same
/// live-tee attach pattern as `ring_buffer_branch` and `motion_branch`.
pub(crate) fn attach_recording_branch(
    camera_id: Uuid,
    gst_pipeline: &gstreamer::Pipeline,
    naming: &Arc<ChunkNaming>,
    chunk_event_tx: &mpsc::UnboundedSender<RecordingChunkEvent>,
    recording_dir: &Path,
    chunk_duration_secs: u64,
) -> Result<(), VmsError> {
    let _guard = naming.recording_branch.lock().unwrap();
    attach_recording_branch_locked(
        camera_id,
        gst_pipeline,
        naming,
        chunk_event_tx,
        recording_dir,
        chunk_duration_secs,
    )
}

/// [`attach_recording_branch`] for a caller already holding
/// `naming.recording_branch`. Removes whatever it added if any step fails,
/// so a failed attach never leaves a half-linked branch that
/// [`is_recording_attached`] would report as recording.
fn attach_recording_branch_locked(
    camera_id: Uuid,
    gst_pipeline: &gstreamer::Pipeline,
    naming: &Arc<ChunkNaming>,
    chunk_event_tx: &mpsc::UnboundedSender<RecordingChunkEvent>,
    recording_dir: &Path,
    chunk_duration_secs: u64,
) -> Result<(), VmsError> {
    if is_recording_attached(camera_id, gst_pipeline) {
        return Ok(());
    }

    let tee = gst_pipeline
        .by_name(&tee_name(camera_id))
        .ok_or_else(|| VmsError::Media("attach recording branch: tee not found".into()))?;

    let (queue, recparse, splitmux) = build_recording_branch(
        camera_id,
        recording_dir,
        chunk_duration_secs,
        naming,
        chunk_event_tx,
    )?;

    let mut new_elements: Vec<&gstreamer::Element> = vec![&queue, &splitmux];
    if let Some(p) = &recparse {
        new_elements.push(p);
    }
    gst_pipeline
        .add_many(new_elements.iter().copied())
        .map_err(|e| VmsError::Media(format!("attach recording branch: add_many: {e}")))?;

    let linked = link_recording_branch(&tee, &queue, recparse.as_ref(), &splitmux);
    if let Err(e) = linked {
        if let Some(queue_sink) = queue.static_pad("sink") {
            if let Some(tee_src) = queue_sink.peer() {
                tee_src.unlink(&queue_sink).ok();
                tee.release_request_pad(&tee_src);
            }
        }
        for el in &new_elements {
            el.set_state(gstreamer::State::Null).ok();
        }
        gst_pipeline.remove_many(new_elements).ok();
        return Err(e);
    }

    tracing::info!(camera_id = %camera_id, "Recording branch attached");
    Ok(())
}

/// Link `queue -> [recparse ->] splitmuxsink`, bring the elements up to the
/// pipeline's state from the sink backwards, then connect the tee. Data
/// reaching an element still in `Null` gets `FLUSHING`, which stops the
/// queue's streaming task for good, and `splitmuxsink`'s first state change
/// can take seconds while its muxer plugin loads.
fn link_recording_branch(
    tee: &gstreamer::Element,
    queue: &gstreamer::Element,
    recparse: Option<&gstreamer::Element>,
    splitmux: &gstreamer::Element,
) -> Result<(), VmsError> {
    // Link pads directly. `Element::link()`'s generic pad search probes
    // splitmuxsink's request pad and wrongly rejects it as incompatible with
    // upstream's fixed caps.
    let queue_src = queue.static_pad("src").ok_or_else(|| {
        VmsError::Media("attach recording branch: new queue has no src pad".into())
    })?;
    let splitmux_sink = splitmux.request_pad_simple("video").ok_or_else(|| {
        VmsError::Media("attach recording branch: splitmuxsink has no video pad template".into())
    })?;

    if let Some(p) = recparse {
        let recparse_sink = p.static_pad("sink").ok_or_else(|| {
            VmsError::Media("attach recording branch: recparse has no sink pad".into())
        })?;
        let recparse_src = p.static_pad("src").ok_or_else(|| {
            VmsError::Media("attach recording branch: recparse has no src pad".into())
        })?;
        queue_src.link(&recparse_sink).map_err(|e| {
            VmsError::Media(format!(
                "attach recording branch: link queue->recparse: {e:?}"
            ))
        })?;
        recparse_src.link(&splitmux_sink).map_err(|e| {
            VmsError::Media(format!(
                "attach recording branch: link recparse->splitmux: {e:?}"
            ))
        })?;
    } else {
        queue_src.link(&splitmux_sink).map_err(|e| {
            VmsError::Media(format!(
                "attach recording branch: link queue->splitmux: {e:?}"
            ))
        })?;
    }

    let mut downstream_first = vec![splitmux];
    downstream_first.extend(recparse);
    downstream_first.push(queue);
    for el in downstream_first {
        sync_branch_state(el)
            .map_err(|e| VmsError::Media(format!("attach recording branch: sync state: {e}")))?;
    }

    let tee_src = tee.request_pad_simple("src_%u").ok_or_else(|| {
        VmsError::Media("attach recording branch: tee has no src_%u pad template".into())
    })?;
    let queue_sink = queue.static_pad("sink").ok_or_else(|| {
        VmsError::Media("attach recording branch: new queue has no sink pad".into())
    })?;
    if let Err(e) = tee_src.link(&queue_sink) {
        tee.release_request_pad(&tee_src);
        return Err(VmsError::Media(format!(
            "attach recording branch: link tee->queue: {e}"
        )));
    }
    Ok(())
}

/// Detach the recording branch (`queue -> splitmuxsink`) from the tee of a
/// running live pipeline, giving its in-flight chunk a chance to close
/// cleanly first. No-op if no recording branch is attached.
///
/// Uses the same blocking pad probe as `ring_buffer_branch::detach`, but the
/// probe unlinks the branch and pushes EOS into it instead of setting
/// `splitmuxsink` to `Null`, which would truncate the file being written. A
/// short-lived `std::thread` then releases the tee's request pad, waits up to
/// 5 s for the resulting `splitmuxsink-fragment-closed` message, and tears the
/// elements down. Returns immediately with a receiver that resolves once
/// that thread has removed the branch, or `None` if nothing was attached.
/// Safe to call while `Playing`.
pub(crate) fn detach_recording_branch(
    camera_id: Uuid,
    gst_pipeline: &gstreamer::Pipeline,
    naming: &Arc<ChunkNaming>,
) -> Result<Option<tokio::sync::oneshot::Receiver<()>>, VmsError> {
    let _guard = naming.recording_branch.lock().unwrap();
    let Some(queue) = gst_pipeline.by_name(&recqueue_name(camera_id)) else {
        return Ok(None);
    };
    let Some(splitmux) = gst_pipeline.by_name(&splitmux_name(camera_id)) else {
        return Ok(None);
    };
    let recparse = gst_pipeline.by_name(&recparse_name(camera_id));

    let queue_sink = queue
        .static_pad("sink")
        .ok_or_else(|| VmsError::Media("recording queue has no sink pad".into()))?;
    let tee_src = queue_sink
        .peer()
        .ok_or_else(|| VmsError::Media("recording queue sink has no peer pad".into()))?;
    let tee = tee_src
        .parent_element()
        .ok_or_else(|| VmsError::Media("recording tee src pad has no parent element".into()))?;

    let close_rx = naming.watch_current_close();
    naming
        .finalizing_recording
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let (tx, rx) = std::sync::mpsc::sync_channel::<()>(1);
    let queue_sink_clone = queue_sink.clone();

    tee_src.add_probe(gstreamer::PadProbeType::BLOCK_DOWNSTREAM, move |pad, _| {
        pad.unlink(&queue_sink_clone).ok();
        queue_sink_clone.send_event(gstreamer::event::Eos::new());
        let _ = tx.send(());
        gstreamer::PadProbeReturn::Remove
    });

    let tee_src_clone = tee_src.clone();
    let pipeline_clone = gst_pipeline.clone();
    let naming = naming.clone();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        match rx.recv_timeout(Duration::from_secs(5)) {
            Ok(()) => tracing::info!(camera_id = %camera_id, "Recording branch unlinked from tee"),
            Err(_) => tracing::warn!(
                camera_id = %camera_id,
                "recording branch unlink probe timed out, releasing tee pad anyway",
            ),
        }
        tee.release_request_pad(&tee_src_clone);

        let drained = close_rx.is_some_and(|rx| rx.recv_timeout(Duration::from_secs(5)).is_ok());
        if drained {
            tracing::info!(camera_id = %camera_id, "Recording branch closed its chunk cleanly");
        } else {
            tracing::warn!(
                camera_id = %camera_id,
                "recording branch drain timed out, its last chunk may be truncated",
            );
        }

        queue.set_state(gstreamer::State::Null).ok();
        splitmux.set_state(gstreamer::State::Null).ok();
        pipeline_clone.remove(&queue).ok();
        pipeline_clone.remove(&splitmux).ok();
        if let Some(p) = recparse {
            p.set_state(gstreamer::State::Null).ok();
            pipeline_clone.remove(&p).ok();
        }
        naming
            .finalizing_recording
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let _ = done_tx.send(());
    });

    Ok(Some(done_rx))
}

/// Let the recording branch close its open chunk before the caller forces
/// the pipeline to `Null`, which would truncate it. No-op if no recording
/// branch is attached or no fragment has opened yet.
///
/// Polls `bus_stream` itself (the caller's watch loop is paused meanwhile),
/// because the `splitmuxsink-fragment-closed` message only reaches whoever
/// polls the bus, and `handle_fragment_closed` must still run for it. Only
/// fragment-closed element messages are handled; everything else is dropped
/// since the caller is already tearing down. A 5 s timeout covers a branch
/// that no longer responds; the open chunk is then indexed from disk.
async fn drain_recording_branch(
    camera_id: Uuid,
    gst_pipeline: &gstreamer::Pipeline,
    naming: &Arc<ChunkNaming>,
    chunk_event_tx: &mpsc::UnboundedSender<RecordingChunkEvent>,
    bus_stream: &mut (impl futures::Stream<Item = gstreamer::Message> + Unpin),
) {
    use futures::StreamExt as _;

    let Some(queue) = gst_pipeline.by_name(&recqueue_name(camera_id)) else {
        return;
    };
    let Some(close_rx) = naming.watch_current_close() else {
        return;
    };
    let Some(sink_pad) = queue.static_pad("sink") else {
        return;
    };
    sink_pad.send_event(gstreamer::event::Eos::new());

    let deadline = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(deadline);

    loop {
        tokio::select! {
            maybe_msg = bus_stream.next() => {
                // The bus is gone because the pipeline was torn down
                // elsewhere, so there is nothing left to wait on.
                let Some(msg) = maybe_msg else {
                    tracing::warn!(camera_id = %camera_id, "recording branch drain: bus closed before its chunk closed");
                    return;
                };
                if let gstreamer::MessageView::Element(elem) = msg.view() {
                    handle_fragment_closed(camera_id, elem, naming, chunk_event_tx);
                }
                if close_rx.try_recv().is_ok() {
                    tracing::info!(camera_id = %camera_id, "Recording branch closed its chunk cleanly");
                    return;
                }
            }
            _ = &mut deadline => {
                tracing::warn!(
                    camera_id = %camera_id,
                    "recording branch drain timed out, indexing its last chunk from disk instead of leaving it open forever",
                );
                if let Some(file_path) = naming.current_path() {
                    naming.close_ack.lock().unwrap().take();
                    let chunk_event_tx = chunk_event_tx.clone();
                    tokio::task::spawn_blocking(move || {
                        finalize_fragment_file(camera_id, file_path, chunk_event_tx);
                    });
                }
                return;
            }
        }
    }
}

/// How long to wait for the pipeline to finish its transition to `Null`
/// before giving up on a reconnect attempt. See [`wait_for_pipeline_null`].
const NULL_TRANSITION_TIMEOUT: gstreamer::ClockTime = gstreamer::ClockTime::from_seconds(5);

/// Block until `gst_pipeline` has actually finished transitioning to
/// `Null`, up to [`NULL_TRANSITION_TIMEOUT`].
///
/// `Element::state()` returns `Ok(Async)` rather than an error if the timeout
/// elapses mid-transition, so success means `state == Null`, not just `Ok`.
fn wait_for_pipeline_null(gst_pipeline: &gstreamer::Pipeline) -> Result<(), VmsError> {
    let (result, state, _pending) = gst_pipeline.state(NULL_TRANSITION_TIMEOUT);
    result.map_err(|e| VmsError::Media(format!("pipeline Null transition failed: {e:?}")))?;
    if state != gstreamer::State::Null {
        return Err(VmsError::Media(format!(
            "pipeline still in {state:?} after {NULL_TRANSITION_TIMEOUT} waiting for Null"
        )));
    }
    Ok(())
}

/// Replace the recording branch (`queue`, optional `recparse`,
/// `splitmuxsink`) with fresh elements on every reconnect. No-op if no
/// recording branch is attached.
///
/// A `splitmuxsink` reused across a `Null`->`Playing` cycle keeps its GOP
/// state. Roughly 100 s later new buffers appear to precede GOP data held
/// from before the reconnect, `handle_gathered_gop()` fails with "Queued GOP
/// time is negative", and that triggers another reconnect, repeatedly. A
/// fresh instance has no stale GOP state.
///
/// Only the recording branch's request pad on `tee` is released and
/// re-requested; the tee's other branches are untouched.
///
/// Call only after [`wait_for_pipeline_null`] confirmed the pipeline reached
/// `Null`. Removing elements that are still tearing down on their streaming
/// thread causes GStreamer-CRITICAL assertions and corrupted fragments.
fn rebuild_recording_branch(
    camera_id: Uuid,
    gst_pipeline: &gstreamer::Pipeline,
    naming: &Arc<ChunkNaming>,
    chunk_event_tx: &mpsc::UnboundedSender<RecordingChunkEvent>,
    recording_dir: &Path,
    chunk_duration_secs: u64,
) -> Result<(), VmsError> {
    let _guard = naming.recording_branch.lock().unwrap();
    if !is_recording_attached(camera_id, gst_pipeline) {
        return Ok(());
    }

    let tee = gst_pipeline
        .by_name(&tee_name(camera_id))
        .ok_or_else(|| VmsError::Media("rebuild recording branch: tee not found".into()))?;
    let old_queue = gst_pipeline
        .by_name(&recqueue_name(camera_id))
        .ok_or_else(|| VmsError::Media("rebuild recording branch: recqueue not found".into()))?;
    let old_splitmux = gst_pipeline
        .by_name(&splitmux_name(camera_id))
        .ok_or_else(|| VmsError::Media("rebuild recording branch: splitmux not found".into()))?;
    let old_recparse = gst_pipeline.by_name(&recparse_name(camera_id));

    // Unlink and release the tee's request pad feeding the old queue, then
    // remove the old elements.
    let old_queue_sink = old_queue.static_pad("sink").ok_or_else(|| {
        VmsError::Media("rebuild recording branch: old queue has no sink pad".into())
    })?;
    if let Some(tee_src) = old_queue_sink.peer() {
        tee_src.unlink(&old_queue_sink).ok();
        tee.release_request_pad(&tee_src);
    }
    let mut old_elements: Vec<&gstreamer::Element> = vec![&old_queue, &old_splitmux];
    if let Some(p) = &old_recparse {
        old_elements.push(p);
    }
    gst_pipeline
        .remove_many(old_elements)
        .map_err(|e| VmsError::Media(format!("rebuild recording branch: remove_many: {e}")))?;

    attach_recording_branch_locked(
        camera_id,
        gst_pipeline,
        naming,
        chunk_event_tx,
        recording_dir,
        chunk_duration_secs,
    )
}

// -- Reconnect backoff + circuit breaker --

/// What the reconnect monitor should do before its next reconnect attempt.
pub(crate) enum WaitPlan {
    /// Within the circuit-breaker threshold: normal exponential backoff.
    Backoff(Duration),
    /// Past the circuit-breaker threshold: a persistently failing camera gets
    /// one probe attempt per long cooldown instead of retrying at the backoff
    /// cap.
    CircuitOpen(Duration),
}

/// Reconnect backoff and circuit-breaker policy shared by the main
/// (`spawn_monitor`) and sub-stream (`sub_stream::spawn_sub_monitor`)
/// monitors.
///
/// `set_state(Playing)` returning `Ok` does not mean the RTSP connection is
/// back; it connects asynchronously, and an unreachable camera posts a bus
/// `Error` shortly after. Resetting backoff on that `Ok` would let a dead
/// camera reconnect at the base backoff forever. Only staying up for
/// [`Self::STABLE_UPTIME`] before the next failure resets the backoff and
/// failure count, in [`Self::on_failure`].
pub(crate) struct ReconnectPolicy {
    connected_at: tokio::time::Instant,
    backoff: Duration,
    consecutive_failures: u32,
}

impl ReconnectPolicy {
    const BASE_BACKOFF: Duration = Duration::from_secs(2);
    const MAX_BACKOFF: Duration = Duration::from_secs(60);
    /// A reconnect must stay up at least this long for the next failure to
    /// start a new failure streak.
    const STABLE_UPTIME: Duration = Duration::from_secs(30);
    /// Failures in a row (within one streak) before the circuit opens.
    const CIRCUIT_BREAKER_THRESHOLD: u32 = 5;
    /// How long the circuit stays open between single probe attempts.
    const CIRCUIT_OPEN_COOLDOWN: Duration = Duration::from_secs(300);

    pub(crate) fn new() -> Self {
        Self {
            connected_at: tokio::time::Instant::now(),
            backoff: Self::BASE_BACKOFF,
            consecutive_failures: 0,
        }
    }

    /// Call once per failure (a bus `Error`/`Eos`, a failed pipeline
    /// rebuild, or a failed `set_state(Playing)` call) to get the wait
    /// policy for the next attempt.
    pub(crate) fn on_failure(&mut self) -> WaitPlan {
        if self.connected_at.elapsed() >= Self::STABLE_UPTIME {
            self.consecutive_failures = 0;
            self.backoff = Self::BASE_BACKOFF;
        }
        self.consecutive_failures += 1;

        if self.consecutive_failures > Self::CIRCUIT_BREAKER_THRESHOLD {
            WaitPlan::CircuitOpen(Self::CIRCUIT_OPEN_COOLDOWN)
        } else {
            let backoff = self.backoff;
            self.backoff = (self.backoff * 2).min(Self::MAX_BACKOFF);
            WaitPlan::Backoff(backoff)
        }
    }

    /// Call right after `set_state(Playing)` returns `Ok` to start the uptime
    /// clock [`Self::on_failure`] checks. It does not reset the backoff or
    /// failure count; see the type-level docs.
    pub(crate) fn record_attempt(&mut self) {
        self.connected_at = tokio::time::Instant::now();
    }

    pub(crate) fn consecutive_failures(&self) -> u32 {
        self.consecutive_failures
    }
}

// -- Data-flow watchdog --

/// Records when a buffer last reached a pipeline's tee. A pipeline blocked
/// downstream, or fed by an RTSP session that went quiet, posts no bus
/// message, so the reconnect monitors poll this instead.
pub(crate) struct FlowWatchdog {
    started: std::time::Instant,
    last_ms: Arc<std::sync::atomic::AtomicU64>,
}

impl FlowWatchdog {
    /// Watch buffers on the sink pad of `pipeline`'s element `tee_name`.
    /// `None` if the pipeline has no such element.
    pub(crate) fn install(pipeline: &gstreamer::Pipeline, tee_name: &str) -> Option<Self> {
        let sink = pipeline.by_name(tee_name)?.static_pad("sink")?;
        let started = std::time::Instant::now();
        let last_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let last_in_probe = last_ms.clone();
        sink.add_probe(
            gstreamer::PadProbeType::BUFFER | gstreamer::PadProbeType::BUFFER_LIST,
            move |_, _| {
                last_in_probe.store(
                    started.elapsed().as_millis() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                gstreamer::PadProbeReturn::Ok
            },
        );
        Some(Self { started, last_ms })
    }

    /// Start a new quiet period, as if a buffer had just arrived.
    pub(crate) fn reset(&self) {
        self.last_ms.store(
            self.started.elapsed().as_millis() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// Time since the last buffer or [`Self::reset`].
    pub(crate) fn idle(&self) -> Duration {
        let last = Duration::from_millis(self.last_ms.load(std::sync::atomic::Ordering::Relaxed));
        self.started.elapsed().saturating_sub(last)
    }
}

/// Take the messages already queued on a monitor's bus stream, without
/// waiting. A stopped pipeline's leftover messages stay in the stream, since
/// going to `Null` flushes only the bus itself.
pub(crate) fn take_queued_messages(
    bus_stream: &mut (impl futures::Stream<Item = gstreamer::Message> + Unpin),
) -> Vec<gstreamer::Message> {
    use futures::{FutureExt as _, StreamExt as _};

    std::iter::from_fn(|| bus_stream.next().now_or_never().flatten()).collect()
}

/// How often a monitor checks its [`FlowWatchdog`] against `stall_timeout`.
pub(crate) fn stall_check_period(stall_timeout: Duration) -> Duration {
    (stall_timeout / 4).max(Duration::from_millis(100))
}

// -- Reconnect monitor task --

/// Spawn a tokio task that watches the GStreamer bus and reconnects on error/EOS.
///
/// Backoff and circuit breaker are in [`ReconnectPolicy`]. On each reconnect
/// `naming`'s session timestamp is refreshed so chunks from different
/// sessions never collide on disk, and the recording branch is rebuilt (see
/// `rebuild_recording_branch` for why).
///
/// Also watches for `splitmuxsink-fragment-closed` bus (element) messages to
/// backfill each chunk's `end_time`/`size_bytes` via `chunk_event_tx` once the
/// file is finalized on disk.
///
/// A pipeline whose tee receives no buffer for `stall_timeout` is restarted
/// the same way as one that posted an error.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_monitor(
    camera_id: Uuid,
    gst_pipeline: gstreamer::Pipeline,
    naming: Arc<ChunkNaming>,
    recording_dir: PathBuf,
    chunk_duration_secs: u64,
    stall_timeout: Duration,
    chunk_event_tx: mpsc::UnboundedSender<RecordingChunkEvent>,
    pipeline_live_tx: mpsc::UnboundedSender<Uuid>,
    mut shutdown_rx: tokio::sync::oneshot::Receiver<()>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        use futures::StreamExt as _;
        use gstreamer::MessageView;

        let bus = gst_pipeline.bus().expect("pipeline bus missing");
        let mut bus_stream = bus.stream();
        let mut policy = ReconnectPolicy::new();
        let watchdog = FlowWatchdog::install(&gst_pipeline, &tee_name(camera_id));
        let mut stall_check = tokio::time::interval(stall_check_period(stall_timeout));

        'outer: loop {
            // -- Watch bus until Error/EOS, a stall or shutdown --
            let needs_reconnect = 'watch: loop {
                tokio::select! {
                    maybe_msg = bus_stream.next() => {
                        let Some(msg) = maybe_msg else { break 'watch false };
                        match msg.view() {
                            MessageView::Error(err) => {
                                tracing::error!(
                                    camera_id = %camera_id,
                                    error = %err.error(),
                                    debug = ?err.debug(),
                                    "GStreamer error, will reconnect",
                                );
                                break 'watch true;
                            }
                            MessageView::Eos(_) => {
                                if naming.finalizing_recording.load(std::sync::atomic::Ordering::SeqCst) {
                                    tracing::debug!(camera_id = %camera_id, "EOS from a finalizing recording branch, ignored");
                                    continue;
                                }
                                tracing::warn!(camera_id = %camera_id, "RTSP stream EOS, will reconnect");
                                break 'watch true;
                            }
                            MessageView::Warning(w) => {
                                tracing::warn!(
                                    camera_id = %camera_id,
                                    warning = %w.error(),
                                    "GStreamer warning",
                                );
                            }
                            MessageView::Element(elem) => {
                                handle_fragment_closed(camera_id, elem, &naming, &chunk_event_tx);
                            }
                            _ => {}
                        }
                    }
                    _ = stall_check.tick() => {
                        let idle = watchdog.as_ref().map_or(Duration::ZERO, FlowWatchdog::idle);
                        if idle >= stall_timeout {
                            tracing::warn!(
                                camera_id = %camera_id,
                                idle_secs = idle.as_secs(),
                                "No data from the camera, will reconnect",
                            );
                            break 'watch true;
                        }
                    }
                    _ = &mut shutdown_rx => break 'outer,
                }
            };

            if !needs_reconnect {
                break;
            }

            drain_recording_branch(
                camera_id,
                &gst_pipeline,
                &naming,
                &chunk_event_tx,
                &mut bus_stream,
            )
            .await;
            gst_pipeline.set_state(gstreamer::State::Null).ok();

            // New timestamp prefix so chunk filenames do not collide
            naming.refresh_session();

            // -- Retry until Playing starts, or shutdown --
            // Failures before Playing (teardown, rebuild, `set_state`) are
            // retried here directly, since no bus message would arrive for
            // them. Failures after Playing starts, such as the RTSP
            // connection dropping, are caught by the bus watch above on the
            // next pass of 'outer.
            'reconnect: loop {
                let wait_plan = policy.on_failure();
                match wait_plan {
                    WaitPlan::Backoff(d) => {
                        tracing::info!(
                            camera_id = %camera_id,
                            backoff_secs = d.as_secs(),
                            consecutive_failures = policy.consecutive_failures(),
                            "Reconnecting",
                        );
                        tokio::select! {
                            _ = tokio::time::sleep(d) => {}
                            _ = &mut shutdown_rx => break 'outer,
                        }
                    }
                    WaitPlan::CircuitOpen(cooldown) => {
                        tracing::error!(
                            camera_id = %camera_id,
                            consecutive_failures = policy.consecutive_failures(),
                            cooldown_secs = cooldown.as_secs(),
                            "Circuit breaker open, too many reconnect failures in a row, \
                             cooling down before the next attempt",
                        );
                        tokio::select! {
                            _ = tokio::time::sleep(cooldown) => {}
                            _ = &mut shutdown_rx => break 'outer,
                        }
                    }
                }

                if let Err(e) = wait_for_pipeline_null(&gst_pipeline) {
                    tracing::error!(
                        camera_id = %camera_id,
                        error = %e,
                        "Pipeline not fully stopped yet, will retry rebuild",
                    );
                    continue 'reconnect;
                }

                if let Err(e) = rebuild_recording_branch(
                    camera_id,
                    &gst_pipeline,
                    &naming,
                    &chunk_event_tx,
                    &recording_dir,
                    chunk_duration_secs,
                ) {
                    tracing::error!(
                        camera_id = %camera_id,
                        error = %e,
                        "Failed to rebuild recording branch, will retry",
                    );
                    continue 'reconnect;
                }

                // An error or EOS of the stopped session must not end the new
                // one, but a chunk it closed still has to be indexed.
                for msg in take_queued_messages(&mut bus_stream) {
                    if let MessageView::Element(elem) = msg.view() {
                        handle_fragment_closed(camera_id, elem, &naming, &chunk_event_tx);
                    }
                }

                match gst_pipeline.set_state(gstreamer::State::Playing) {
                    Ok(_) => {
                        tracing::info!(camera_id = %camera_id, "Camera stream restarted");
                        policy.record_attempt();
                        if let Some(w) = &watchdog {
                            w.reset();
                        }
                        // Lets the task that owns recording intent resume
                        // recording as soon as the stream is back.
                        let _ = pipeline_live_tx.send(camera_id);
                        break 'reconnect;
                    }
                    Err(e) => {
                        tracing::error!(camera_id = %camera_id, "Restart failed: {e}");
                        continue 'reconnect;
                    }
                }
            }
        }

        drain_recording_branch(
            camera_id,
            &gst_pipeline,
            &naming,
            &chunk_event_tx,
            &mut bus_stream,
        )
        .await;
        gst_pipeline.set_state(gstreamer::State::Null).ok();
        tracing::info!(camera_id = %camera_id, "Stream monitor exited");
    })
}

// -- Helpers --

/// A closed fragment smaller than this is treated as garbage, not footage.
/// Any valid MP4 is larger (`ftyp` + `moov` + `mdat` headers alone exceed
/// it). Some reconnects leave a 0-byte fragment behind just before erroring.
const MIN_PLAUSIBLE_CHUNK_BYTES: u64 = 1024;

/// Handle a `splitmuxsink-fragment-closed` element message, meaning the
/// chunk file is finalized on disk.
///
/// Wakes a drain waiting on this fragment, then on a blocking thread sends
/// `RecordingChunkEvent::Closed` (or `Discarded`, see
/// `MIN_PLAUSIBLE_CHUNK_BYTES`).
fn handle_fragment_closed(
    camera_id: Uuid,
    elem: &gstreamer::message::Element,
    naming: &Arc<ChunkNaming>,
    chunk_event_tx: &mpsc::UnboundedSender<RecordingChunkEvent>,
) {
    let Some(structure) = elem.structure() else {
        return;
    };
    if structure.name() != "splitmuxsink-fragment-closed" {
        return;
    }
    let Ok(file_path) = structure.get::<String>("location") else {
        tracing::warn!(camera_id = %camera_id, "fragment-closed message missing 'location'");
        return;
    };

    // Wake a graceful drain waiting on this fragment (see
    // `watch_current_close`). Matching by path keeps another fragment
    // closing at the same time from being mistaken for it.
    {
        let mut ack = naming.close_ack.lock().unwrap();
        if ack.as_ref().is_some_and(|(path, _)| path == &file_path) {
            if let Some((_, tx)) = ack.take() {
                let _ = tx.send(());
            }
        }
    }

    let chunk_event_tx = chunk_event_tx.clone();

    tokio::task::spawn_blocking(move || {
        finalize_fragment_file(camera_id, file_path, chunk_event_tx);
    });
}

/// `stat()` `file_path` and index it as `Closed` (or `Discarded` below
/// `MIN_PLAUSIBLE_CHUNK_BYTES`).
///
/// Used by `handle_fragment_closed` and by `drain_recording_branch`'s timeout
/// fallback, so a fragment whose close message never arrives is still
/// indexed instead of leaving its `recording` row open. Blocking; run it on a
/// blocking thread.
fn finalize_fragment_file(
    camera_id: Uuid,
    file_path: String,
    chunk_event_tx: mpsc::UnboundedSender<RecordingChunkEvent>,
) {
    let on_disk_size = std::fs::metadata(&file_path).map(|m| m.len()).unwrap_or(0);
    if on_disk_size < MIN_PLAUSIBLE_CHUNK_BYTES {
        tracing::warn!(
            camera_id = %camera_id,
            file_path,
            size_bytes = on_disk_size,
            "Discarding empty/garbage fragment, not indexing it as a real chunk",
        );
        std::fs::remove_file(&file_path).ok();
        let _ = chunk_event_tx.send(RecordingChunkEvent::Discarded {
            camera_id,
            file_path,
        });
        return;
    }

    let _ = chunk_event_tx.send(RecordingChunkEvent::Closed {
        camera_id,
        file_path,
        end_time: chrono::Utc::now(),
        size_bytes: on_disk_size as i64,
    });
}

/// Wall-clock timestamp prefix for a recording session.
/// [`ChunkNaming::refresh_session`] generates a new one on every reconnect so
/// chunk filenames never collide across sessions.
fn session_timestamp() -> String {
    chrono::Utc::now().format("%Y%m%dT%H%M%S").to_string()
}

/// Per-camera folder under the recording dir that holds that camera's chunks.
/// Uses the same `cam_<id>` naming as the thumbnail folders.
fn camera_recording_dir(base_dir: &std::path::Path, camera_id: Uuid) -> std::path::PathBuf {
    base_dir.join(format!("cam_{}", camera_id.as_simple()))
}

/// Chunk location pattern for a recording session, used only as the
/// `location` property's fallback if `format-location-full` returns `None`.
/// Real per-chunk paths come from [`chunk_location`], called from the naming
/// signal set up in `build_recording_branch`.
///
/// Example: `/var/recordings/cam_<id>/cam_<id>_20260509T143022_chunk%05d.mp4`
pub(crate) fn recording_location(base_dir: &std::path::Path, camera_id: Uuid) -> String {
    camera_recording_dir(base_dir, camera_id)
        .join(format!(
            "cam_{}_{}_chunk%05d.mp4",
            camera_id.as_simple(),
            session_timestamp()
        ))
        .to_string_lossy()
        .to_string()
}

/// The concrete path for one chunk from the session's timestamp prefix and
/// the fragment index, used by the `format-location-full` callback.
fn chunk_location(
    base_dir: &std::path::Path,
    camera_id: Uuid,
    session_ts: &str,
    fragment_id: u32,
) -> String {
    camera_recording_dir(base_dir, camera_id)
        .join(format!(
            "cam_{}_{}_chunk{:05}.mp4",
            camera_id.as_simple(),
            session_ts,
            fragment_id
        ))
        .to_string_lossy()
        .to_string()
}

// -- Tests --

/// A scratch dir under the system temp dir, removed on drop.
#[cfg(test)]
struct ScratchDir(std::path::PathBuf);

#[cfg(test)]
impl ScratchDir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("vms-media-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

#[cfg(test)]
impl Drop for ScratchDir {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).ok();
    }
}

#[cfg(test)]
mod reconnect_policy_tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn first_failure_uses_base_backoff() {
        let mut policy = ReconnectPolicy::new();
        match policy.on_failure() {
            WaitPlan::Backoff(d) => assert_eq!(d, ReconnectPolicy::BASE_BACKOFF),
            WaitPlan::CircuitOpen(_) => panic!("expected Backoff on the first failure"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_quick_failures_escalate_and_cap_backoff() {
        let mut policy = ReconnectPolicy::new();
        let expected = [2u64, 4, 8, 16, 32];
        for expected_secs in expected {
            match policy.on_failure() {
                WaitPlan::Backoff(d) => assert_eq!(d.as_secs(), expected_secs),
                WaitPlan::CircuitOpen(_) => panic!("should still be below the circuit threshold"),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn circuit_opens_after_threshold_failures_in_a_row() {
        let mut policy = ReconnectPolicy::new();
        for _ in 0..ReconnectPolicy::CIRCUIT_BREAKER_THRESHOLD {
            match policy.on_failure() {
                WaitPlan::Backoff(_) => {}
                WaitPlan::CircuitOpen(_) => panic!("circuit should still be closed"),
            }
        }
        match policy.on_failure() {
            WaitPlan::CircuitOpen(d) => assert_eq!(d, ReconnectPolicy::CIRCUIT_OPEN_COOLDOWN),
            WaitPlan::Backoff(_) => panic!("circuit should have opened by now"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn circuit_stays_open_on_repeated_quick_failures() {
        let mut policy = ReconnectPolicy::new();
        for _ in 0..=ReconnectPolicy::CIRCUIT_BREAKER_THRESHOLD {
            policy.on_failure();
        }
        // A probe attempt that fails again immediately (no stable uptime in
        // between) must not close the circuit.
        match policy.on_failure() {
            WaitPlan::CircuitOpen(_) => {}
            WaitPlan::Backoff(_) => panic!("circuit should stay open on a quick repeat failure"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stable_uptime_resets_backoff_and_failure_count() {
        let mut policy = ReconnectPolicy::new();
        policy.on_failure();
        policy.on_failure();
        policy.on_failure(); // backoff now escalated past base

        policy.record_attempt();
        tokio::time::advance(ReconnectPolicy::STABLE_UPTIME + Duration::from_secs(1)).await;

        match policy.on_failure() {
            WaitPlan::Backoff(d) => assert_eq!(d, ReconnectPolicy::BASE_BACKOFF),
            WaitPlan::CircuitOpen(_) => panic!("a stable run should have reset the circuit too"),
        }
        assert_eq!(policy.consecutive_failures(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn short_uptime_does_not_reset_backoff() {
        let mut policy = ReconnectPolicy::new();
        policy.on_failure(); // backoff -> 2s returned, escalates to 4s internally

        policy.record_attempt();
        tokio::time::advance(ReconnectPolicy::STABLE_UPTIME / 2).await;

        match policy.on_failure() {
            WaitPlan::Backoff(d) => assert_eq!(d.as_secs(), 4),
            WaitPlan::CircuitOpen(_) => panic!("should still be below the circuit threshold"),
        }
    }
}

#[cfg(test)]
mod monitor_tests {
    use super::*;

    /// On a current-thread runtime the monitor cannot run between the two
    /// errors, so the second one is still queued when it stops the pipeline.
    #[tokio::test]
    async fn an_error_of_the_stopped_session_does_not_end_the_next_one() {
        gstreamer::init().unwrap();
        let pipeline = gstreamer::parse::launch("fakesrc is-live=true ! fakesink")
            .unwrap()
            .downcast::<gstreamer::Pipeline>()
            .unwrap();
        pipeline.set_state(gstreamer::State::Playing).unwrap();
        let dir = std::env::temp_dir().join(format!("vms-monitor-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let chunk = dir.join("chunk.mp4").to_str().unwrap().to_owned();
        std::fs::write(&chunk, vec![0; 4096]).unwrap();
        let (chunk_tx, mut chunk_rx) = mpsc::unbounded_channel();
        let (live_tx, mut live_rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let camera_id = Uuid::new_v4();
        let monitor = spawn_monitor(
            camera_id,
            pipeline.clone(),
            ChunkNaming::new(),
            dir.clone(),
            4,
            Duration::from_secs(60),
            chunk_tx,
            live_tx,
            shutdown_rx,
        );
        tokio::time::sleep(Duration::from_millis(200)).await;

        for text in ["first", "second"] {
            gstreamer::element_error!(pipeline, gstreamer::ResourceError::Write, ("{}", text));
        }
        let closed = gstreamer::Structure::builder("splitmuxsink-fragment-closed")
            .field("location", &chunk)
            .build();
        pipeline
            .post_message(gstreamer::message::Element::new(closed))
            .unwrap();

        let restarted = tokio::time::timeout(Duration::from_secs(20), live_rx.recv()).await;
        assert_eq!(restarted, Ok(Some(camera_id)), "never restarted");
        let again = tokio::time::timeout(Duration::from_secs(6), live_rx.recv()).await;
        assert!(again.is_err(), "the pipeline was restarted twice");
        assert_eq!(pipeline.current_state(), gstreamer::State::Playing);
        assert!(
            matches!(
                chunk_rx.try_recv(),
                Ok(RecordingChunkEvent::Closed { file_path, .. }) if file_path == chunk
            ),
            "the stopped session's chunk was not indexed"
        );

        shutdown_tx.send(()).unwrap();
        monitor.await.unwrap();
        std::fs::remove_dir_all(&dir).ok();
    }
}

#[cfg(test)]
mod wait_for_pipeline_null_tests {
    use super::*;

    #[test]
    fn succeeds_once_the_pipeline_has_actually_reached_null() {
        gstreamer::init().ok();
        let pipeline = gstreamer::Pipeline::new();
        // A freshly constructed pipeline starts in Null already, but go
        // through Ready first so this exercises a real transition, not a
        // no-op.
        pipeline.set_state(gstreamer::State::Ready).ok();
        pipeline.set_state(gstreamer::State::Null).ok();

        assert!(wait_for_pipeline_null(&pipeline).is_ok());
    }
}

#[cfg(test)]
mod config_interval_tests {
    use super::*;

    #[test]
    fn sets_config_interval_on_a_parser_that_supports_it() {
        gstreamer::init().ok();
        let parse = gstreamer::ElementFactory::make("h264parse")
            .build()
            .expect("h264parse should be available");

        set_config_interval_if_supported(&parse);

        let value: i32 = parse.property("config-interval");
        assert_eq!(value, -1);
    }

    #[test]
    fn skips_a_parser_with_no_such_property() {
        gstreamer::init().ok();
        let parse = gstreamer::ElementFactory::make("jpegparse")
            .build()
            .expect("jpegparse should be available");

        // Must not panic or error: jpegparse has no config-interval property.
        set_config_interval_if_supported(&parse);
    }
}

#[cfg(test)]
mod byte_stream_caps_tests {
    use super::*;

    #[test]
    fn h264_and_h265_get_byte_stream_caps_mime() {
        assert_eq!(
            codec_for("H264").unwrap().parse_caps_mime,
            Some("video/x-h264")
        );
        assert_eq!(
            codec_for("H265").unwrap().parse_caps_mime,
            Some("video/x-h265")
        );
    }

    #[test]
    fn jpeg_and_av1_have_no_byte_stream_distinction() {
        assert_eq!(codec_for("JPEG").unwrap().parse_caps_mime, None);
        assert_eq!(codec_for("AV1").unwrap().parse_caps_mime, None);
    }

    #[test]
    fn byte_stream_au_caps_has_the_expected_fields() {
        gstreamer::init().ok();
        let caps = byte_stream_au_caps("video/x-h264");
        let s = caps.structure(0).unwrap();
        assert_eq!(s.get::<&str>("stream-format").unwrap(), "byte-stream");
        assert_eq!(s.get::<&str>("alignment").unwrap(), "au");
    }
}

#[cfg(test)]
mod recording_branch_avc_bridge_tests {
    use super::*;

    /// `splitmuxsink`'s muxer only accepts H264/H265 as avc/avc3, while the
    /// shared parser forces byte-stream onto `tee` for `extract_clip`, so
    /// `build_recording_branch` must add its own converting parser.
    #[test]
    fn build_recording_branch_adds_a_recparse_for_h264() {
        gstreamer::init().ok();
        let naming = ChunkNaming::new();
        *naming.codec.lock().unwrap() = Some("H264".into());
        let (tx, _rx) = mpsc::unbounded_channel();
        let dir = ScratchDir::new();
        let (_queue, recparse, _splitmux) =
            build_recording_branch(Uuid::new_v4(), &dir.0, 60, &naming, &tx).unwrap();
        assert!(recparse.is_some(), "H264 must get a converting recparse");
        assert_eq!(recparse.unwrap().factory().unwrap().name(), "h264parse");
    }

    #[test]
    fn build_recording_branch_has_no_recparse_when_codec_is_unknown() {
        gstreamer::init().ok();
        let naming = ChunkNaming::new();
        let (tx, _rx) = mpsc::unbounded_channel();
        let dir = ScratchDir::new();
        let (_queue, recparse, _splitmux) =
            build_recording_branch(Uuid::new_v4(), &dir.0, 60, &naming, &tx).unwrap();
        assert!(recparse.is_none());
    }

    /// Linking `queue` straight into `splitmuxsink` fails once `tee`'s feed
    /// is fixed to byte-stream/au, because `mp4mux` cannot mux byte-stream
    /// H264. Going through a converting `recparse` must succeed.
    #[test]
    fn recording_branch_links_end_to_end_despite_byte_stream_tee_feed() {
        gstreamer::init().ok();

        let camera_id = Uuid::new_v4();
        let pipeline = gstreamer::Pipeline::new();
        let tee = gstreamer::ElementFactory::make("tee")
            .name(tee_name(camera_id))
            .build()
            .unwrap();
        pipeline.add(&tee).unwrap();

        // Fix tee's sink to byte-stream/au, same as the live video chain does.
        let upstream = gstreamer::ElementFactory::make("capsfilter")
            .property("caps", byte_stream_au_caps("video/x-h264"))
            .build()
            .unwrap();
        pipeline.add(&upstream).unwrap();
        upstream.link(&tee).unwrap();

        let naming = ChunkNaming::new();
        *naming.codec.lock().unwrap() = Some("H264".into());
        let (tx, _rx) = mpsc::unbounded_channel();
        let scratch = ScratchDir::new();
        let dir = scratch.0.clone();

        attach_recording_branch(camera_id, &pipeline, &naming, &tx, &dir, 60)
            .expect("recording branch must link even though tee's feed is byte-stream/au");
        assert!(is_recording_attached(camera_id, &pipeline));
    }
}

#[cfg(test)]
mod attach_tests {
    use super::*;

    fn pipeline_with_tee(camera_id: Uuid) -> gstreamer::Pipeline {
        pipeline_with_tee_for(camera_id, "video/x-h264")
    }

    /// A pipeline whose tee takes byte-stream access units of `media_type`.
    fn pipeline_with_tee_for(camera_id: Uuid, media_type: &str) -> gstreamer::Pipeline {
        gstreamer::init().ok();
        let pipeline = gstreamer::Pipeline::new();
        let tee = gstreamer::ElementFactory::make("tee")
            .name(tee_name(camera_id))
            .build()
            .unwrap();
        let upstream = gstreamer::ElementFactory::make("capsfilter")
            .property("caps", byte_stream_au_caps(media_type))
            .build()
            .unwrap();
        pipeline.add_many([&upstream, &tee]).unwrap();
        upstream.link(&tee).unwrap();
        pipeline
    }

    #[test]
    fn live_tee_tolerates_having_no_consumers() {
        gstreamer::init().ok();
        let (pipeline, _) = build_camera_stream(Uuid::new_v4(), "rtsp://127.0.0.1:1/x").unwrap();
        let tee = pipeline
            .iterate_elements()
            .into_iter()
            .flatten()
            .find(|e| e.factory().is_some_and(|f| f.name() == "tee"))
            .unwrap();
        assert!(tee.property::<bool>("allow-not-linked"));
    }

    #[test]
    fn concurrent_attaches_leave_exactly_one_recording_branch() {
        let camera_id = Uuid::new_v4();
        let pipeline = pipeline_with_tee(camera_id);
        let naming = ChunkNaming::new();
        *naming.codec.lock().unwrap() = Some("H264".into());
        let (tx, _rx) = mpsc::unbounded_channel();
        let scratch = ScratchDir::new();
        let dir = scratch.0.clone();

        let results: Vec<_> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    s.spawn(|| {
                        attach_recording_branch(camera_id, &pipeline, &naming, &tx, &dir, 60)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        assert!(results.iter().all(Result::is_ok), "{results:?}");
        let tee = pipeline.by_name(&tee_name(camera_id)).unwrap();
        assert_eq!(tee.src_pads().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn codec_wait_fails_when_the_stream_never_connects() {
        gstreamer::init().ok();
        let camera_id = Uuid::new_v4();
        let pipeline = gstreamer::Pipeline::new();
        let tee = gstreamer::ElementFactory::make("tee")
            .name(tee_name(camera_id))
            .build()
            .unwrap();
        pipeline.add(&tee).unwrap();

        assert!(wait_for_codec_wired(&pipeline, camera_id).await.is_err());
    }

    /// A live H264 source at 20 fps with a keyframe every 2 s feeding the
    /// camera's tee, plus a counter of buffers that reach the tee and a
    /// channel that fires on the first keyframe.
    fn live_gop_pipeline(
        camera_id: Uuid,
    ) -> (
        gstreamer::Pipeline,
        Arc<std::sync::atomic::AtomicU64>,
        std::sync::mpsc::Receiver<()>,
    ) {
        live_gop_pipeline_from(
            camera_id,
            "videotestsrc is-live=true ! video/x-raw,width=320,height=240,framerate=20/1 \
             ! openh264enc complexity=low gop-size=40 ! h264parse",
        )
    }

    /// [`live_gop_pipeline`] with the source given as a launch description.
    fn live_gop_pipeline_from(
        camera_id: Uuid,
        source: &str,
    ) -> (
        gstreamer::Pipeline,
        Arc<std::sync::atomic::AtomicU64>,
        std::sync::mpsc::Receiver<()>,
    ) {
        live_gop_pipeline_for(camera_id, source, "video/x-h264")
    }

    /// [`live_gop_pipeline_from`] for a `source` that produces `media_type`.
    fn live_gop_pipeline_for(
        camera_id: Uuid,
        source: &str,
        media_type: &str,
    ) -> (
        gstreamer::Pipeline,
        Arc<std::sync::atomic::AtomicU64>,
        std::sync::mpsc::Receiver<()>,
    ) {
        gstreamer::init().ok();
        // Only the source's output is ghosted, so a demuxer inside it can still
        // link its pads once they appear.
        let src = gstreamer::parse::bin_from_description(source, false).unwrap();
        let out = src.find_unlinked_pad(gstreamer::PadDirection::Src).unwrap();
        src.add_pad(&gstreamer::GhostPad::with_target(&out).unwrap())
            .unwrap();
        let pipeline = pipeline_with_tee_for(camera_id, media_type);
        let tee = pipeline.by_name(&tee_name(camera_id)).unwrap();
        tee.set_property("allow-not-linked", true);
        let caps_filter = tee
            .static_pad("sink")
            .unwrap()
            .peer()
            .unwrap()
            .parent_element()
            .unwrap();
        pipeline.add(&src).unwrap();
        src.link(&caps_filter).unwrap();

        let count = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (key_tx, key_rx) = std::sync::mpsc::sync_channel(1);
        let count_in_probe = count.clone();
        let tee_sink = pipeline
            .by_name(&tee_name(camera_id))
            .unwrap()
            .static_pad("sink")
            .unwrap();
        tee_sink.add_probe(gstreamer::PadProbeType::BUFFER, move |_, info| {
            count_in_probe.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(buf) = info.buffer() {
                if !buf.flags().contains(gstreamer::BufferFlags::DELTA_UNIT) {
                    let _ = key_tx.try_send(());
                }
            }
            gstreamer::PadProbeReturn::Ok
        });
        (pipeline, count, key_rx)
    }

    /// Recording waits for a full GOP before it prerolls. A restream branch
    /// attached in that window must still run, or its queue fills and blocks
    /// the tee for good.
    #[test]
    fn branches_attached_while_recording_prerolls_keep_the_tee_flowing() {
        let camera_id = Uuid::new_v4();
        let (pipeline, count, key_rx) = live_gop_pipeline(camera_id);
        pipeline.set_state(gstreamer::State::Playing).unwrap();
        key_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        // Skip the first keyframe so the next one comes a full GOP later.
        let _ = key_rx.try_recv();
        key_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        let naming = ChunkNaming::new();
        *naming.codec.lock().unwrap() = Some("H264".into());
        let (tx, _rx) = mpsc::unbounded_channel();
        let scratch = ScratchDir::new();
        attach_recording_branch(camera_id, &pipeline, &naming, &tx, &scratch.0, 60).unwrap();
        let mounts = gstreamer_rtsp_server::RTSPMountPoints::new();
        let _bridge = crate::restream_bridge::attach(
            &pipeline,
            &tee_name(camera_id),
            camera_id,
            "restream",
            &mounts,
            "/test",
            "H264",
        )
        .unwrap();

        std::thread::sleep(Duration::from_secs(4));
        let before = count.load(std::sync::atomic::Ordering::SeqCst);
        std::thread::sleep(Duration::from_secs(2));
        let after = count.load(std::sync::atomic::Ordering::SeqCst);
        pipeline.set_state(gstreamer::State::Null).unwrap();
        assert!(
            after - before >= 20,
            "tee stalled: {before} -> {after} buffers"
        );
    }

    /// Counts buffers crossing the named element's `pad`.
    fn count_buffers(
        pipeline: &gstreamer::Pipeline,
        name: &str,
        pad: &str,
    ) -> Arc<std::sync::atomic::AtomicU64> {
        let count = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let in_probe = count.clone();
        let src = pipeline.by_name(name).unwrap().static_pad(pad).unwrap();
        src.add_probe(gstreamer::PadProbeType::BUFFER, move |_, _| {
            in_probe.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            gstreamer::PadProbeReturn::Ok
        });
        count
    }

    /// A ring buffer whose lock is held, as `extract_clip` holds it while it
    /// copies, must not stall the tee, recording or the restream, and its
    /// branch picks up again at a keyframe once the lock is released.
    #[test]
    fn a_blocked_ring_buffer_does_not_stall_the_other_branches() {
        use std::sync::atomic::Ordering::SeqCst;

        let camera_id = Uuid::new_v4();
        let (pipeline, tee_count, key_rx) = live_gop_pipeline(camera_id);
        pipeline.set_state(gstreamer::State::Playing).unwrap();
        key_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        let naming = ChunkNaming::new();
        *naming.codec.lock().unwrap() = Some("H264".into());
        let (tx, _rx) = mpsc::unbounded_channel();
        let scratch = ScratchDir::new();
        attach_recording_branch(camera_id, &pipeline, &naming, &tx, &scratch.0, 60).unwrap();
        let mounts = gstreamer_rtsp_server::RTSPMountPoints::new();
        let _bridge = crate::restream_bridge::attach(
            &pipeline,
            &tee_name(camera_id),
            camera_id,
            "restream",
            &mounts,
            "/test",
            "H264",
        )
        .unwrap();
        let ring = Arc::new(std::sync::Mutex::new(crate::ring_buffer::RingBuffer::new(
            Duration::from_secs(60),
        )));
        crate::ring_buffer_branch::attach(&pipeline, camera_id, ring.clone()).unwrap();

        let rec_count = count_buffers(&pipeline, &recqueue_name(camera_id), "src");
        let restream_count = count_buffers(
            &pipeline,
            &format!("cam_{}_restreamsink", camera_id.as_simple()),
            "sink",
        );
        std::thread::sleep(Duration::from_secs(2));

        let lock = ring.lock().unwrap();
        let frames_before = lock.len();
        let counts = || {
            [
                tee_count.load(SeqCst),
                rec_count.load(SeqCst),
                restream_count.load(SeqCst),
            ]
        };
        std::thread::sleep(Duration::from_secs(4));
        let start = counts();
        std::thread::sleep(Duration::from_secs(3));
        let end = counts();
        drop(lock);
        std::thread::sleep(Duration::from_secs(5));

        let frames = {
            let ring = ring.lock().unwrap();
            ring.extract(60, 0, ring.latest_pts().unwrap())
        };
        pipeline.set_state(gstreamer::State::Null).unwrap();

        for (name, (start, end)) in ["tee", "recording", "restream"]
            .iter()
            .zip(start.iter().zip(end.iter()))
        {
            assert!(
                end - start >= 40,
                "{name} stalled: {start} -> {end} buffers"
            );
        }
        let from_lock = &frames[frames_before - 1..];
        let gap = from_lock
            .windows(2)
            .position(|w| w[1].pts - w[0].pts > Duration::from_millis(75))
            .expect("the ring buffer branch dropped no frames while blocked");
        assert!(
            from_lock[gap + 1].is_keyframe,
            "the ring buffer branch resumed on a delta frame"
        );
        assert!(
            from_lock.len() > gap + 20,
            "the ring buffer branch did not resume"
        );
        let dropped = crate::branch_drop::branch_dropped_frames()
            .with_label_values(&[camera_id.to_string().as_str(), "ring_buffer"])
            .get();
        assert!(dropped > 0, "no ring buffer drops were counted");
    }

    /// Sends one RTSP request on `stream` and returns the response headers
    /// and body.
    fn rtsp_request(stream: &mut std::net::TcpStream, request: &str) -> (String, String) {
        use std::io::{Read, Write};
        stream.write_all(request.as_bytes()).unwrap();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            head.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&head).into_owned();
        let length = head
            .lines()
            .find_map(|l| l.strip_prefix("Content-Length:"))
            .map_or(0, |v| v.trim().parse().unwrap());
        let mut body = vec![0u8; length];
        stream.read_exact(&mut body).unwrap();
        (head, String::from_utf8_lossy(&body).into_owned())
    }

    /// Connects to `url` over RTSP with TCP-interleaved transport and a small
    /// receive buffer, up to the SETUP response. Returns the connection and the
    /// session id.
    fn rtsp_setup(port: u16, url: &str) -> (std::net::TcpStream, String) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut stream = runtime.block_on(async {
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            socket.set_recv_buffer_size(64 * 1024).unwrap();
            let stream = socket.connect(([127, 0, 0, 1], port).into()).await.unwrap();
            stream.into_std().unwrap()
        });
        stream.set_nonblocking(false).unwrap();

        let (_, sdp) = rtsp_request(
            &mut stream,
            &format!("DESCRIBE {url} RTSP/1.0\r\nCSeq: 1\r\nAccept: application/sdp\r\n\r\n"),
        );
        let control = sdp
            .lines()
            .filter_map(|l| l.strip_prefix("a=control:"))
            .find(|c| c.contains("stream"))
            .unwrap_or("stream=0")
            .to_owned();
        let (head, _) = rtsp_request(
            &mut stream,
            &format!(
                "SETUP {url}/{control} RTSP/1.0\r\nCSeq: 2\r\n\
                 Transport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n"
            ),
        );
        let session = head
            .lines()
            .find_map(|l| l.strip_prefix("Session:"))
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .trim()
            .to_owned();
        (stream, session)
    }

    /// Starts playback of a session from [`rtsp_setup`]. The caller reads the
    /// media.
    fn rtsp_start(stream: &mut std::net::TcpStream, url: &str, session: &str) {
        use std::io::Write;
        stream
            .write_all(
                format!("PLAY {url} RTSP/1.0\r\nCSeq: 3\r\nSession: {session}\r\n\r\n").as_bytes(),
            )
            .unwrap();
    }

    /// Connects to `url` and starts playback.
    fn rtsp_play(port: u16, url: &str) -> std::net::TcpStream {
        let (mut stream, session) = rtsp_setup(port, url);
        rtsp_start(&mut stream, url, &session);
        stream
    }

    /// A live source pipeline restreamed at `/test` on a local RTSP server.
    struct TestRestream {
        camera_id: Uuid,
        pipeline: gstreamer::Pipeline,
        tee_bytes: Arc<std::sync::atomic::AtomicU64>,
        main_loop: glib::MainLoop,
        loop_thread: Option<std::thread::JoinHandle<()>>,
        _server: gstreamer_rtsp_server::RTSPServer,
        appsrc: Arc<std::sync::Mutex<Option<gstreamer_app::AppSrc>>>,
        /// PTS of every buffer leaving the media's appsrc.
        pushed: Arc<std::sync::Mutex<Vec<Duration>>>,
        port: u16,
        url: String,
    }

    impl TestRestream {
        /// 20 fps with a keyframe every second, at about `kbps`.
        fn new(kbps: u32, branch_suffix: &str) -> Self {
            Self::from_source(
                &format!(
                    "videotestsrc is-live=true pattern=snow ! video/x-raw,width=320,height=240,framerate=20/1 \
                     ! openh264enc complexity=low gop-size=20 rate-control=bitrate bitrate={kbps}000 qp-min=1 \
                     ! h264parse"
                ),
                "video/x-h264",
                "H264",
                branch_suffix,
            )
        }

        /// A restream of `source`, which produces `media_type` in `codec`.
        fn from_source(source: &str, media_type: &str, codec: &str, branch_suffix: &str) -> Self {
            use gstreamer_rtsp_server::prelude::*;
            use std::sync::atomic::Ordering::SeqCst;

            let camera_id = Uuid::new_v4();
            let (pipeline, _, key_rx) = live_gop_pipeline_for(camera_id, source, media_type);
            let tee_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let counted = tee_bytes.clone();
            let tee = pipeline.by_name(&tee_name(camera_id)).unwrap();
            tee.static_pad("sink").unwrap().add_probe(
                gstreamer::PadProbeType::BUFFER,
                move |_, info| {
                    counted.fetch_add(info.buffer().unwrap().size() as u64, SeqCst);
                    gstreamer::PadProbeReturn::Ok
                },
            );
            pipeline.set_state(gstreamer::State::Playing).unwrap();
            key_rx.recv_timeout(Duration::from_secs(10)).unwrap();

            let context = glib::MainContext::new();
            let main_loop = glib::MainLoop::new(Some(&context), false);
            let server = gstreamer_rtsp_server::RTSPServer::new();
            server.set_address("127.0.0.1");
            server.set_service("0");
            let mounts = server.mount_points().unwrap();
            server.attach(Some(&context)).unwrap();
            let loop_thread = {
                let main_loop = main_loop.clone();
                std::thread::spawn(move || main_loop.run())
            };
            crate::restream_bridge::attach(
                &pipeline,
                &tee_name(camera_id),
                camera_id,
                branch_suffix,
                &mounts,
                "/test",
                codec,
            )
            .unwrap();

            let appsrc: Arc<std::sync::Mutex<Option<gstreamer_app::AppSrc>>> = Arc::default();
            let pushed: Arc<std::sync::Mutex<Vec<Duration>>> = Arc::default();
            let (appsrc_slot, pts_log) = (appsrc.clone(), pushed.clone());
            mounts
                .match_("/test")
                .0
                .connect_media_configure(move |_, media| {
                    let bin = media.element().downcast::<gstreamer::Bin>().unwrap();
                    let src = bin.by_name("src").unwrap();
                    let pts_log = pts_log.clone();
                    src.static_pad("src").unwrap().add_probe(
                        gstreamer::PadProbeType::BUFFER,
                        move |_, info| {
                            let pts = info.buffer().unwrap().pts().unwrap();
                            pts_log
                                .lock()
                                .unwrap()
                                .push(Duration::from_nanos(pts.nseconds()));
                            gstreamer::PadProbeReturn::Ok
                        },
                    );
                    *appsrc_slot.lock().unwrap() = src.downcast().ok();
                });

            let port = server.bound_port() as u16;
            Self {
                camera_id,
                pipeline,
                tee_bytes,
                main_loop,
                loop_thread: Some(loop_thread),
                _server: server,
                appsrc,
                pushed,
                port,
                url: format!("rtsp://127.0.0.1:{port}/test"),
            }
        }

        /// Bytes the media's appsrc holds and its limit.
        fn backlog(&self) -> (u64, u64) {
            let appsrc = self.appsrc.lock().unwrap();
            let appsrc = appsrc.as_ref().unwrap();
            (appsrc.current_level_bytes(), appsrc.max_bytes())
        }

        fn dropped(&self, branch_suffix: &str) -> u64 {
            crate::branch_drop::branch_dropped_frames()
                .with_label_values(&[self.camera_id.to_string().as_str(), branch_suffix])
                .get()
        }
    }

    impl Drop for TestRestream {
        fn drop(&mut self) {
            self.pipeline.set_state(gstreamer::State::Null).ok();
            self.main_loop.quit();
            if let Some(thread) = self.loop_thread.take() {
                thread.join().ok();
            }
        }
    }

    /// Reads and discards `stream` until it closes.
    fn drain(mut stream: std::net::TcpStream) -> std::thread::JoinHandle<()> {
        use std::io::Read;
        std::thread::spawn(move || {
            let mut buf = vec![0u8; 64 * 1024];
            while !matches!(stream.read(&mut buf), Ok(0) | Err(_)) {}
        })
    }

    /// Splits an RTSP connection's byte stream into interleaved packets,
    /// skipping RTSP responses, which carry no body here.
    #[derive(Default)]
    struct Interleaved {
        buf: Vec<u8>,
    }

    impl Interleaved {
        /// Adds `data` and returns every complete packet as (channel, bytes).
        fn feed(&mut self, data: &[u8]) -> Vec<(u8, Vec<u8>)> {
            self.buf.extend_from_slice(data);
            let mut packets = Vec::new();
            loop {
                if self.buf.first() == Some(&b'$') && self.buf.len() >= 4 {
                    let len = usize::from(u16::from_be_bytes([self.buf[2], self.buf[3]]));
                    if self.buf.len() < 4 + len {
                        break;
                    }
                    packets.push((self.buf[1], self.buf[4..4 + len].to_vec()));
                    self.buf.drain(..4 + len);
                } else if self.buf.starts_with(b"RTSP") {
                    let Some(end) = self.buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                        break;
                    };
                    self.buf.drain(..end + 4);
                } else {
                    break;
                }
            }
            packets
        }
    }

    /// Whether an RTP packet starts or carries an H.264 or H.265 keyframe, from
    /// the type of its (first) NAL unit.
    fn is_keyframe_packet(rtp: &[u8], h265: bool) -> bool {
        let p = &rtp[12 + 4 * usize::from(rtp[0] & 0x0f)..];
        if h265 {
            let nal = match (p[0] >> 1) & 0x3f {
                48 => (p[4] >> 1) & 0x3f,
                49 => p[2] & 0x3f,
                t => t,
            };
            matches!(nal, 19 | 20 | 32 | 33)
        } else {
            let nal = match p[0] & 0x1f {
                24 => p[3] & 0x1f,
                28 => p[1] & 0x1f,
                t => t,
            };
            matches!(nal, 5 | 7)
        }
    }

    /// Connects to `url`, plays it, and returns how long the first keyframe
    /// took to arrive from the moment of connecting, with the connection.
    fn time_to_keyframe(port: u16, url: &str, h265: bool) -> (Duration, std::net::TcpStream) {
        use std::io::Read;

        let start = std::time::Instant::now();
        let mut stream = rtsp_play(port, url);
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut parser = Interleaved::default();
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = stream.read(&mut buf).unwrap();
            assert!(n > 0, "the restream closed before a keyframe");
            for (channel, packet) in parser.feed(&buf[..n]) {
                if channel == 0 && packet.len() > 14 && is_keyframe_packet(&packet, h265) {
                    return (start.elapsed(), stream);
                }
            }
        }
    }

    /// Reads `stream` on a thread, unless paused, counting the bytes and noting
    /// when each video frame ends. Dropping it closes the connection.
    struct CountingReader {
        stream: std::net::TcpStream,
        reading: Arc<std::sync::atomic::AtomicBool>,
        received: Arc<std::sync::atomic::AtomicU64>,
        frames: Arc<std::sync::Mutex<Vec<std::time::Instant>>>,
        thread: Option<std::thread::JoinHandle<()>>,
    }

    impl CountingReader {
        fn new(stream: std::net::TcpStream) -> Self {
            use std::io::Read;
            use std::sync::atomic::Ordering::SeqCst;

            let reading = Arc::new(std::sync::atomic::AtomicBool::new(true));
            let received = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let frames: Arc<std::sync::Mutex<Vec<std::time::Instant>>> = Arc::default();
            let thread = {
                let (reading, received, frames) =
                    (reading.clone(), received.clone(), frames.clone());
                let mut stream = stream.try_clone().unwrap();
                std::thread::spawn(move || {
                    let mut buf = vec![0u8; 64 * 1024];
                    let mut parser = Interleaved::default();
                    loop {
                        if !reading.load(SeqCst) {
                            std::thread::sleep(Duration::from_millis(10));
                            continue;
                        }
                        let n = match stream.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => n,
                        };
                        received.fetch_add(n as u64, SeqCst);
                        let now = std::time::Instant::now();
                        for (channel, packet) in parser.feed(&buf[..n]) {
                            // The RTP marker bit ends a frame.
                            if channel == 0 && packet.len() >= 12 && packet[1] & 0x80 != 0 {
                                frames.lock().unwrap().push(now);
                            }
                        }
                    }
                })
            };
            Self {
                stream,
                reading,
                received,
                frames,
                thread: Some(thread),
            }
        }

        fn received(&self) -> u64 {
            self.received.load(std::sync::atomic::Ordering::SeqCst)
        }

        fn set_reading(&self, reading: bool) {
            self.reading
                .store(reading, std::sync::atomic::Ordering::SeqCst);
        }

        /// When each frame received since `since` ended.
        fn frames_since(&self, since: std::time::Instant) -> Vec<std::time::Instant> {
            self.frames
                .lock()
                .unwrap()
                .iter()
                .copied()
                .filter(|at| *at >= since)
                .collect()
        }
    }

    impl Drop for CountingReader {
        fn drop(&mut self) {
            self.set_reading(true);
            self.stream.shutdown(std::net::Shutdown::Both).ok();
            if let Some(thread) = self.thread.take() {
                thread.join().ok();
            }
        }
    }

    /// Viewers that connect mid-GOP get a keyframe at once, without waiting for
    /// the camera's next one 4 s later.
    fn new_viewers_get_a_keyframe_at_once(source: &str, media_type: &str, codec: &str) {
        let restream = TestRestream::from_source(source, media_type, codec, "restream");
        std::thread::sleep(Duration::from_millis(5200));
        let mut waits = Vec::new();
        for _ in 0..3 {
            let (wait, stream) = time_to_keyframe(restream.port, &restream.url, codec == "H265");
            waits.push(wait);
            stream.shutdown(std::net::Shutdown::Both).ok();
            std::thread::sleep(Duration::from_millis(700));
        }

        assert!(
            waits.iter().all(|w| *w < Duration::from_millis(500)),
            "time to the first keyframe: {waits:?}"
        );
    }

    #[test]
    fn a_new_h264_restream_viewer_gets_a_keyframe_at_once() {
        new_viewers_get_a_keyframe_at_once(
            "videotestsrc is-live=true pattern=ball ! video/x-raw,width=320,height=240,framerate=20/1 \
             ! openh264enc complexity=low gop-size=80 scene-change-detection=false \
             ! h264parse config-interval=-1",
            "video/x-h264",
            "H264",
        );
    }

    /// The H.265 source replays a 15 s fixture with a keyframe every 80
    /// frames at 20 fps, in real time, so no H.265 encoder is needed.
    #[test]
    fn a_new_h265_restream_viewer_gets_a_keyframe_at_once() {
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/h265_160x120_gop80.mp4");
        new_viewers_get_a_keyframe_at_once(
            &format!(
                "filesrc location={} ! qtdemux ! h265parse config-interval=-1 \
                 ! video/x-h265,stream-format=byte-stream,alignment=au ! identity sync=true",
                fixture.display()
            ),
            "video/x-h265",
            "H265",
        );
    }

    /// Two viewers keep getting every frame while other viewers join and leave
    /// and one stops reading.
    #[test]
    fn restream_viewers_are_not_stalled_by_others_joining_leaving_or_stalling() {
        let restream = TestRestream::new(2000, "restream");
        let steady: Vec<_> = (0..2)
            .map(|_| CountingReader::new(rtsp_play(restream.port, &restream.url)))
            .collect();
        std::thread::sleep(Duration::from_secs(2));

        let from = std::time::Instant::now();
        let stalled = CountingReader::new(rtsp_play(restream.port, &restream.url));
        stalled.set_reading(false);
        for _ in 0..3 {
            let joined = CountingReader::new(rtsp_play(restream.port, &restream.url));
            std::thread::sleep(Duration::from_secs(1));
            drop(joined);
            std::thread::sleep(Duration::from_secs(1));
        }
        std::thread::sleep(Duration::from_secs(2));
        drop(stalled);
        std::thread::sleep(Duration::from_secs(2));
        let watched = from.elapsed();

        for (i, viewer) in steady.iter().enumerate() {
            let frames = viewer.frames_since(from);
            let gap = frames.windows(2).map(|w| w[1] - w[0]).max();
            assert!(
                gap < Some(Duration::from_millis(400)),
                "viewer {i} went {gap:?} without a frame"
            );
            assert!(
                frames.len() as f64 > watched.as_secs_f64() * 20.0 * 0.9,
                "viewer {i} got {} frames in {watched:?}",
                frames.len()
            );
        }
    }

    /// A viewer that starts playing long after it connected gets every frame,
    /// and the appsrc goes back to its 2 s limit.
    fn late_viewer_loses_no_frames(branch_suffix: &str) {
        use std::sync::atomic::Ordering::SeqCst;

        let restream = TestRestream::new(2000, branch_suffix);
        let start = (std::time::Instant::now(), restream.tee_bytes.load(SeqCst));
        let (mut stream, session) = rtsp_setup(restream.port, &restream.url);
        std::thread::sleep(Duration::from_secs(6));
        let (connecting_level, _) = restream.backlog();

        rtsp_start(&mut stream, &restream.url, &session);
        let reader = drain(stream.try_clone().unwrap());
        std::thread::sleep(Duration::from_secs(4));
        let (level, limit) = restream.backlog();
        let rate = (restream.tee_bytes.load(SeqCst) - start.1) / start.0.elapsed().as_secs();
        let dropped = restream.dropped(branch_suffix);
        let pushed = restream.pushed.lock().unwrap().clone();
        stream.shutdown(std::net::Shutdown::Both).ok();
        reader.join().unwrap();

        assert!(
            connecting_level > rate * 3,
            "only {connecting_level} bytes were queued before PLAY at {rate} B/s"
        );
        assert_eq!(dropped, 0, "frames were dropped before the viewer played");
        assert!(pushed.len() > 160, "only {} frames were sent", pushed.len());
        let gap = pushed.windows(2).map(|w| w[1].saturating_sub(w[0])).max();
        assert!(
            gap < Some(Duration::from_millis(500)),
            "frames are missing: {gap:?}"
        );
        assert!(level < rate, "{level} bytes are still queued");
        assert!(
            limit < rate * 4,
            "the limit stayed at {limit} bytes at {rate} B/s"
        );
    }

    #[test]
    fn a_late_main_restream_viewer_loses_no_frames() {
        late_viewer_loses_no_frames("restream");
    }

    #[test]
    fn a_late_sub_restream_viewer_loses_no_frames() {
        late_viewer_loses_no_frames("subrestream");
    }

    /// The port in an `rtsp://host:port/path` URL.
    fn url_port(url: &str) -> u16 {
        let authority = url.trim_start_matches("rtsp://").split('/').next().unwrap();
        authority.rsplit_once(':').unwrap().1.parse().unwrap()
    }

    /// Connects to `url`, plays, and returns how long PLAY took to be sent along
    /// with the connection.
    fn timed_play(port: u16, url: &str) -> (Duration, std::net::TcpStream) {
        let start = std::time::Instant::now();
        let stream = rtsp_play(port, url);
        (start.elapsed(), stream)
    }

    /// Viewers of four cameras that connect at once wait for one keyframe at
    /// most, and none of them loses a frame.
    #[test]
    fn simultaneous_restream_viewers_lose_no_frames() {
        use crate::restream::{RestreamServer, StreamQuality};

        gstreamer::init().unwrap();
        let server = RestreamServer::new(
            "127.0.0.1:0",
            None,
            None,
            crate::MediaConfig::default().rtsp_client_threads,
        )
        .unwrap();

        let mut cameras = Vec::new();
        for _ in 0..4 {
            let camera_id = Uuid::new_v4();
            let (pipeline, _, key_rx) = live_gop_pipeline_from(
                camera_id,
                "videotestsrc is-live=true pattern=snow ! video/x-raw,width=160,height=120,framerate=10/1 \
                 ! openh264enc complexity=low gop-size=40 rate-control=bitrate bitrate=300000 qp-min=1 \
                 ! h264parse",
            );
            pipeline.set_state(gstreamer::State::Playing).unwrap();
            key_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            server
                .start_restream(
                    camera_id,
                    StreamQuality::Main,
                    &pipeline,
                    &tee_name(camera_id),
                    "H264",
                )
                .unwrap();
            let url = server.restream_url(camera_id, StreamQuality::Main).unwrap();
            cameras.push((camera_id, pipeline, url));
        }
        let port = url_port(&cameras[0].2);

        let viewers: Vec<_> = cameras
            .iter()
            .map(|(_, _, url)| {
                let url = url.clone();
                std::thread::spawn(move || timed_play(port, &url))
            })
            .collect();
        let viewers: Vec<_> = viewers.into_iter().map(|v| v.join().unwrap()).collect();
        let readers: Vec<_> = viewers
            .iter()
            .map(|(_, stream)| drain(stream.try_clone().unwrap()))
            .collect();
        std::thread::sleep(Duration::from_secs(8));

        let dropped: Vec<_> = cameras
            .iter()
            .map(|(camera_id, _, _)| {
                crate::branch_drop::branch_dropped_frames()
                    .with_label_values(&[camera_id.to_string().as_str(), "restream"])
                    .get()
            })
            .collect();
        let waits: Vec<_> = viewers.iter().map(|(wait, _)| *wait).collect();
        for (_, stream) in &viewers {
            stream.shutdown(std::net::Shutdown::Both).ok();
        }
        for reader in readers {
            reader.join().unwrap();
        }
        for (_, pipeline, _) in &cameras {
            pipeline.set_state(gstreamer::State::Null).unwrap();
        }

        assert_eq!(dropped, [0; 4], "frames were dropped, PLAY after {waits:?}");
        assert!(
            waits.iter().all(|w| *w < Duration::from_secs(7)),
            "viewers waited for each other: {waits:?}"
        );
    }

    /// Two medias of one mount, with different ports in the request URLs, as
    /// behind a published port. When the older one goes away, the newer one
    /// keeps getting frames.
    #[test]
    fn a_leaving_restream_media_does_not_stop_a_newer_one() {
        let restream = TestRestream::new(300, "restream");
        let older = rtsp_play(restream.port, &restream.url);
        let newer = rtsp_play(restream.port, "rtsp://127.0.0.1:1/test");
        let reader = drain(newer.try_clone().unwrap());
        std::thread::sleep(Duration::from_secs(2));

        older.shutdown(std::net::Shutdown::Both).unwrap();
        std::thread::sleep(Duration::from_secs(2));
        let before = restream.pushed.lock().unwrap().len();
        std::thread::sleep(Duration::from_secs(2));
        let after = restream.pushed.lock().unwrap().len();
        newer.shutdown(std::net::Shutdown::Both).ok();
        reader.join().unwrap();

        assert!(
            after > before + 20,
            "the newer media got {} frames in 2 s",
            after - before
        );
    }

    /// Two viewers that reach the restream through different ports, as through
    /// a published Docker port, both keep receiving video.
    #[test]
    fn restream_viewers_on_different_ports_both_receive_video() {
        let restream = TestRestream::new(300, "restream");
        let direct = CountingReader::new(rtsp_play(restream.port, &restream.url));
        let published = CountingReader::new(rtsp_play(restream.port, "rtsp://127.0.0.1:1/test"));
        std::thread::sleep(Duration::from_secs(2));
        let before = (direct.received(), published.received());
        std::thread::sleep(Duration::from_secs(3));
        let received = (
            direct.received() - before.0,
            published.received() - before.1,
        );

        assert!(
            received.0 > 20_000 && received.1 > 20_000,
            "bytes received in 3 s (direct, published): {received:?}"
        );
    }

    /// A viewer that stops reading for long enough to overflow its backlog on
    /// the server gets video again once it reads again. Another viewer of the
    /// camera reads all along.
    #[test]
    fn a_stalled_restream_viewer_gets_video_after_it_reads_again() {
        let restream = TestRestream::new(2000, "restream");
        let stalled = CountingReader::new(rtsp_play(restream.port, &restream.url));
        let _other = CountingReader::new(rtsp_play(restream.port, &restream.url));
        std::thread::sleep(Duration::from_secs(3));

        stalled.set_reading(false);
        std::thread::sleep(Duration::from_secs(20));
        stalled.set_reading(true);
        // Lets the viewer read what its socket buffers held.
        std::thread::sleep(Duration::from_secs(3));
        let before = stalled.received();
        std::thread::sleep(Duration::from_secs(3));
        let received = stalled.received() - before;

        assert!(
            received > 100_000,
            "the viewer received {received} bytes in 3 s after reading again"
        );
    }

    /// A viewer that connects and never plays leaves about 30 s of video in
    /// the media's appsrc.
    #[test]
    fn a_restream_viewer_that_never_plays_keeps_the_appsrc_bounded() {
        use std::sync::atomic::Ordering::SeqCst;

        let restream = TestRestream::new(300, "restream");
        let start = (std::time::Instant::now(), restream.tee_bytes.load(SeqCst));
        let (_stream, _session) = rtsp_setup(restream.port, &restream.url);
        let mut highest = 0;
        while start.0.elapsed() < Duration::from_secs(42) {
            std::thread::sleep(Duration::from_millis(250));
            highest = highest.max(restream.backlog().0);
        }
        let rate = (restream.tee_bytes.load(SeqCst) - start.1) / start.0.elapsed().as_secs();

        assert!(
            highest <= rate * 34,
            "the appsrc held {highest} bytes at {rate} B/s"
        );
        assert!(
            highest >= rate * 25,
            "the appsrc held only {highest} bytes at {rate} B/s"
        );
        assert!(restream.dropped("restream") > 0, "nothing was dropped");
    }

    /// A restream viewer that stops reading leaves the media's `appsrc` near
    /// its limit instead of growing it, and once the viewer reads again the
    /// stream resumes on a keyframe.
    #[test]
    fn a_stalled_restream_viewer_keeps_the_appsrc_bounded() {
        use gstreamer_rtsp_server::prelude::*;
        use std::io::Read;
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

        let camera_id = Uuid::new_v4();
        let (pipeline, _, key_rx) = live_gop_pipeline_from(
            camera_id,
            "videotestsrc is-live=true pattern=snow ! video/x-raw,width=640,height=480,framerate=20/1 \
             ! openh264enc complexity=low gop-size=40 rate-control=bitrate bitrate=8000000 qp-min=1 \
             ! h264parse",
        );
        pipeline.set_state(gstreamer::State::Playing).unwrap();
        key_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        let context = glib::MainContext::new();
        let main_loop = glib::MainLoop::new(Some(&context), false);
        let server = gstreamer_rtsp_server::RTSPServer::new();
        server.set_address("127.0.0.1");
        server.set_service("0");
        let mounts = server.mount_points().unwrap();
        let _source = server.attach(Some(&context)).unwrap();
        let loop_thread = {
            let main_loop = main_loop.clone();
            std::thread::spawn(move || main_loop.run())
        };
        let _bridge = crate::restream_bridge::attach(
            &pipeline,
            &tee_name(camera_id),
            camera_id,
            "restream",
            &mounts,
            "/test",
            "H264",
        )
        .unwrap();

        // PTS and keyframe flag of every buffer leaving the media's appsrc.
        let appsrc: Arc<std::sync::Mutex<Option<gstreamer_app::AppSrc>>> = Arc::default();
        let pushed: Arc<std::sync::Mutex<Vec<(Duration, bool)>>> = Arc::default();
        {
            let appsrc = appsrc.clone();
            let pushed = pushed.clone();
            mounts
                .match_("/test")
                .0
                .connect_media_configure(move |_, media| {
                    let bin = media.element().downcast::<gstreamer::Bin>().unwrap();
                    let src = bin.by_name("src").unwrap();
                    let pushed = pushed.clone();
                    src.static_pad("src").unwrap().add_probe(
                        gstreamer::PadProbeType::BUFFER,
                        move |_, info| {
                            if let Some(buffer) = info.buffer() {
                                pushed.lock().unwrap().push((
                                    Duration::from_nanos(buffer.pts().unwrap().nseconds()),
                                    !buffer.flags().contains(gstreamer::BufferFlags::DELTA_UNIT),
                                ));
                            }
                            gstreamer::PadProbeReturn::Ok
                        },
                    );
                    *appsrc.lock().unwrap() = src.downcast().ok();
                });
        }

        let url = format!("rtsp://127.0.0.1:{}/test", server.bound_port());
        let stream = rtsp_play(server.bound_port() as u16, &url);
        let reading = Arc::new(AtomicBool::new(true));
        let reader = {
            let reading = reading.clone();
            let mut stream = stream.try_clone().unwrap();
            std::thread::spawn(move || {
                let mut buf = vec![0u8; 64 * 1024];
                loop {
                    if !reading.load(SeqCst) {
                        std::thread::sleep(Duration::from_millis(10));
                        continue;
                    }
                    if matches!(stream.read(&mut buf), Ok(0) | Err(_)) {
                        break;
                    }
                }
            })
        };
        std::thread::sleep(Duration::from_secs(3));

        let stalled_from = pushed.lock().unwrap().len();
        let dropped_before_stall = crate::branch_drop::branch_dropped_frames()
            .with_label_values(&[camera_id.to_string().as_str(), "restream"])
            .get();
        reading.store(false, SeqCst);
        let mut levels = Vec::new();
        for _ in 0..48 {
            std::thread::sleep(Duration::from_millis(250));
            if let Some(appsrc) = appsrc.lock().unwrap().as_ref() {
                levels.push((appsrc.current_level_bytes(), appsrc.max_bytes()));
            }
        }
        let resumed_from = pushed.lock().unwrap().len();
        reading.store(true, SeqCst);
        std::thread::sleep(Duration::from_secs(5));

        pipeline.set_state(gstreamer::State::Null).unwrap();
        stream.shutdown(std::net::Shutdown::Both).ok();
        reader.join().unwrap();
        main_loop.quit();
        loop_thread.join().unwrap();

        let (level, max) = levels.iter().copied().max().unwrap();
        assert!(
            level <= max * 3 / 2,
            "appsrc held {level} bytes over a limit of {max}"
        );
        let dropped = crate::branch_drop::branch_dropped_frames()
            .with_label_values(&[camera_id.to_string().as_str(), "restream"])
            .get();
        assert!(
            dropped > 0,
            "the stalled viewer never backed up into the appsrc"
        );

        assert_eq!(
            dropped_before_stall, 0,
            "frames were skipped before the viewer stalled"
        );
        let pushed = pushed.lock().unwrap();
        assert!(stalled_from > 40, "the restream did not start");
        assert!(
            pushed.len() > resumed_from + 40,
            "the restream did not resume: {} buffers before, {} after",
            resumed_from,
            pushed.len()
        );
        let gaps: Vec<_> = pushed
            .windows(2)
            .filter(|w| w[1].0 - w[0].0 > Duration::from_millis(150))
            .collect();
        assert!(!gaps.is_empty(), "no frames were skipped");
        assert!(
            gaps.iter().all(|w| w[1].1),
            "the restream resumed on a delta frame"
        );
    }
}

#[cfg(test)]
mod recording_path_tests {
    use super::*;

    #[test]
    fn chunks_go_into_the_cameras_folder() {
        let camera_id = Uuid::new_v4();
        let base = std::path::Path::new("/rec");
        let folder = base.join(format!("cam_{}", camera_id.as_simple()));

        let chunk = chunk_location(base, camera_id, "20260101T000000", 7);
        assert_eq!(
            chunk,
            folder
                .join(format!(
                    "cam_{}_20260101T000000_chunk00007.mp4",
                    camera_id.as_simple()
                ))
                .to_string_lossy()
        );

        let pattern = std::path::PathBuf::from(recording_location(base, camera_id));
        assert_eq!(pattern.parent(), Some(folder.as_path()));
    }

    #[test]
    fn building_the_recording_branch_creates_the_cameras_folder() {
        gstreamer::init().ok();
        let camera_id = Uuid::new_v4();
        let naming = ChunkNaming::new();
        let (tx, _rx) = mpsc::unbounded_channel();
        let dir = ScratchDir::new();

        build_recording_branch(camera_id, &dir.0, 60, &naming, &tx).unwrap();

        assert!(camera_recording_dir(&dir.0, camera_id).is_dir());
    }

    /// Top-level MP4 atoms of `path` in file order, as `(type, size)`. A size
    /// of 0 means the atom runs to the end of the file.
    fn top_level_atoms(path: &str) -> Vec<(String, usize)> {
        let data = std::fs::read(path).unwrap();
        let mut atoms = Vec::new();
        let mut at = 0;
        while at + 8 <= data.len() {
            let mut size = u32::from_be_bytes(data[at..at + 4].try_into().unwrap()) as usize;
            let kind = String::from_utf8_lossy(&data[at + 4..at + 8]).into_owned();
            if size == 1 {
                size = u64::from_be_bytes(data[at + 8..at + 16].try_into().unwrap()) as usize;
            }
            atoms.push((kind, size));
            if size < 8 {
                break;
            }
            at += size;
        }
        atoms
    }

    fn has_moov_before_mdat(path: &str) -> bool {
        let atoms = top_level_atoms(path);
        let position = |kind| atoms.iter().position(|(k, _)| k == kind);
        matches!((position("moov"), position("mdat")), (Some(moov), Some(mdat)) if moov < mdat)
    }

    /// Frames a demuxer reads from `path`. Unlike a decoder it needs only a
    /// readable `moov`, so a file cut off mid-write also counts. Reading past
    /// the end of a cut-off file may end in an error instead of EOS.
    fn mp4_frames(path: &str) -> usize {
        let pipeline = gstreamer::parse::launch(&format!(
            "filesrc location={path} ! qtdemux ! fakesink name=sink sync=false"
        ))
        .unwrap()
        .downcast::<gstreamer::Pipeline>()
        .unwrap();
        let frames = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = frames.clone();
        let sink = pipeline
            .by_name("sink")
            .unwrap()
            .static_pad("sink")
            .unwrap();
        sink.add_probe(gstreamer::PadProbeType::BUFFER, move |_, _| {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            gstreamer::PadProbeReturn::Ok
        });
        pipeline.set_state(gstreamer::State::Playing).unwrap();
        pipeline.bus().unwrap().timed_pop_filtered(
            gstreamer::ClockTime::from_seconds(10),
            &[gstreamer::MessageType::Eos, gstreamer::MessageType::Error],
        );
        pipeline.set_state(gstreamer::State::Null).unwrap();
        frames.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// A pipeline feeding `frames` frames of 20 fps H264, with a keyframe
    /// every 2 s, into a recording branch as fast as it can write them.
    fn recording_pipeline(
        dir: &ScratchDir,
        frames: u32,
        chunk_duration_secs: u64,
    ) -> (
        gstreamer::Pipeline,
        gstreamer::Element,
        mpsc::UnboundedReceiver<RecordingChunkEvent>,
    ) {
        gstreamer::init().ok();
        let naming = ChunkNaming::new();
        *naming.codec.lock().unwrap() = Some("H264".into());
        let (tx, rx) = mpsc::unbounded_channel();
        let (queue, parse, splitmux) =
            build_recording_branch(Uuid::new_v4(), &dir.0, chunk_duration_secs, &naming, &tx)
                .unwrap();
        let parse = parse.unwrap();
        let src = gstreamer::parse::bin_from_description(
            &format!(
                "videotestsrc num-buffers={frames} \
                 ! video/x-raw,width=64,height=48,framerate=20/1 \
                 ! openh264enc complexity=low gop-size=40 ! h264parse"
            ),
            true,
        )
        .unwrap();
        let pipeline = gstreamer::Pipeline::new();
        pipeline
            .add_many([src.upcast_ref(), &queue, &parse, &splitmux])
            .unwrap();
        gstreamer::Element::link_many([src.upcast_ref(), &queue, &parse, &splitmux]).unwrap();
        // The source outruns the disk, and a full recording queue drops frames.
        let paced = queue.downgrade();
        let src_pad = src.static_pad("src").unwrap();
        src_pad.add_probe(gstreamer::PadProbeType::BUFFER, move |_, _| {
            while paced
                .upgrade()
                .is_some_and(|q| q.property::<u64>("current-level-time") > 5_000_000_000)
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            gstreamer::PadProbeReturn::Ok
        });
        (pipeline, splitmux, rx)
    }

    fn run_to_eos(pipeline: &gstreamer::Pipeline) {
        pipeline.set_state(gstreamer::State::Playing).unwrap();
        let end = pipeline.bus().unwrap().timed_pop_filtered(
            gstreamer::ClockTime::from_seconds(60),
            &[gstreamer::MessageType::Eos, gstreamer::MessageType::Error],
        );
        pipeline.set_state(gstreamer::State::Null).unwrap();
        let end = end.expect("the recording pipeline did not finish");
        assert_eq!(end.type_(), gstreamer::MessageType::Eos, "{end:?}");
    }

    fn opened_paths(rx: &mut mpsc::UnboundedReceiver<RecordingChunkEvent>) -> Vec<String> {
        std::iter::from_fn(|| rx.try_recv().ok())
            .filter_map(|event| match event {
                RecordingChunkEvent::Opened { file_path, .. } => Some(file_path),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn closed_chunks_have_moov_before_mdat() {
        let dir = ScratchDir::new();
        let (pipeline, _splitmux, mut rx) = recording_pipeline(&dir, 600, 10);
        run_to_eos(&pipeline);

        let chunks = opened_paths(&mut rx);
        assert!(chunks.len() >= 3, "{chunks:?}");
        for chunk in &chunks {
            assert!(has_moov_before_mdat(chunk), "{:?}", top_level_atoms(chunk));
        }
        let frames: usize = chunks.iter().map(|chunk| mp4_frames(chunk)).sum();
        assert_eq!(frames, 600);
    }

    /// A chunk that is about to run out of header space is closed and
    /// recording goes on in another one, without losing frames.
    #[test]
    fn low_header_space_starts_a_new_chunk() {
        let dir = ScratchDir::new();
        let (pipeline, splitmux, mut rx) = recording_pipeline(&dir, 4800, 300);
        splitmux
            .property::<gstreamer::Element>("muxer")
            .set_property("reserved-bytes-per-sec", 30u32);
        run_to_eos(&pipeline);

        let chunks = opened_paths(&mut rx);
        let frames: Vec<usize> = chunks.iter().map(|chunk| mp4_frames(chunk)).collect();
        assert!(chunks.len() >= 2, "{frames:?}");
        assert_eq!(frames.iter().sum::<usize>(), 4800);
        assert!(
            frames[..frames.len() - 1].iter().all(|f| *f >= 600),
            "a chunk was split right after it opened: {frames:?}"
        );
    }

    /// The file of a chunk whose process dies mid-write plays up to the last
    /// `moov` update. The copy taken mid-write stands in for that file.
    #[test]
    fn a_chunk_cut_off_mid_write_plays_up_to_its_last_moov_update() {
        let dir = ScratchDir::new();
        let (pipeline, splitmux, mut rx) = recording_pipeline(&dir, 6000, 300);
        let (copy_tx, copy_rx) = std::sync::mpsc::channel();
        let seen = std::sync::atomic::AtomicUsize::new(0);
        let scratch = dir.0.clone();
        // Pausing the input lets everything before it reach the file.
        let sink_pad = splitmux
            .static_pad("video")
            .unwrap_or_else(|| splitmux.sink_pads().into_iter().next().unwrap());
        sink_pad.add_probe(gstreamer::PadProbeType::BUFFER, move |_, _| {
            if seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 900 {
                std::thread::sleep(Duration::from_millis(500));
                let chunk = std::fs::read_dir(&scratch)
                    .unwrap()
                    .flatten()
                    .flat_map(|e| std::fs::read_dir(e.path()).into_iter().flatten().flatten())
                    .next()
                    .unwrap()
                    .path();
                let copy = scratch.join("cut_off.mp4");
                std::fs::copy(chunk, &copy).unwrap();
                copy_tx.send(copy).unwrap();
            }
            gstreamer::PadProbeReturn::Ok
        });
        run_to_eos(&pipeline);

        let copy = copy_rx.try_recv().unwrap().to_string_lossy().to_string();
        assert_eq!(top_level_atoms(&copy).last().unwrap(), &("mdat".into(), 0));
        let frames = mp4_frames(&copy);
        assert!(
            (500..=901).contains(&frames),
            "{frames} of 900 frames are playable"
        );
        assert_eq!(opened_paths(&mut rx).len(), 1);
    }

    /// Serves `path` over HTTP with single-range support, one request per
    /// connection, and counts the body bytes sent. Returns the port.
    fn range_server(path: String, sent: Arc<std::sync::atomic::AtomicUsize>) -> u16 {
        use std::io::{BufRead, BufReader, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let data = Arc::new(std::fs::read(path).unwrap());
            for mut stream in listener.incoming().flatten() {
                let (data, sent) = (data.clone(), sent.clone());
                std::thread::spawn(move || {
                    let reader = BufReader::new(stream.try_clone().unwrap());
                    let mut start = 0;
                    for line in reader.lines().map_while(Result::ok) {
                        if line.is_empty() {
                            break;
                        }
                        if let Some(range) = line.to_lowercase().strip_prefix("range: bytes=") {
                            start = range.split('-').next().unwrap().parse().unwrap();
                        }
                    }
                    let head = format!(
                        "HTTP/1.1 206 Partial Content\r\nAccept-Ranges: bytes\r\n\
                         Content-Range: bytes {start}-{}/{}\r\nContent-Length: {}\r\n\
                         Connection: close\r\n\r\n",
                        data.len() - 1,
                        data.len(),
                        data.len() - start
                    );
                    if stream.write_all(head.as_bytes()).is_err() {
                        return;
                    }
                    for part in data[start..].chunks(4096) {
                        if stream.write_all(part).is_err() {
                            return;
                        }
                        sent.fetch_add(part.len(), std::sync::atomic::Ordering::SeqCst);
                    }
                });
            }
        });
        port
    }

    /// A chunk opens and seeks over HTTP range requests alone.
    #[test]
    fn a_chunk_seeks_over_http_ranges() {
        let dir = ScratchDir::new();
        let (recording, _splitmux, mut rx) = recording_pipeline(&dir, 1200, 300);
        run_to_eos(&recording);
        let chunk = opened_paths(&mut rx).remove(0);

        let sent = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let port = range_server(chunk, sent.clone());
        let pipeline = gstreamer::parse::launch(&format!(
            "souphttpsrc location=http://127.0.0.1:{port}/chunk.mp4 ! qtdemux ! queue \
             ! fakesink name=sink sync=false"
        ))
        .unwrap()
        .downcast::<gstreamer::Pipeline>()
        .unwrap();
        pipeline.set_state(gstreamer::State::Paused).unwrap();
        let (preroll, ..) = pipeline.state(gstreamer::ClockTime::from_seconds(10));
        preroll.unwrap();
        pipeline
            .seek_simple(
                gstreamer::SeekFlags::FLUSH | gstreamer::SeekFlags::KEY_UNIT,
                gstreamer::ClockTime::from_seconds(50),
            )
            .unwrap();
        let (preroll, ..) = pipeline.state(gstreamer::ClockTime::from_seconds(10));
        preroll.unwrap();
        let position = pipeline.query_position::<gstreamer::ClockTime>();
        pipeline.set_state(gstreamer::State::Null).unwrap();

        let position = position.unwrap().seconds();
        assert!((48..=51).contains(&position), "seek landed at {position} s");
        assert!(sent.load(std::sync::atomic::Ordering::SeqCst) > 0);
    }

    /// Exporting a range that trims its first and last chunk keeps the frames
    /// in between.
    #[test]
    fn chunks_export_with_trimmed_ends() {
        let dir = ScratchDir::new();
        let (recording, _splitmux, mut rx) = recording_pipeline(&dir, 600, 10);
        run_to_eos(&recording);
        let paths = opened_paths(&mut rx);
        let last = paths.len() - 1;
        let chunks: Vec<_> = paths
            .iter()
            .enumerate()
            .map(|(i, path)| crate::ExportChunk {
                file_path: path.clone(),
                trim_start_ns: (i == 0).then_some(4_000_000_000),
                trim_stop_ns: (i == last).then_some(4_000_000_000),
            })
            .collect();
        let output = dir.0.join("export.mp4");

        crate::export_range(&chunks, "H264", &output).unwrap();

        let all: usize = paths.iter().map(|path| mp4_frames(path)).sum();
        let last_frames = mp4_frames(&paths[last]);
        let expected = all - 80 - last_frames.saturating_sub(80);
        let frames = mp4_frames(&output.to_string_lossy());
        assert!(
            frames.abs_diff(expected) <= 42,
            "exported {frames} frames, expected about {expected}"
        );
    }
}
