//! Bridges a running pipeline's tee into an RTSP restream mount without a second
//! connection to the camera.
//!
//! Cameras typically allow two RTSP sessions, already used by the main and
//! sub-stream pipelines, so a restream cannot open its own `rtspsrc`. This module
//! taps the pipeline's tee (same attach pattern as
//! [`crate::ring_buffer_branch`] and [`crate::motion_branch`]) and forwards the
//! buffers into an `appsrc` inside the RTSP media's pipeline, obtained through
//! `gstreamer_rtsp_server`'s `media-configure` signal.
//!
//! Shape: `tee -> [parse] -> appsink` on our side feeds
//! `appsrc name=src is-live=true format=time -> [parse] -> pay0` on the restream
//! media's side, built from a launch string. H.264 and H.265 are parsed once on
//! our side, other codecs in each media. Every viewer gets a media of its own, so
//! a viewer that stops reading only backs up its own `appsrc`, and the bridge
//! skips that viewer ahead to a keyframe. The bridge feeds every media of the
//! mount: `media-configure` adds one and `unprepared` removes it.
//!
//! The bridge keeps the frames since the last keyframe and starts every new media
//! with them, so a viewer gets a keyframe at once and its DESCRIBE does not wait
//! for the camera's next one.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use gstreamer::glib::translate::IntoGlib;
use gstreamer::prelude::*;
use gstreamer_app::AppSrc;
use gstreamer_rtsp_server::prelude::*;
use uuid::Uuid;
use vms_core::VmsError;

/// How much video the restream media's `appsrc` may hold before the bridge
/// stops pushing, for example while a viewer stops reading.
const APPSRC_BACKLOG: Duration = Duration::from_secs(2);

/// The same limit until the media has played and drained what it queued before
/// that. Clients share a few threads, and a handshake waits for a keyframe when
/// none is cached.
const CONNECTING_BACKLOG: Duration = Duration::from_secs(30);

/// The most video the keyframe cache holds. A longer GOP is not cached, and
/// viewers that connect during it wait for the next keyframe.
const GOP_CACHE_MAX_BYTES: usize = 32 * 1024 * 1024;

/// Handle to a running restream bridge: the tee tap on the source pipeline and
/// the RTSP mount factory it feeds.
pub struct RestreamBridgeHandle {
    mount_path: String,
    /// The tap's elements in link order, from the one linked to the tee to the appsink.
    element_names: Vec<String>,
}

/// The frames since the camera's last keyframe, with the time each one arrived.
#[derive(Default)]
struct GopCache {
    caps: Option<gstreamer::Caps>,
    frames: Vec<(std::time::Instant, gstreamer::Buffer)>,
    bytes: usize,
}

impl GopCache {
    /// Add `sample`'s buffer, starting over at each keyframe and staying empty
    /// from an overflow up to the next keyframe.
    fn add(&mut self, sample: &gstreamer::Sample) {
        let Some(buffer) = sample.buffer_owned() else {
            return;
        };
        if !buffer.flags().contains(gstreamer::BufferFlags::DELTA_UNIT) {
            self.frames.clear();
            self.bytes = 0;
            self.caps = sample.caps_owned();
        } else if self.frames.is_empty() {
            return;
        }
        self.bytes += buffer.size();
        if self.bytes > GOP_CACHE_MAX_BYTES {
            self.frames.clear();
            self.bytes = 0;
            return;
        }
        self.frames.push((std::time::Instant::now(), buffer));
    }
}

/// The medias the bridge feeds and the cache new ones start from.
#[derive(Default)]
struct BridgeState {
    feeds: Vec<MediaFeed>,
    gop: GopCache,
}

/// The bridge's state for one restream media, fed through its `appsrc`.
///
/// `started_at` is when the first frame pushed into the media arrived, and every
/// pushed buffer gets PTS/DTS = time elapsed since its arrival. Using appsrc's `do-timestamp` instead
/// gave a stuck DTS (ffmpeg: "non monotonically increasing dts"), likely
/// because the tapped buffers come from an unrelated clock domain. Elapsed
/// wall-clock time is always monotonic.
///
/// Buffers are dropped until the first keyframe (`!DELTA_UNIT`), because a
/// decoder starting mid-GOP has no reference frame and shows corrupt frames.
///
/// `appsrc` queues without blocking, so its `max-bytes` is kept at about
/// `APPSRC_BACKLOG` of video (`CONNECTING_BACKLOG` until `caught_up`), from
/// the rate measured after one second and then at each keyframe. Frames are
/// dropped (`behind`) while the appsrc holds more than that, up to the next
/// keyframe that finds it back under.
struct MediaFeed {
    appsrc: AppSrc,
    started_at: std::time::Instant,
    seen_keyframe: bool,
    caps_set: bool,
    bytes_seen: u64,
    rate: Option<u64>,
    playing: Arc<AtomicBool>,
    caught_up: bool,
    behind: bool,
}

impl MediaFeed {
    /// A feed that starts with the cached frames, or waits for a keyframe if
    /// there are none.
    fn new(appsrc: AppSrc, playing: Arc<AtomicBool>, gop: &GopCache) -> Self {
        let mut feed = Self {
            appsrc,
            started_at: gop
                .frames
                .first()
                .map_or_else(std::time::Instant::now, |(at, _)| *at),
            seen_keyframe: false,
            caps_set: false,
            bytes_seen: 0,
            rate: None,
            playing,
            caught_up: false,
            behind: false,
        };
        if let (Some(caps), false) = (&gop.caps, gop.frames.is_empty()) {
            feed.appsrc.set_caps(Some(caps));
            feed.caps_set = true;
            feed.seen_keyframe = true;
            for (at, buffer) in &gop.frames {
                feed.bytes_seen += buffer.size() as u64;
                feed.push_at(buffer, *at - feed.started_at);
            }
        }
        feed
    }

    /// Push `buffer` stamped `elapsed` after `started_at`.
    fn push_at(&self, buffer: &gstreamer::Buffer, elapsed: Duration) {
        let pts = gstreamer::ClockTime::from_nseconds(elapsed.as_nanos() as u64);
        let mut owned = buffer.clone();
        {
            let buf_mut = owned.make_mut();
            buf_mut.set_pts(pts);
            buf_mut.set_dts(pts);
        }
        if let Err(e) = self.appsrc.push_buffer(owned) {
            tracing::warn!(error = %e, "restream bridge: push_buffer failed");
        }
    }

    /// Push `sample` into the appsrc, or drop it as described on [`MediaFeed`].
    fn push(&mut self, sample: &gstreamer::Sample, reporter: &crate::branch_drop::DropReporter) {
        // Set caps once per media. Each `AppSrc::set_caps` call sends a new caps
        // event downstream, and doing it per buffer made the media's `h264parse`
        // resync repeatedly and corrupt the first frames. The tap's caps do not
        // change mid-session.
        if !self.caps_set {
            if let Some(caps) = sample.caps() {
                self.appsrc.set_caps(Some(&caps.to_owned()));
                self.caps_set = true;
            }
        }
        let Some(buffer) = sample.buffer() else {
            return;
        };
        let is_keyframe = !buffer.flags().contains(gstreamer::BufferFlags::DELTA_UNIT);
        self.bytes_seen += buffer.size() as u64;
        let elapsed = self.started_at.elapsed();
        if (is_keyframe || self.rate.is_none()) && elapsed >= Duration::from_secs(1) {
            let rate = self.bytes_seen as u128 * 1000 / elapsed.as_millis();
            self.rate = Some(rate as u64);
        }
        let level = self.appsrc.current_level_bytes();
        let mut full = false;
        if let Some(rate) = self.rate {
            if !self.caught_up && self.playing.load(Ordering::Relaxed) {
                self.caught_up = level <= rate * APPSRC_BACKLOG.as_secs();
            }
            let backlog = if self.caught_up {
                APPSRC_BACKLOG
            } else {
                CONNECTING_BACKLOG
            };
            let limit = rate * backlog.as_secs();
            if self.appsrc.max_bytes() != limit {
                self.appsrc.set_max_bytes(limit);
            }
            full = level > limit;
        }
        if !self.seen_keyframe {
            if !is_keyframe {
                return;
            }
            self.seen_keyframe = true;
        }
        if full || (self.behind && !is_keyframe) {
            self.behind = true;
            reporter.dropped(1);
            return;
        }
        self.behind = false;
        self.push_at(&buffer.to_owned(), self.started_at.elapsed());
    }
}

/// Launch string for the restream media's pipeline for `codec`, sourced from
/// `appsrc name=src`. Returns `None` for unsupported codecs.
fn appsrc_launch_str(codec: &str) -> Option<String> {
    // No `do-timestamp` here: `attach`'s appsink callback stamps each buffer
    // itself. Tapped buffers carry timestamps from the source pipeline's
    // clock, which is unrelated to this media's clock, and `do-timestamp=true`
    // produced a stuck, non-monotonic DTS.
    let s = match codec.to_uppercase().as_str() {
        "H264" => "( appsrc name=src is-live=true format=time ! rtph264pay name=pay0 pt=96 )",
        "H265" | "HEVC" => {
            "( appsrc name=src is-live=true format=time ! rtph265pay name=pay0 pt=96 )"
        }
        "JPEG" => {
            "( appsrc name=src is-live=true format=time \
             ! jpegparse \
             ! rtpjpegpay name=pay0 pt=26 )"
        }
        "AV1" => {
            "( appsrc name=src is-live=true format=time \
             ! av1parse \
             ! rtpav1pay name=pay0 pt=96 )"
        }
        _ => return None,
    };
    Some(s.to_owned())
}

/// The parser and output caps the bridge applies before its appsink for `codec`,
/// or `None` when the media parses it instead.
fn bridge_parser(codec: &str) -> Option<(&'static str, &'static str)> {
    match codec.to_uppercase().as_str() {
        "H264" => Some(("h264parse", "video/x-h264")),
        "H265" | "HEVC" => Some(("h265parse", "video/x-h265")),
        _ => None,
    }
}

/// Build and immediately tear down a throwaway H264 restream pipeline so
/// GStreamer's plugin lookup and caps negotiation are warm before any viewer
/// connects.
///
/// The first H264 restream pipeline built in a process makes the client report a
/// few "corrupt decoded frame" errors for under a second; later pipelines are
/// clean. Doing it at startup means no real client sees that.
pub(crate) fn warmup() {
    let Some(launch) = appsrc_launch_str("H264") else {
        return;
    };
    match gstreamer::parse::launch(&launch) {
        Ok(el) => {
            let pipeline = el.downcast::<gstreamer::Pipeline>().unwrap_or_else(|el| {
                let pipeline = gstreamer::Pipeline::new();
                pipeline.add(&el).ok();
                pipeline
            });
            pipeline.set_state(gstreamer::State::Ready).ok();
            pipeline.set_state(gstreamer::State::Null).ok();
        }
        Err(e) => {
            tracing::warn!(error = %e, "restream bridge warmup pipeline failed to build");
        }
    }
}

/// Attach a restream bridge for camera `camera_id`: taps `tee_name`'s tee on
/// `pipeline` and registers an `RTSPMediaFactory` at `mount_path` on
/// `mounts`, fed from that tap.
///
/// `branch_suffix` (e.g. `"restream"` or `"subrestream"`) keeps this branch's
/// element names distinct from other taps on the same tee (ring buffer,
/// motion detection). Safe to call while the pipeline is `Playing`.
pub fn attach(
    pipeline: &gstreamer::Pipeline,
    tee_name: &str,
    camera_id: Uuid,
    branch_suffix: &str,
    mounts: &gstreamer_rtsp_server::RTSPMountPoints,
    mount_path: &str,
    codec: &str,
) -> Result<RestreamBridgeHandle, VmsError> {
    let tee = pipeline.by_name(tee_name).ok_or_else(|| {
        VmsError::Media(format!("tee '{tee_name}' not found for camera {camera_id}"))
    })?;

    let id = camera_id.as_simple().to_string();
    let sink_name = format!("cam_{id}_{branch_suffix}sink");
    let launch = appsrc_launch_str(codec)
        .ok_or_else(|| VmsError::Media(format!("restream bridge: unsupported codec '{codec}'")))?;

    // The callback runs on the tee's streaming thread and never blocks, since
    // `appsrc` queues without blocking.
    let appsink = gstreamer_app::AppSink::builder()
        .name(&sink_name)
        .sync(false)
        .build();

    // Byte-stream access units with parameter sets before every keyframe, which
    // the media's payloader takes as they are.
    let mut elements = Vec::new();
    if let Some((parser, media_type)) = bridge_parser(codec) {
        let parse = gstreamer::ElementFactory::make(parser)
            .name(format!("cam_{id}_{branch_suffix}parse"))
            .property("config-interval", -1i32)
            .build()
            .map_err(|e| VmsError::Media(format!("restream bridge {parser}: {e}")))?;
        let caps = gstreamer::ElementFactory::make("capsfilter")
            .name(format!("cam_{id}_{branch_suffix}parsecaps"))
            .property(
                "caps",
                gstreamer::Caps::builder(media_type)
                    .field("stream-format", "byte-stream")
                    .field("alignment", "au")
                    .build(),
            )
            .build()
            .map_err(|e| VmsError::Media(format!("restream bridge capsfilter: {e}")))?;
        elements.push(parse);
        elements.push(caps);
    }
    elements.push(appsink.clone().upcast());

    pipeline
        .add_many(&elements)
        .map_err(|e| VmsError::Media(format!("restream bridge add elements: {e}")))?;
    gstreamer::Element::link_many(&elements)
        .map_err(|e| VmsError::Media(format!("restream bridge link elements: {e}")))?;

    // -- Build the restream media factory --
    let factory = gstreamer_rtsp_server::RTSPMediaFactory::new();
    factory.set_launch(&launch);
    // In a shared media the RTSP server stops sending to a viewer whose backlog
    // overflowed, even after it reads again.
    factory.set_shared(false);

    // One entry per media of this mount, added by `media-configure` and removed
    // by `unprepared`. The appsink callback feeds every entry and drops samples
    // while there is none.
    let medias: Arc<Mutex<BridgeState>> = Arc::default();

    let medias_for_configure = medias.clone();
    let cam_id = camera_id;
    factory.connect_media_configure(move |_factory, media| {
        let Ok(bin) = media.element().downcast::<gstreamer::Bin>() else {
            tracing::error!(camera_id = %cam_id, "restream bridge: media element is not a Bin");
            return;
        };
        let Some(appsrc) = bin
            .by_name("src")
            .and_then(|e| e.downcast::<AppSrc>().ok())
        else {
            tracing::error!(camera_id = %cam_id, "restream bridge: appsrc 'src' not found in media bin");
            return;
        };
        appsrc.set_format(gstreamer::Format::Time);
        let playing = Arc::new(AtomicBool::new(false));
        let playing_for_state = playing.clone();
        media.connect_new_state(move |_media, state| {
            if state == gstreamer::State::Playing.into_glib() {
                playing_for_state.store(true, Ordering::Relaxed);
            }
        });
        let mut state = medias_for_configure.lock().unwrap();
        let feed = MediaFeed::new(appsrc.clone(), playing, &state.gop);
        state.feeds.push(feed);
        drop(state);

        let medias_for_unprepared = medias_for_configure.clone();
        media.connect_unprepared(move |_media| {
            medias_for_unprepared
                .lock()
                .unwrap()
                .feeds
                .retain(|feed| feed.appsrc != appsrc);
        });
    });

    // -- Forward tapped buffers into every media's appsrc --
    let reporter = crate::branch_drop::DropReporter::new(camera_id, branch_suffix);
    appsink.set_callbacks(
        gstreamer_app::AppSinkCallbacks::builder()
            .new_sample(move |sink| {
                let sample = sink
                    .pull_sample()
                    .map_err(|_| gstreamer::FlowError::Error)?;
                let mut state = medias.lock().unwrap();
                state.gop.add(&sample);
                for feed in state.feeds.iter_mut() {
                    feed.push(&sample, &reporter);
                }
                Ok(gstreamer::FlowSuccess::Ok)
            })
            .build(),
    );

    // Running before the tee is linked, so no buffer reaches an element in `Null`.
    for element in elements.iter().rev() {
        crate::camera_stream::sync_branch_state(element)
            .map_err(|e| VmsError::Media(format!("sync restream bridge element: {e}")))?;
    }
    let tee_src = tee.request_pad_simple("src_%u").ok_or_else(|| {
        VmsError::Media(format!("tee src pad request failed for camera {camera_id}"))
    })?;
    let head_sink = elements[0]
        .static_pad("sink")
        .ok_or_else(|| VmsError::Media("restream bridge tap has no sink pad".into()))?;
    tee_src
        .link(&head_sink)
        .map_err(|e| VmsError::Media(format!("link tee->restream tap: {e}")))?;

    mounts.add_factory(mount_path, factory);

    tracing::info!(camera_id = %camera_id, mount_path, codec, "Restream bridge attached");
    Ok(RestreamBridgeHandle {
        mount_path: mount_path.to_owned(),
        element_names: elements.iter().map(|e| e.name().to_string()).collect(),
    })
}

/// Detach a restream bridge.
///
/// Removes the mount factory (existing viewers keep their session, new ones
/// get "not found") and tears down the tee tap with the same blocking pad
/// probe as [`crate::ring_buffer_branch::detach`]. If the probe never fires,
/// for example because upstream died, the removal is forced so a later
/// `attach()` does not hit a name collision. Returns immediately; element
/// cleanup is asynchronous. Safe to call while `Playing`.
pub fn detach(
    pipeline: &gstreamer::Pipeline,
    mounts: &gstreamer_rtsp_server::RTSPMountPoints,
    camera_id: Uuid,
    handle: &RestreamBridgeHandle,
) -> Result<(), VmsError> {
    mounts.remove_factory(&handle.mount_path);

    let elements: Vec<gstreamer::Element> = handle
        .element_names
        .iter()
        .filter_map(|name| pipeline.by_name(name))
        .collect();
    let Some(head) = elements.first() else {
        return Ok(());
    };

    let head_sink = head
        .static_pad("sink")
        .ok_or_else(|| VmsError::Media("restream bridge tap has no sink pad".into()))?;
    let tee_src = head_sink
        .peer()
        .ok_or_else(|| VmsError::Media("restream bridge tap sink has no peer pad".into()))?;
    let tee = tee_src.parent_element().ok_or_else(|| {
        VmsError::Media("restream bridge tee src pad has no parent element".into())
    })?;

    let (tx, rx) = std::sync::mpsc::sync_channel::<()>(1);

    let pipeline_clone = pipeline.clone();
    let head_sink_clone = head_sink.clone();
    let elements_clone = elements.clone();

    let probe_id = tee_src.add_probe(gstreamer::PadProbeType::BLOCK_DOWNSTREAM, move |pad, _| {
        pad.unlink(&head_sink_clone).ok();
        remove_elements(&pipeline_clone, &elements_clone);

        let _ = tx.send(());
        gstreamer::PadProbeReturn::Remove
    });

    let pipeline_clone2 = pipeline.clone();
    let tee_src_clone = tee_src.clone();
    std::thread::spawn(move || {
        let fired = rx.recv_timeout(Duration::from_secs(5)).is_ok();
        if fired {
            tracing::info!(camera_id = %camera_id, "Restream bridge detached");
        } else {
            // A BLOCK_DOWNSTREAM probe only fires when a buffer or event
            // crosses the pad, so it never fires if the camera connection is
            // dead. Without forced removal, the tap's elements would stay in
            // the pipeline under their fixed names and every later `attach()`
            // for this camera and quality would fail at `add_many` until the
            // pipeline is rebuilt. Five seconds with no frame means nothing
            // is flowing, so forcing the teardown is safe.
            tracing::warn!(
                camera_id = %camera_id,
                "restream bridge detach probe timed out, forcing removal directly",
            );
            if let Some(id) = probe_id {
                tee_src_clone.remove_probe(id);
            }
            if let Some(peer) = head_sink.peer() {
                peer.unlink(&head_sink).ok();
            }
            remove_elements(&pipeline_clone2, &elements);
        }
        tee.release_request_pad(&tee_src_clone);
    });

    Ok(())
}

/// Stop `elements` and take them out of `pipeline`.
fn remove_elements(pipeline: &gstreamer::Pipeline, elements: &[gstreamer::Element]) {
    for element in elements {
        element.set_state(gstreamer::State::Null).ok();
        pipeline.remove(element).ok();
    }
}
