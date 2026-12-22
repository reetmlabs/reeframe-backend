//! Sessions on the reeflow engine's WebRTC server, which vms-media runs. The
//! client chooses cameras over the `ctl` DataChannel; this side only relays
//! signaling.

use reeframe_protocol::IceServer;

/// The Coordinator's ICE servers in vms-media's form.
pub(crate) fn ice_servers(servers: &[IceServer]) -> Vec<vms_media::IceServer> {
    servers
        .iter()
        .map(|s| vms_media::IceServer {
            urls: s.urls.clone(),
            username: s.username.clone(),
            credential: s.credential.clone(),
        })
        .collect()
}
