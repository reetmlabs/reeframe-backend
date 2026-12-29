//! PTZ over ONVIF against a fake camera that answers SOAP over HTTP and
//! checks the WS-Security digest.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use sha1::{Digest, Sha1};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use vms_media::onvif::{PtzCamera, PtzError, PtzPreset};

const USER: &str = "admin";
const PASSWORD: &str = "pa<ss>&word";

/// A fake ONVIF camera. `requests` keeps each SOAP body it was sent.
struct FakeCamera {
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
}

impl FakeCamera {
    async fn start(with_ptz: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let presets = Arc::new(Mutex::new(vec![
            ("1".to_owned(), "Home".to_owned()),
            ("2".to_owned(), "Gate".to_owned()),
        ]));
        let (log, root) = (requests.clone(), base.clone());
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let (log, root, presets) = (log.clone(), root.clone(), presets.clone());
                tokio::spawn(async move {
                    let Some(body) = read_body(&mut sock).await else {
                        return;
                    };
                    log.lock().unwrap().push(body.clone());
                    let (status, reply) = answer(&body, &root, with_ptz, &presets);
                    let res = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/soap+xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                        reply.len()
                    );
                    let _ = sock.write_all(res.as_bytes()).await;
                });
            }
        });
        Self {
            url: format!("{base}/onvif/device_service"),
            requests,
        }
    }

    fn last(&self) -> String {
        self.requests.lock().unwrap().last().cloned().unwrap()
    }
}

async fn read_body(sock: &mut tokio::net::TcpStream) -> Option<String> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = sock.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        let text = String::from_utf8_lossy(&buf);
        if let Some(end) = text.find("\r\n\r\n") {
            let len: usize = text[..end]
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse().ok())
                })
                .flatten()?;
            if buf.len() >= end + 4 + len {
                return Some(String::from_utf8_lossy(&buf[end + 4..end + 4 + len]).into_owned());
            }
        }
    }
}

/// The text of the first `open...>` element up to `close`; `open` ending
/// in `>` matches only an element without attributes.
fn between<'a>(s: &'a str, open: &str, close: &str) -> Option<&'a str> {
    let start = s.find(open)? + open.len();
    let start = if open.ends_with('>') {
        start
    } else {
        start + s[start..].find('>')? + 1
    };
    let end = start + s[start..].find(close)?;
    Some(&s[start..end])
}

/// Whether the WS-Security digest matches [`PASSWORD`].
fn authorized(body: &str) -> bool {
    let (Some(user), Some(digest), Some(nonce), Some(created)) = (
        between(body, "<Username>", "</Username>"),
        between(body, "<Password", "</Password>"),
        between(body, "<Nonce", "</Nonce>"),
        between(body, "<Created", "</Created>"),
    ) else {
        return false;
    };
    let b64 = base64::engine::general_purpose::STANDARD;
    let mut h = Sha1::new();
    h.update(b64.decode(nonce).unwrap());
    h.update(created.as_bytes());
    h.update(PASSWORD.as_bytes());
    user == USER && digest == b64.encode(h.finalize())
}

fn envelope(body: &str) -> String {
    format!(
        r#"<?xml version="1.0"?><s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:tt="http://www.onvif.org/ver10/schema" xmlns:tptz="http://www.onvif.org/ver20/ptz/wsdl" xmlns:trt="http://www.onvif.org/ver10/media/wsdl" xmlns:tds="http://www.onvif.org/ver10/device/wsdl"><s:Body>{body}</s:Body></s:Envelope>"#
    )
}

fn fault(subcode: &str, text: &str) -> String {
    envelope(&format!(
        r#"<s:Fault><s:Code><s:Value>s:Sender</s:Value><s:Subcode><s:Value>ter:{subcode}</s:Value></s:Subcode></s:Code><s:Reason><s:Text xml:lang="en">{text}</s:Text></s:Reason></s:Fault>"#
    ))
}

type Presets = Arc<Mutex<Vec<(String, String)>>>;

fn answer(body: &str, root: &str, with_ptz: bool, presets: &Presets) -> (&'static str, String) {
    if !authorized(body) {
        return (
            "400 Bad Request",
            fault("NotAuthorized", "Sender not authorized"),
        );
    }
    let ok = |b: String| ("200 OK", envelope(&b));
    if body.contains("<GetCapabilities") {
        let ptz = if with_ptz {
            format!("<tt:PTZ><tt:XAddr>{root}/onvif/ptz</tt:XAddr></tt:PTZ>")
        } else {
            String::new()
        };
        return ok(format!(
            "<tds:GetCapabilitiesResponse><tds:Capabilities><tt:Media><tt:XAddr>{root}/onvif/media</tt:XAddr></tt:Media>{ptz}</tds:Capabilities></tds:GetCapabilitiesResponse>"
        ));
    }
    if body.contains("<GetProfiles") {
        return ok(r#"<trt:GetProfilesResponse>
<trt:Profiles token="fixed_main"><tt:VideoEncoderConfiguration><tt:Resolution><tt:Width>3840</tt:Width><tt:Height>2160</tt:Height></tt:Resolution></tt:VideoEncoderConfiguration></trt:Profiles>
<trt:Profiles token="dome&amp;1"><tt:VideoEncoderConfiguration><tt:Resolution><tt:Width>1920</tt:Width><tt:Height>1080</tt:Height></tt:Resolution></tt:VideoEncoderConfiguration><tt:PTZConfiguration token="ptz0"/></trt:Profiles>
</trt:GetProfilesResponse>"#.into());
    }
    if body.contains("<GetPresets") {
        let list: String = presets
            .lock()
            .unwrap()
            .iter()
            .map(|(t, n)| {
                format!(r#"<tptz:Preset token="{t}"><tt:Name>{n}</tt:Name></tptz:Preset>"#)
            })
            .collect();
        return ok(format!(
            "<tptz:GetPresetsResponse>{list}<tptz:Preset token=\"9\"/></tptz:GetPresetsResponse>"
        ));
    }
    if body.contains("<GotoPreset") {
        let token = between(body, "<PresetToken", "</PresetToken>").unwrap_or_default();
        if token == "9" || presets.lock().unwrap().iter().any(|(t, _)| t == token) {
            return ok("<tptz:GotoPresetResponse/>".into());
        }
        return (
            "500 Internal Server Error",
            fault("NoToken", "No such PTZ preset"),
        );
    }
    if body.contains("<SetPreset") {
        let name = between(body, "<PresetName", "</PresetName>")
            .unwrap_or("new")
            .to_owned();
        let mut list = presets.lock().unwrap();
        let token = between(body, "<PresetToken", "</PresetToken>")
            .map(str::to_owned)
            .unwrap_or_else(|| (list.len() + 1).to_string());
        list.retain(|(t, _)| *t != token);
        list.push((token.clone(), name));
        return ok(format!("<tptz:SetPresetResponse><tptz:PresetToken>{token}</tptz:PresetToken></tptz:SetPresetResponse>"));
    }
    if body.contains("<ContinuousMove") || body.contains("<Stop") {
        return ok("<tptz:Response/>".into());
    }
    (
        "500 Internal Server Error",
        fault("ActionNotSupported", "unknown"),
    )
}

#[tokio::test]
async fn moves_stops_and_handles_presets() {
    let cam = FakeCamera::start(true).await;
    let ptz = PtzCamera::connect(&cam.url, Some((USER, PASSWORD)))
        .await
        .unwrap();

    ptz.continuous_move(0.5, -0.25, 0.0, Some(Duration::from_millis(1500)))
        .await
        .unwrap();
    let sent = cam.last();
    assert!(
        sent.contains("<ProfileToken>dome&amp;1</ProfileToken>"),
        "the profile with PTZ: {sent}"
    );
    assert!(sent.contains(r#"x="0.5" y="-0.25""#), "{sent}");
    assert!(sent.contains("<Timeout>PT1.500S</Timeout>"), "{sent}");

    ptz.stop().await.unwrap();
    let sent = cam.last();
    assert!(
        sent.contains("<PanTilt>true</PanTilt><Zoom>true</Zoom>"),
        "{sent}"
    );

    let presets = ptz.presets().await.unwrap();
    assert_eq!(
        presets,
        vec![
            PtzPreset {
                token: "1".into(),
                name: Some("Home".into())
            },
            PtzPreset {
                token: "2".into(),
                name: Some("Gate".into())
            },
            PtzPreset {
                token: "9".into(),
                name: None
            },
        ]
    );
    ptz.goto_preset("2").await.unwrap();
    assert_eq!(
        ptz.goto_preset("7").await,
        Err(PtzError::UnknownPreset("7".into()))
    );

    let token = ptz.set_preset(Some("Door <A>"), None).await.unwrap();
    assert_eq!(token, "3");
    assert!(cam
        .last()
        .contains("<PresetName>Door &lt;A&gt;</PresetName>"));
    assert_eq!(
        ptz.set_preset(Some("Home 2"), Some("1")).await.unwrap(),
        "1"
    );
    let names: Vec<_> = ptz
        .presets()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|p| p.name)
        .collect();
    assert_eq!(names, ["Gate", "Door <A>", "Home 2"]);
}

#[tokio::test]
async fn reports_wrong_credentials_missing_ptz_and_no_camera() {
    let cam = FakeCamera::start(true).await;
    assert_eq!(
        PtzCamera::connect(&cam.url, Some((USER, "wrong")))
            .await
            .unwrap_err(),
        PtzError::NotAuthorized
    );
    let fixed = FakeCamera::start(false).await;
    assert_eq!(
        PtzCamera::connect(&fixed.url, Some((USER, PASSWORD)))
            .await
            .unwrap_err(),
        PtzError::NoPtz
    );
    assert!(matches!(
        PtzCamera::connect("http://127.0.0.1:1/onvif/device_service", None).await,
        Err(PtzError::Unreachable(_))
    ));
}
