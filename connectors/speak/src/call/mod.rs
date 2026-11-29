//! The call itself: the SDP offer/answer POST to ChatGPT Voice, then the sans-IO loop that
//! starts the turn, pumps the outbound "microphone" and records the inbound Opus frames.

use std::{
    net::{SocketAddr, UdpSocket},
    sync::Once,
    time::Instant,
};

use self::driver::drive_call;
use crate::{
    net::routable_ip,
    signal::{CallError, post_call},
};
use octo_core::control::CancellationToken;
use octo_openai_auth::Subscription;
use str0m::{
    Candidate, RtcConfig,
    change::SdpAnswer,
    media::{Direction, MediaKind},
};

mod driver;
mod speech;
mod turn;

/// One 20 ms Opus frame at 48 kHz is 960 samples — the outbound-silence and granule step.
pub(crate) const SAMPLES_PER_FRAME: u64 = 960;

/// A minimal valid 20 ms Opus frame (CELT fullband, near-silence). The call wants a
/// "microphone"; its content is irrelevant to a TTS turn, only the RTP flow matters.
pub(crate) const SILENCE_FRAME: [u8; 3] = [0xf8, 0xff, 0xfe];

/// Audio packets str0m waits for a reordered one before releasing a gap (default 15).
pub(crate) const REORDER_PACKETS: usize = 25;

/// A second RTP packet this far (or further) BEHIND the first is a sequence restart, not a
/// reorder — see [`drive_call`]'s primer handling.
pub(crate) const RESTART_MIN_BACKSTEP: u16 = 100;

/// str0m installs a process-wide crypto provider (for DTLS/SRTP); do it once.
pub(crate) static CRYPTO: Once = Once::new();
pub(crate) fn install_crypto() {
    CRYPTO.call_once(|| str0m::crypto::from_feature_flags().install_process_default());
}

/// Run one WebRTC call end-to-end: build the offer, POST it, accept the answer, then drive
/// the sans-IO loop (off the async runtime) collecting Opus frames into Ogg.
pub(crate) async fn synthesize(
    text: &str,
    voice: &str,
    sub: &Subscription,
    cancel: CancellationToken,
) -> Result<(Vec<u8>, Option<String>), CallError> {
    install_crypto();

    // Bind to the default-route IP (not 0.0.0.0): the ICE agent only accepts traffic whose
    // destination is one of our host candidates, so the socket's address must BE the
    // candidate. The offer carries it before we POST (non-trickle ICE).
    let socket = UdpSocket::bind(SocketAddr::new(routable_ip()?, 0))
        .map_err(|e| format!("bind udp: {e}"))?;
    let local = socket.local_addr().map_err(|e| e.to_string())?;

    let mut rtc = RtcConfig::new()
        // A recording has no playout deadline, so hold out a little longer than the default
        // (15) for reordered audio before releasing a gap; not much longer, or frames stuck
        // behind a lost packet near the end of the turn would miss the tail window.
        .set_reordering_size_audio(REORDER_PACKETS)
        .build(Instant::now());
    let candidate = Candidate::host(local, "udp").map_err(|e| format!("host candidate: {e}"))?;
    rtc.add_local_candidate(candidate);

    // One SendRecv audio m-line (the call wants a "mic") + the oai-events data channel.
    let mut api = rtc.sdp_api();
    let mid = api.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
    let events = api.add_channel("oai-events".to_string());
    let (offer, pending) = api.apply().ok_or("no SDP changes to apply")?;
    let offer_sdp = offer.to_sdp_string();

    let answer_sdp = post_call(&offer_sdp, text, voice, sub).await?;
    let answer =
        SdpAnswer::from_sdp_string(&answer_sdp).map_err(|e| format!("parse SDP answer: {e}"))?;
    rtc.sdp_api()
        .accept_answer(pending, answer)
        .map_err(|e| format!("accept SDP answer: {e}"))?;

    // The poll loop is blocking (a std UdpSocket with a read timeout); keep it off the
    // async runtime.
    let recorded =
        tokio::task::spawn_blocking(move || drive_call(rtc, socket, local, mid, events, cancel))
            .await
            .map_err(|e| format!("speak task panicked: {e}"))?;
    Ok(recorded?)
}

#[cfg(test)]
mod tests {
    use super::turn::{Oai, parse_oai};

    #[test]
    fn oai_events_are_classified() {
        assert!(matches!(
            parse_oai(br#"{"type":"turn.done","turn":{"transcript":"hi"}}"#),
            Oai::TurnDone(Some(t)) if t == "hi"
        ));
        assert!(matches!(
            parse_oai(br#"{"type":"turn.done","turn":{}}"#),
            Oai::TurnDone(None)
        ));
        assert!(
            matches!(parse_oai(br#"{"type":"error","error":{"message":"boom"}}"#), Oai::Error(e) if e == "boom")
        );
        assert!(matches!(parse_oai(b"not json"), Oai::Other));
    }

    /// LIVE: synthesize a real voice note against the ChatGPT Voice call endpoint.
    /// Ignored by default (hits the network, needs a real subscription auth.json, and — for
    /// media to flow — a publicly routable host, so it connects on the deploy but may not
    /// behind NAT):
    ///   SPEAK_TEXT="Hello" SPEAK_OUT=/tmp/speak.ogg \
    ///     cargo test -p octo-connector-speak live_speak -- --ignored --nocapture
    /// The token store defaults to $HOME/.codex/auth.json (override with ALBERT_AUTH_JSON).
    #[tokio::test]
    #[ignore = "hits chatgpt.com; needs a real subscription auth.json + a routable host"]
    async fn live_speak() {
        use super::synthesize;
        use octo_core::control::CancellationToken;
        use octo_openai_auth::SubscriptionAuth;
        use std::path::PathBuf;
        use tracing_subscriber::{EnvFilter, fmt};

        // RUST_LOG=octo_connector_speak=debug shows every received frame.
        let _ = fmt()
            .with_env_filter(EnvFilter::from_default_env())
            .with_test_writer()
            .try_init();

        let text = std::env::var("SPEAK_TEXT").unwrap_or_else(|_| {
            "Hi! This is Albert, speaking straight through the subscription.".into()
        });
        let voice = std::env::var("SPEAK_VOICE").unwrap_or_else(|_| "cove".into());
        let out = std::env::var("SPEAK_OUT").unwrap_or_else(|_| "/tmp/speak.ogg".into());
        let auth_path = std::env::var("ALBERT_AUTH_JSON").unwrap_or_else(|_| {
            format!("{}/.codex/auth.json", std::env::var("HOME").expect("HOME"))
        });

        let auth = SubscriptionAuth::new(PathBuf::from(auth_path));
        let sub = auth.fresh().await.expect("a fresh subscription token");
        let (ogg, transcript) = synthesize(&text, &voice, &sub, CancellationToken::new())
            .await
            .expect("the call synthesizes speech");
        std::fs::write(&out, &ogg).expect("write the ogg");
        println!(
            "\n=== SPOKE {} bytes -> {out} (voice={voice}) ===",
            ogg.len()
        );
        if let Some(t) = transcript {
            println!("[said] {t}");
        }
        assert!(
            ogg.len() > 512,
            "a real recording should be more than a page of Ogg"
        );
    }
}
