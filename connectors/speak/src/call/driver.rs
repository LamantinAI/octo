//! Poll loop for the negotiated voice call and its Opus recording.

use std::{
    io::ErrorKind,
    net::{SocketAddr, UdpSocket},
    time::{Duration, Instant},
};

use octo_core::control::CancellationToken;
use str0m::{
    Event, IceConnectionState, Input, Output, Rtc,
    channel::ChannelId,
    format::Codec,
    media::{Frequency, MediaTime, Mid, Pt},
};
use tracing::{debug, info, warn};

use super::{
    RESTART_MIN_BACKSTEP, SAMPLES_PER_FRAME, SILENCE_FRAME,
    speech::{NO_SPEECH_TIMEOUT, SpeechWatch, TAIL_KEEP_FRAMES, Verdict},
    turn::{Oai, VoiceTurn},
};
use crate::{
    net::{NetStats, feed, rtp_seq},
    ogg::{MAX_FILL_FRAMES, Recorder, finish},
    signal::start_turn_event,
};

/// Give the WebRTC connection this long to produce the first audio frame.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// Hard ceiling on one recording, in case neither `turn.done` nor the end of speech lands.
pub(crate) const TURN_TIMEOUT: Duration = Duration::from_secs(180);

/// The sans-IO loop: pump 20 ms outbound silence once connected, collect inbound Opus
/// frames, and stop shortly after `turn.done` (so the audio tail lands) — or, if it never
/// comes, once the speech has ended; a voice that only streams silence fails the turn. Returns the muxed
/// Ogg and the model's own transcript (if it reported one).
pub(super) fn drive_call(
    mut rtc: Rtc,
    socket: UdpSocket,
    local: SocketAddr,
    mid: Mid,
    events: ChannelId,
    cancel: CancellationToken,
) -> Result<(Vec<u8>, Option<String>), String> {
    let opus_pt = opus_pt(&rtc).ok_or("no Opus payload type negotiated")?;

    let mut rec = Recorder::default();
    let mut speech = SpeechWatch::default();
    let mut turn = VoiceTurn::new(events);
    let mut net = NetStats::default();
    let mut transcript: Option<String> = None;
    let mut connected = false;

    let start = Instant::now();
    let mut out_ts: u64 = 0;
    let mut next_silence = start;
    let mut buf = vec![0u8; 2000];
    // The peer opens the audio with a lone "primer" packet (3 bytes of silence), then
    // restarts the stream on the SAME SSRC with a fresh sequence number. When the restart
    // lands numerically behind the primer, str0m's receive register reads every real packet
    // as an old duplicate and drops the whole utterance. So the first RTP packet is held
    // until the second shows which way the sequence went, and a primer the peer abandoned
    // never reaches str0m. (RTP headers are not encrypted under SRTP, so this is readable
    // before str0m.) A forward restart is left alone: str0m accepts it, and dropping the
    // primer there would desync the SRTP rollover counter.
    let mut primer: Option<(u16, Vec<u8>, SocketAddr)> = None;
    let mut rtp_started = false;

    loop {
        if cancel.is_cancelled() {
            return Err("voice call cancelled".into());
        }
        // Drain poll_output fully after every input; the loop ends when it yields a Timeout.
        let timeout = loop {
            match rtc.poll_output().map_err(|e| format!("rtc: {e}"))? {
                Output::Timeout(t) => break t,
                Output::Transmit(t) => {
                    let _ = socket.send_to(&t.contents, t.destination);
                }
                Output::Event(Event::Connected) => {
                    // ICE + DTLS are up: media writes are no longer dropped. Start the
                    // silence clock now, not at `start`, so there is no catch-up burst.
                    connected = true;
                    next_silence = Instant::now();
                }
                // Before the first connect, str0m may report Disconnected while checks are
                // still running; only a drop of an established call ends the recording.
                Output::Event(Event::IceConnectionStateChange(
                    IceConnectionState::Disconnected,
                )) if connected => {
                    warn!(
                        frames = rec.frames.len(),
                        "speak: call disconnected before turn.done"
                    );
                    if !speech.heard_speech() {
                        return Err("the voice call dropped before saying anything".into());
                    }
                    rec.trim_silent_tail(TAIL_KEEP_FRAMES);
                    return finish(rec, transcript);
                }
                Output::Event(Event::MediaData(m)) => {
                    let (first, last) = (**m.seq_range.start(), **m.seq_range.end());
                    debug!(
                        at_ms = start.elapsed().as_millis() as u64,
                        seq = first,
                        ts = m.time.numer(),
                        bytes = m.data.len(),
                        contiguous = m.contiguous,
                        "speak: frame"
                    );
                    // A jump past a second of packets is the peer restarting its sequence
                    // (see the primer handling), not loss.
                    let skipped = rec
                        .last_seq
                        .map_or(0, |prev| first.saturating_sub(prev + 1));
                    if skipped <= MAX_FILL_FRAMES {
                        rec.seq_lost += skipped;
                    }
                    rec.last_seq = Some(last);
                    speech.observe(&m.data, m.time.numer(), Instant::now());
                    rec.push(m.time.numer(), &m.data);
                }
                // The voice waits for input before it speaks; the turn is started (and
                // restarted while silent) by the start-turn check below the drain.
                Output::Event(Event::ChannelOpen(cid, _)) => turn.channel_opened(cid),
                Output::Event(Event::ChannelData(d)) => {
                    match turn.on_event(d.id, &d.data, Instant::now()) {
                        Oai::TurnDone(t) => transcript = t,
                        Oai::Error(e) => return Err(format!("voice session error: {e}")),
                        Oai::Other => {}
                    }
                }
                Output::Event(_) => {}
            }
        };

        let now = Instant::now();
        if let Some(cid) = turn.start_due(now, speech.heard_speech()) {
            let event = start_turn_event();
            let mut channel = rtc.channel(cid).ok_or("the events channel is gone")?;
            let accepted = channel
                .write(false, event.as_bytes())
                .map_err(|e| format!("start the voice turn: {e}"))?;
            if let Some(attempt) = turn.record_send(now, accepted) {
                debug!(attempt, "speak: turn started");
            }
        }
        if turn.tail_complete(now) {
            info!(
                frames = rec.frames.len(),
                filled = rec.filled,
                seq_lost = rec.seq_lost,
                "speak: turn.done"
            );
            info!(?net, "speak: network");
            return finish(rec, transcript);
        }
        if !turn.finishing() {
            match speech.verdict(now) {
                Verdict::SpeechEnded => {
                    info!(
                        frames = rec.frames.len(),
                        "speak: speech ended without turn.done; closing on silence"
                    );
                    info!(?net, "speak: network");
                    rec.trim_silent_tail(TAIL_KEEP_FRAMES);
                    return finish(rec, transcript);
                }
                Verdict::NoSpeech => {
                    warn!(
                        frames = rec.frames.len(),
                        "speak: the voice streamed only silence"
                    );
                    return Err(format!(
                        "the voice answered with silence — no speech within {} s",
                        NO_SPEECH_TIMEOUT.as_secs()
                    ));
                }
                Verdict::Listening => {}
            }
            if rec.frames.is_empty() && now.duration_since(start) > CONNECT_TIMEOUT {
                return Err(format!(
                    "no audio within {} s — WebRTC did not connect",
                    CONNECT_TIMEOUT.as_secs()
                ));
            }
            if now.duration_since(start) > TURN_TIMEOUT {
                warn!(
                    frames = rec.frames.len(),
                    "speak: no turn.done within the ceiling — recording may be cut short"
                );
                if !speech.heard_speech() {
                    return Err("the voice said nothing before the call's ceiling".into());
                }
                rec.trim_silent_tail(TAIL_KEEP_FRAMES);
                return finish(rec, transcript);
            }
        }

        // Feed the "microphone": one 20 ms silence frame per due tick.
        if connected {
            while next_silence <= now {
                if let Some(writer) = rtc.writer(mid) {
                    let rtp = MediaTime::new(out_ts, Frequency::FORTY_EIGHT_KHZ);
                    match writer.write(opus_pt, now, rtp, SILENCE_FRAME.to_vec()) {
                        Ok(()) => net.mic_sent += 1,
                        Err(e) => {
                            if net.mic_failed == 0 {
                                warn!(error = %e, "speak: writing the outbound silence failed");
                            }
                            net.mic_failed += 1;
                        }
                    }
                }
                out_ts += SAMPLES_PER_FRAME;
                next_silence += Duration::from_millis(20);
            }
        }

        // Always read the socket (ICE can't complete otherwise), waiting until str0m's own
        // timeout — capped at the next silence tick once connected. The 1 ms floor keeps a
        // past-due timeout from turning this into a busy spin.
        let mut wait = timeout.saturating_duration_since(now);
        if connected {
            wait = wait.min(next_silence.saturating_duration_since(now));
        }
        let wait = wait.clamp(Duration::from_millis(1), Duration::from_millis(20));
        socket
            .set_read_timeout(Some(wait))
            .map_err(|e| e.to_string())?;
        match socket.recv_from(&mut buf) {
            Ok((n, source)) => {
                let datagram = &buf[..n];
                net.count(datagram, source);
                match rtp_seq(datagram) {
                    Some(seq) if !rtp_started => match primer.take() {
                        None => primer = Some((seq, datagram.to_vec(), source)),
                        Some((held_seq, held, held_source)) => {
                            rtp_started = true;
                            if (RESTART_MIN_BACKSTEP..0x8000).contains(&held_seq.wrapping_sub(seq))
                            {
                                debug!(
                                    held_seq,
                                    seq,
                                    "speak: dropping the stream primer; the peer restarted its sequence"
                                );
                            } else {
                                feed(&mut rtc, &held, held_source, local)?;
                            }
                            feed(&mut rtc, datagram, source, local)?;
                        }
                    },
                    _ => feed(&mut rtc, datagram, source, local)?,
                }
            }
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Err(e) => return Err(format!("udp recv: {e}")),
        }
        // Timers are driven only by Input::Timeout; under a steady packet stream the read
        // never times out, so feed a due timeout explicitly.
        if Instant::now() >= timeout {
            rtc.handle_input(Input::Timeout(Instant::now()))
                .map_err(|e| e.to_string())?;
        }
    }
}

/// The negotiated Opus payload type for outbound writes.
fn opus_pt(rtc: &Rtc) -> Option<Pt> {
    rtc.codec_config()
        .params()
        .iter()
        .find(|p| p.spec().codec == Codec::Opus)
        .map(|p| p.pt())
}
