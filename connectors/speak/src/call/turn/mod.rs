//! Start scheduling and completion for the negotiated voice events channel.

use std::time::{Duration, Instant};

use serde_json::{Value, from_slice};
use str0m::channel::ChannelId;

const RESTART_AFTER: Duration = Duration::from_secs(3);
const BACKPRESSURE_RETRY: Duration = Duration::from_millis(100);
const MAX_STARTS: u32 = 4;
const TAIL_GRACE: Duration = Duration::from_secs(1);

pub(super) struct VoiceTurn<C = ChannelId> {
    channel: C,
    open: bool,
    starts: u32,
    next_send_at: Option<Instant>,
    stop_at: Option<Instant>,
}

impl<C: Copy + PartialEq> VoiceTurn<C> {
    pub(super) fn new(channel: C) -> Self {
        Self {
            channel,
            open: false,
            starts: 0,
            next_send_at: None,
            stop_at: None,
        }
    }

    pub(super) fn channel_opened(&mut self, channel: C) {
        if channel == self.channel {
            self.open = true;
        }
    }

    pub(super) fn on_event(&mut self, channel: C, data: &[u8], now: Instant) -> Oai {
        if channel != self.channel {
            return Oai::Other;
        }
        let event = parse_oai(data);
        if matches!(event, Oai::TurnDone(_)) {
            self.stop_at.get_or_insert(now + TAIL_GRACE);
        }
        event
    }

    pub(super) fn start_due(&self, now: Instant, heard_speech: bool) -> Option<C> {
        (self.open
            && !heard_speech
            && !self.finishing()
            && self.starts < MAX_STARTS
            && self.next_send_at.is_none_or(|at| now >= at))
        .then_some(self.channel)
    }

    pub(super) fn record_send(&mut self, now: Instant, accepted: bool) -> Option<u32> {
        if accepted {
            self.starts += 1;
            self.next_send_at = Some(now + RESTART_AFTER);
            Some(self.starts)
        } else {
            self.next_send_at = Some(now + BACKPRESSURE_RETRY);
            None
        }
    }

    pub(super) fn finishing(&self) -> bool {
        self.stop_at.is_some()
    }

    pub(super) fn tail_complete(&self, now: Instant) -> bool {
        self.stop_at.is_some_and(|at| now >= at)
    }
}

/// The oai-events data-channel messages we act on.
pub(super) enum Oai {
    TurnDone(Option<String>),
    Error(String),
    Other,
}

pub(super) fn parse_oai(bytes: &[u8]) -> Oai {
    let Ok(v) = from_slice::<Value>(bytes) else {
        return Oai::Other;
    };
    match v.get("type").and_then(Value::as_str) {
        Some("turn.done") => Oai::TurnDone(
            v.get("turn")
                .and_then(|t| t.get("transcript"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
        ),
        Some("error") => Oai::Error(
            v.get("error")
                .and_then(|e| e.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string(),
        ),
        _ => Oai::Other,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::{BACKPRESSURE_RETRY, MAX_STARTS, Oai, RESTART_AFTER, TAIL_GRACE, VoiceTurn};

    const DONE: &[u8] = br#"{"type":"turn.done"}"#;

    #[test]
    fn only_the_negotiated_channel_can_start_and_complete_a_turn() {
        let now = Instant::now();
        let mut turn = VoiceTurn::new(7);
        turn.channel_opened(8);
        assert_eq!(turn.start_due(now, false), None);
        assert!(matches!(turn.on_event(8, DONE, now), Oai::Other));
        turn.channel_opened(7);
        assert_eq!(turn.start_due(now, false), Some(7));
        assert!(matches!(turn.on_event(7, DONE, now), Oai::TurnDone(None)));
        assert!(turn.finishing());
    }

    #[test]
    fn turn_done_before_audio_stops_retries_but_keeps_the_tail_open() {
        let now = Instant::now();
        let mut turn = VoiceTurn::new(7);
        turn.channel_opened(7);
        assert_eq!(turn.record_send(now, true), Some(1));
        let retry = now + RESTART_AFTER;
        assert_eq!(turn.start_due(retry, false), Some(7));
        turn.on_event(7, DONE, retry);
        assert_eq!(turn.start_due(retry, false), None);
        assert!(!turn.tail_complete(retry));
        assert!(turn.tail_complete(retry + TAIL_GRACE));
        assert_eq!(turn.start_due(retry + TAIL_GRACE, false), None);
    }

    #[test]
    fn refused_writes_do_not_exhaust_the_accepted_start_budget() {
        let mut now = Instant::now();
        let mut turn = VoiceTurn::new(7);
        turn.channel_opened(7);
        for _ in 0..MAX_STARTS + 1 {
            assert_eq!(turn.start_due(now, false), Some(7));
            assert_eq!(turn.record_send(now, false), None);
            assert_eq!(turn.start_due(now, false), None);
            now += BACKPRESSURE_RETRY;
        }
        assert_eq!(turn.start_due(now, true), None);
        for attempt in 1..=MAX_STARTS {
            assert_eq!(turn.start_due(now, false), Some(7));
            assert_eq!(turn.record_send(now, true), Some(attempt));
            assert_eq!(turn.start_due(now, false), None);
            now += RESTART_AFTER;
        }
        assert_eq!(turn.start_due(now, false), None);
    }
}
