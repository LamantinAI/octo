//! Detect the provider's silence using received Opus packets.

use std::time::{Duration, Instant};

use crate::ogg::{is_speech, opus_frame_samples_48k};

pub(super) const NO_SPEECH_TIMEOUT: Duration = Duration::from_secs(20);
pub(super) const TAIL_KEEP_FRAMES: usize = 15;

// Three seconds of contiguous received silence on the 48 kHz Opus timeline.
const END_OF_SPEECH_SAMPLES: u64 = 3 * 48_000;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Verdict {
    Listening,
    SpeechEnded,
    NoSpeech,
}

#[derive(Default)]
pub(super) struct SpeechWatch {
    first_audio: Option<Instant>,
    heard_speech: bool,
    next_rtp_time: Option<u64>,
    silent_samples: u64,
}

impl SpeechWatch {
    pub(super) fn observe(&mut self, frame: &[u8], rtp_time: u64, now: Instant) {
        let samples = opus_frame_samples_48k(frame);
        if samples == 0 {
            return;
        }
        self.first_audio.get_or_insert(now);
        if is_speech(frame) {
            self.heard_speech = true;
            self.silent_samples = 0;
        } else if self.heard_speech {
            if self.next_rtp_time != Some(rtp_time) {
                self.silent_samples = 0;
            }
            self.silent_samples += samples;
        }
        self.next_rtp_time = Some(rtp_time + samples);
    }

    pub(super) fn heard_speech(&self) -> bool {
        self.heard_speech
    }

    pub(super) fn verdict(&self, now: Instant) -> Verdict {
        if self.silent_samples >= END_OF_SPEECH_SAMPLES {
            return Verdict::SpeechEnded;
        }
        if !self.heard_speech
            && self
                .first_audio
                .is_some_and(|at| now.duration_since(at) >= NO_SPEECH_TIMEOUT)
        {
            return Verdict::NoSpeech;
        }
        Verdict::Listening
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::{END_OF_SPEECH_SAMPLES, NO_SPEECH_TIMEOUT, SpeechWatch, Verdict};
    use crate::call::SAMPLES_PER_FRAME;

    const SILENT: [u8; 3] = [0xd8, 0xff, 0xfe];
    const SPOKEN: [u8; 4] = [0xd8, 0x01, 0x02, 0x03];

    #[test]
    fn silence_without_speech_fails_only_after_start_deadline() {
        let now = Instant::now();
        let mut watch = SpeechWatch::default();
        watch.observe(&SILENT, 0, now);
        assert_eq!(
            watch.verdict(now + Duration::from_secs(1)),
            Verdict::Listening
        );
        assert_eq!(watch.verdict(now + NO_SPEECH_TIMEOUT), Verdict::NoSpeech);
        assert!(!watch.heard_speech());
    }

    #[test]
    fn contiguous_received_silence_ends_the_recording() {
        let now = Instant::now();
        let mut watch = SpeechWatch::default();
        watch.observe(&SPOKEN, 0, now);
        for timestamp in
            (SAMPLES_PER_FRAME..END_OF_SPEECH_SAMPLES).step_by(SAMPLES_PER_FRAME as usize)
        {
            watch.observe(&SILENT, timestamp, now);
        }
        assert_eq!(
            watch.verdict(now + Duration::from_secs(3)),
            Verdict::Listening
        );
        watch.observe(&SILENT, END_OF_SPEECH_SAMPLES, now);
        assert_eq!(
            watch.verdict(now + Duration::from_secs(3)),
            Verdict::SpeechEnded
        );
    }

    #[test]
    fn delivery_gap_is_not_silence_and_speech_can_resume() {
        let now = Instant::now();
        let mut watch = SpeechWatch::default();
        watch.observe(&SPOKEN, 0, now);
        watch.observe(&SILENT, SAMPLES_PER_FRAME, now);
        let after_gap = now + Duration::from_secs(6);
        assert_eq!(watch.verdict(after_gap), Verdict::Listening);
        watch.observe(&SPOKEN, 6 * 48_000, after_gap);
        assert!(watch.heard_speech());
        assert_eq!(
            watch.verdict(after_gap + NO_SPEECH_TIMEOUT),
            Verdict::Listening
        );
    }

    #[test]
    fn missing_rtp_samples_break_the_silence_run() {
        let now = Instant::now();
        let mut watch = SpeechWatch::default();
        watch.observe(&SPOKEN, 0, now);
        for timestamp in
            (SAMPLES_PER_FRAME..END_OF_SPEECH_SAMPLES).step_by(SAMPLES_PER_FRAME as usize)
        {
            watch.observe(&SILENT, timestamp, now);
        }
        watch.observe(&SILENT, END_OF_SPEECH_SAMPLES + SAMPLES_PER_FRAME, now);
        assert_eq!(
            watch.verdict(now + Duration::from_secs(3)),
            Verdict::Listening
        );
    }
}
