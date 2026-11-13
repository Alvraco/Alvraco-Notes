//! A hybrid logical clock: the order in which changes made on different devices are put together.
//!
//! A stamp is milliseconds, a counter and the id of the device that made it. Two stamps are never equal
//! across devices (the id breaks the tie) and a device's own stamps only ever grow, even if its clock goes
//! backwards. The text form (`Display`) is fixed-width hex followed by the id, so comparing the strings is
//! comparing the stamps: SQLite can order and cut by it (`hlc > cursor`).

use std::fmt;
use std::str::FromStr;

/// How far ahead of the local clock a stamp from another device may be. A device whose clock is further
/// ahead would drag this one's stamps up for ever (and win every conflict), so what it sends is refused.
pub const MAX_DRIFT_MS: u64 = 24 * 60 * 60 * 1000;

const MAX_DEVICE_LEN: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Hlc {
    pub ms: u64,
    pub counter: u32,
    pub device: String,
}

impl fmt::Display for Hlc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}{:08x}{}", self.ms, self.counter, self.device)
    }
}

impl FromStr for Hlc {
    type Err = String;

    /// What arrives from another device is not trusted: nothing is indexed, every part is checked.
    fn from_str(s: &str) -> Result<Self, String> {
        let bad = || format!("not a clock stamp: {:?}", s.chars().take(40).collect::<String>());
        let ms = s.get(..16).and_then(|h| u64::from_str_radix(h, 16).ok()).ok_or_else(bad)?;
        let counter = s.get(16..24).and_then(|h| u32::from_str_radix(h, 16).ok()).ok_or_else(bad)?;
        let device = s.get(24..).ok_or_else(bad)?;
        let canonical = !device.is_empty() && device.len() <= MAX_DEVICE_LEN && device.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        // from_str_radix takes a leading `+`: only the exact text `Display` writes is a stamp
        let hlc = Hlc {
            ms,
            counter,
            device: device.to_string(),
        };
        if canonical && hlc.to_string() == s {
            Ok(hlc)
        } else {
            Err(bad())
        }
    }
}

impl Hlc {
    /// Whether it comes from a clock further ahead than `MAX_DRIFT_MS` of `now_ms`.
    pub fn too_far_ahead(&self, now_ms: u64) -> bool {
        self.ms > now_ms.saturating_add(MAX_DRIFT_MS)
    }
}

/// The last stamp a device made or saw.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Clock {
    ms: u64,
    counter: u32,
}

impl Clock {
    pub fn from_last(last: Option<&Hlc>) -> Self {
        last.map_or_else(Clock::default, |h| Clock { ms: h.ms, counter: h.counter })
    }

    /// The stamp for a change made now (`now_ms` is the wall clock), always greater than the previous one.
    pub fn tick(&mut self, now_ms: u64, device: &str) -> Hlc {
        if now_ms > self.ms {
            self.ms = now_ms;
            self.counter = 0;
        } else if let Some(next) = self.counter.checked_add(1) {
            self.counter = next;
        } else {
            self.ms = self.ms.saturating_add(1);
            self.counter = 0;
        }
        Hlc {
            ms: self.ms,
            counter: self.counter,
            device: device.to_string(),
        }
    }

    /// A stamp came from another device: later stamps here are greater than it. Refused when it is further
    /// ahead than `MAX_DRIFT_MS`.
    pub fn observe(&mut self, remote: &Hlc, now_ms: u64) -> Result<(), String> {
        if remote.too_far_ahead(now_ms) {
            return Err("The other device's clock is more than a day ahead".to_string());
        }
        if (remote.ms, remote.counter) > (self.ms, self.counter) {
            self.ms = remote.ms;
            self.counter = remote.counter;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "aaaaaaaa-0000-4000-8000-000000000001";
    const B: &str = "bbbbbbbb-0000-4000-8000-000000000002";

    #[test]
    fn a_devices_stamps_only_grow_even_when_its_clock_goes_back() {
        let mut clock = Clock::default();
        let first = clock.tick(1_000, A);
        let same_ms = clock.tick(1_000, A);
        let back = clock.tick(500, A);
        let forward = clock.tick(2_000, A);
        assert!(first < same_ms && same_ms < back && back < forward);
        assert_eq!(forward.counter, 0, "a newer millisecond starts the counter again");
        assert_eq!((back.ms, back.counter), (1_000, 2), "the clock went back: the counter carries on");
    }

    #[test]
    fn a_full_counter_moves_to_the_next_millisecond() {
        let mut clock = Clock { ms: 7, counter: u32::MAX };
        let h = clock.tick(0, A);
        assert_eq!((h.ms, h.counter), (8, 0));
    }

    #[test]
    fn the_order_is_total_and_the_text_sorts_like_the_stamp() {
        let stamps = [
            Hlc {
                ms: 0,
                counter: 0,
                device: A.into(),
            },
            Hlc {
                ms: 0,
                counter: 0,
                device: B.into(),
            },
            Hlc {
                ms: 0,
                counter: 1,
                device: A.into(),
            },
            Hlc {
                ms: 255,
                counter: 0,
                device: A.into(),
            },
            Hlc {
                ms: 4096,
                counter: 0,
                device: A.into(),
            },
            Hlc {
                ms: u64::MAX,
                counter: u32::MAX,
                device: B.into(),
            },
        ];
        for x in &stamps {
            for y in &stamps {
                assert_eq!(x.cmp(y), x.to_string().cmp(&y.to_string()), "{x} vs {y}");
            }
            assert_eq!(x.to_string().parse::<Hlc>().unwrap(), *x, "text and back");
        }
        assert!(stamps[0] < stamps[1], "same instant on two devices: the id breaks the tie");
    }

    #[test]
    fn what_is_not_a_stamp_is_refused_without_panicking() {
        let ok = Hlc {
            ms: 1,
            counter: 2,
            device: A.into(),
        }
        .to_string();
        for bad in [
            "",
            "0",
            &ok[..23],                  // cut inside the counter
            &format!("{}é", &ok[..24]), // multi-byte right where the id starts
            &format!("é{}", &ok[2..]),  // ... and in the number
            &format!("+{}", &ok[1..]),  // from_str_radix would take the sign
            &format!("{}A", &ok[..24]), // upper case: not the text Display writes
            &ok[..24],                  // no device
            &format!("{ok}{ok}{ok}"),   // an id too long
            &format!("{} ", ok),
        ] {
            assert!(bad.parse::<Hlc>().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_stamp_from_another_device_moves_the_clock_but_a_far_future_one_is_refused() {
        let mut clock = Clock::default();
        let remote = Hlc {
            ms: 10_000,
            counter: 3,
            device: B.into(),
        };
        clock.observe(&remote, 9_000).unwrap();
        let mine = clock.tick(9_500, A);
        assert!(mine > remote, "after seeing it, what is written here wins over it");

        let far = Hlc {
            ms: 9_000 + MAX_DRIFT_MS + 1,
            counter: 0,
            device: B.into(),
        };
        let before = clock.clone();
        assert!(clock.observe(&far, 9_000).is_err());
        assert_eq!(clock, before, "a refused stamp changes nothing");
        let edge = Hlc {
            ms: 9_000 + MAX_DRIFT_MS,
            counter: 0,
            device: B.into(),
        };
        assert!(clock.observe(&edge, 9_000).is_ok());
    }
}
