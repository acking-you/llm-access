//! Adapted from pb-mapper-auth timing_wheel.rs, revision 94b60d1.
//! Renewal schedules the same Arc; old routes only release their references.

// MIT License
//
// Copyright (c) 2026 LB7666
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

use std::{collections::VecDeque, sync::Arc};

// Each slot stores the resource Arc and its absolute deadline inline. No
// per-reference Box/linked route is allocated. Coarse levels refile entries
// into finer levels; drained bucket capacity is reused on the next revolution.
struct Retained<T: ?Sized> {
    deadline: u64,
    value: Arc<T>,
}

type Bucket<T> = Vec<Retained<T>>;

struct Level<T: ?Sized> {
    period: u64,
    buckets: VecDeque<Bucket<T>>,
}

pub(super) struct TimingWheel<T: ?Sized> {
    pub(super) ticks: u64,
    radix: u64,
    span: u64,
    levels: Vec<Level<T>>,
}

impl<T: ?Sized> TimingWheel<T> {
    pub(super) fn new(max_delay: u64, radix: u64) -> Self {
        assert!(radix > 1, "a level needs at least two buckets");
        let mut levels = Vec::new();
        let mut period = 1;
        loop {
            levels.push(Level {
                period,
                buckets: std::iter::repeat_with(Vec::new)
                    .take(radix as usize)
                    .collect(),
            });
            let span = period.saturating_mul(radix);
            if span >= max_delay {
                return Self {
                    ticks: 0,
                    radix,
                    span,
                    levels,
                };
            }
            period = span;
        }
    }

    pub(super) fn max_delay(&self) -> u64 {
        self.span
    }

    pub(super) fn schedule(&mut self, delay: u64, value: Arc<T>) {
        if delay == 0 || delay > self.max_delay() {
            return;
        }
        self.file(Retained {
            deadline: self.ticks + delay,
            value,
        });
    }

    fn file(&mut self, entry: Retained<T>) {
        for level in self.levels.iter_mut().rev() {
            let next = self.ticks - self.ticks % level.period + level.period;
            let Some(ahead) = entry.deadline.checked_sub(next) else { continue };
            let slot = ahead / level.period;
            if slot < self.radix {
                level.buckets[slot as usize].push(entry);
                return;
            }
        }
        unreachable!("bounded future deadline must fit a wheel level");
    }

    pub(super) fn tick(&mut self, expired: &mut Vec<Arc<T>>) {
        self.ticks += 1;
        for index in 0..self.levels.len() {
            if !self.ticks.is_multiple_of(self.levels[index].period) {
                break;
            }
            let mut bucket = self.levels[index]
                .buckets
                .pop_front()
                .expect("wheel bucket");
            for entry in bucket.drain(..) {
                if entry.deadline == self.ticks {
                    expired.push(entry.value);
                } else {
                    // A coarse bucket releases at its boundary. The remaining
                    // deadline fits a strictly finer, already-rotated level.
                    self.file(entry);
                }
            }
            self.levels[index].buckets.push_back(bucket);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        sync::atomic::{AtomicU64, Ordering},
    };

    use parking_lot::Mutex;

    use super::*;
    struct Timer(Mutex<Option<Box<dyn FnOnce() + Send>>>);
    impl Timer {
        fn new(callback: impl FnOnce() + Send + 'static) -> Arc<Self> {
            Arc::new(Self(Mutex::new(Some(Box::new(callback)))))
        }
        fn fire(&self) {
            if let Some(callback) = self.0.lock().take() {
                callback();
            }
        }
    }
    impl Drop for Timer {
        fn drop(&mut self) {
            if let Some(callback) = self.0.get_mut().take() {
                callback();
            }
        }
    }

    /// A wheel plus the tick each scheduled timer actually fired on.
    struct Harness {
        wheel: TimingWheel<Timer>,
        fired: Arc<Mutex<Vec<(u32, u64)>>>,
        ticks: Arc<AtomicU64>,
    }

    impl Harness {
        fn new(max_delay: u64, radix: u64) -> Self {
            Self {
                wheel: TimingWheel::new(max_delay, radix),
                fired: Arc::new(Mutex::new(Vec::new())),
                ticks: Arc::new(AtomicU64::new(0)),
            }
        }

        fn timer(&self, id: u32) -> Arc<Timer> {
            let fired = self.fired.clone();
            let ticks = self.ticks.clone();
            Timer::new(move || {
                fired.lock().push((id, ticks.load(Ordering::Acquire)));
            })
        }

        fn schedule(&mut self, id: u32, delay: u64) {
            let timer = self.timer(id);
            self.wheel.schedule(delay, timer);
        }

        fn tick(&mut self) {
            self.ticks.fetch_add(1, Ordering::AcqRel);
            let mut expired = Vec::new();
            self.wheel.tick(&mut expired);
            drop(expired);
        }

        fn fired_at(&self, id: u32) -> Option<u64> {
            self.fired
                .lock()
                .iter()
                .find(|(fired, _)| *fired == id)
                .map(|(_, at)| *at)
        }
    }

    /// Every delay, from every starting offset, must fire on exactly the tick
    /// it asked for. This is the wheel's whole contract, and a radix
    /// decomposition is easy to get wrong by one bucket, so it is checked
    /// exhaustively rather than sampled.
    #[test]
    fn every_delay_fires_on_its_exact_tick() {
        let radix = 4;
        let max_delay = radix * radix * radix;
        for offset in 0..2 * radix * radix {
            let mut harness = Harness::new(max_delay, radix);
            for _ in 0..offset {
                harness.tick();
            }
            for delay in 1..=max_delay {
                harness.schedule(delay as u32, delay);
            }
            for _ in 0..max_delay {
                harness.tick();
            }
            for delay in 1..=max_delay {
                assert_eq!(
                    harness.fired_at(delay as u32),
                    Some(offset + delay),
                    "radix {radix}, offset {offset}, delay {delay}"
                );
            }
        }
    }

    /// The same contract at the shape the wheel actually runs with.
    #[test]
    fn every_short_delay_fires_on_its_exact_tick_at_radix_64() {
        let radix = 64;
        let mut harness = Harness::new(radix * radix * radix * radix, radix);
        for _ in 0..100 {
            harness.tick();
        }
        let delays = (1..=200).chain([radix - 1, radix, radix + 1, radix * radix, 4095, 4096]);
        for delay in delays.clone() {
            harness.schedule(delay as u32, delay);
        }
        for _ in 0..5000 {
            harness.tick();
        }
        for delay in delays {
            assert_eq!(harness.fired_at(delay as u32), Some(100 + delay), "delay {delay}");
        }
    }

    #[test]
    fn level_count_covers_the_requested_delay() {
        assert_eq!(TimingWheel::<Timer>::new(64, 64).max_delay(), 64);
        assert_eq!(TimingWheel::<Timer>::new(65, 64).max_delay(), 4096);
        assert_eq!(TimingWheel::<Timer>::new(4096, 64).max_delay(), 4096);
        assert_eq!(TimingWheel::<Timer>::new(4097, 64).max_delay(), 262_144);
    }

    #[test]
    fn a_delay_the_wheel_cannot_place_fires_at_once() {
        let mut harness = Harness::new(64, 64);
        harness.schedule(1, 65);
        assert_eq!(harness.fired_at(1), Some(0));
        harness.schedule(2, 0);
        assert_eq!(harness.fired_at(2), Some(0));
    }

    #[test]
    fn rescheduling_the_same_timer_defers_it_to_the_later_route() {
        let mut harness = Harness::new(4096, 64);
        let timer = harness.timer(1);
        harness.wheel.schedule(5, timer.clone());
        harness.wheel.schedule(20, timer);

        for _ in 0..5 {
            harness.tick();
        }
        assert_eq!(harness.fired_at(1), None, "the earlier route must not fire the timer");
        for _ in 5..20 {
            harness.tick();
        }
        assert_eq!(harness.fired_at(1), Some(20));
    }

    #[test]
    fn firing_early_makes_the_scheduled_route_inert() {
        let mut harness = Harness::new(4096, 64);
        let timer = harness.timer(1);
        harness.wheel.schedule(10, timer.clone());

        timer.fire();
        assert_eq!(harness.fired_at(1), Some(0));
        for _ in 0..10 {
            harness.tick();
        }
        assert_eq!(harness.fired.lock().len(), 1);
    }

    #[test]
    fn dropping_the_wheel_fires_everything_it_holds() {
        let mut harness = Harness::new(262_144, 64);
        harness.schedule(1, 5);
        harness.schedule(2, 200_000);

        let fired = harness.fired.clone();
        drop(harness);
        let ids = fired
            .lock()
            .iter()
            .map(|(id, _)| *id)
            .collect::<HashSet<_>>();
        assert_eq!(ids, HashSet::from([1, 2]));
    }
}
