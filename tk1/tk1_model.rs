//! Fork-only probe: random operations against a model that keeps each deadline.
#![cfg(feature = "full")]

use futures::{FutureExt, StreamExt};
use std::collections::HashMap;
use tokio::time::{sleep, Duration, Instant};
use tokio_util::time::delay_queue::Key;
use tokio_util::time::DelayQueue;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    /// 1..=2^bits with `bits` uniform in 0..=max_bits, so each level of the wheel is used.
    fn span(&mut self, max_bits: u64) -> u64 {
        let bits = self.next() % (max_bits + 1);
        1 + self.next() % (1 << bits)
    }
}

#[tokio::test(start_paused = true)]
async fn model() {
    let (mut popped, mut far, mut removed, mut reset) = (0u64, 0u64, 0u64, 0u64);
    for seed in 1..=40u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let start = Instant::now();
        let now = || start.elapsed().as_millis() as u64;
        let mut queue = DelayQueue::new();
        let mut model: HashMap<Key, u64> = HashMap::new();

        for _ in 0..2000 {
            let op = rng.next() % 100;
            let keys: Vec<Key> = model.keys().copied().collect();
            if op < 45 && keys.len() < 24 {
                let span = rng.span(39);
                far += u64::from(span > 1 << 36);
                let key = queue.insert((), Duration::from_millis(span));
                assert!(model.insert(key, now() + span).is_none());
            } else if op < 60 && !keys.is_empty() {
                let key = keys[(rng.next() % keys.len() as u64) as usize];
                let span = rng.span(39);
                queue.reset(&key, Duration::from_millis(span));
                model.insert(key, now() + span);
                reset += 1;
            } else if op < 70 && !keys.is_empty() {
                let key = keys[(rng.next() % keys.len() as u64) as usize];
                queue.remove(&key);
                model.remove(&key);
                removed += 1;
            } else {
                sleep(Duration::from_millis(rng.span(37))).await;
                while let Some(entry) =
                    tokio::task::unconstrained(queue.next()).now_or_never().flatten()
                {
                    let when = model.remove(&entry.key()).unwrap();
                    assert!(when <= now(), "seed {seed}: fired early");
                    let next = model.values().min().copied().unwrap_or(u64::MAX);
                    assert!(when <= next, "seed {seed}: out of order");
                    popped += 1;
                }
                if let Some(next) = model.values().min() {
                    assert!(*next > now(), "seed {seed}: {next} not fired at {}", now());
                }
            }
            assert_eq!(queue.len(), model.len());
            assert_eq!(
                queue.peek().map(|key| model[&key]),
                model.values().min().copied(),
                "seed {seed}: peek"
            );
        }
    }
    println!("MODEL popped={popped} far_inserts={far} removed={removed} reset={reset}");
}
