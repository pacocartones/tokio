//! Fork-only probe (review-72): what the earlier probes leave out.
#![cfg(feature = "full")]

use futures::{FutureExt, StreamExt};
use std::collections::HashMap;
use tokio::task::unconstrained;
use tokio::time::{sleep_until, Duration, Instant};
use tokio_test::{assert_pending, assert_ready, task};
use tokio_util::time::delay_queue::Key;
use tokio_util::time::DelayQueue;

const TURN: u64 = 1 << 36;
const SLOT: u64 = 1 << 30;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

async fn sleep(n: u64) {
    sleep_until(Instant::now() + ms(n)).await;
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// A deadline at, just before or just after a slot edge of a random level, up to four turns ahead.
fn edge(rng: &mut Rng, now: u64) -> u64 {
    let unit = 1u64 << (6 * (1 + rng.below(6)));
    let base = (now / unit + 1 + rng.below(4)) * unit + rng.below(3) * TURN;
    (base + rng.below(3) - 1).max(now + 1)
}

/// Deadlines on slot edges, so that ties are common; `clear`, `compact`, `try_remove`, `deadline`;
/// the queue is often left unpolled, so the wheel lags the clock.
#[tokio::test(start_paused = true)]
async fn edges_model() {
    let (mut popped, mut far, mut cleared, mut ties, mut lagged) = (0u64, 0u64, 0u64, 0u64, 0u64);
    for seed in 1..=60u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let start = Instant::now();
        let now = || start.elapsed().as_millis() as u64;
        let mut queue = DelayQueue::new();
        let mut model: HashMap<Key, u64> = HashMap::new();
        for step in 0..1500 {
            let mut keys: Vec<Key> = model.keys().copied().collect();
            // The map's order is random; the deadlines make the choice repeatable.
            keys.sort_by_key(|key| model[key]);
            let op = rng.below(100);
            if op < 40 && keys.len() < 20 {
                let when = edge(&mut rng, now());
                far += u64::from(when - now() > TURN);
                ties += u64::from(model.values().any(|w| *w == when));
                let key = queue.insert_at((), start + ms(when));
                assert!(model.insert(key, when).is_none());
            } else if op < 55 && !keys.is_empty() {
                let key = keys[rng.below(keys.len() as u64) as usize];
                let when = edge(&mut rng, now());
                queue.reset_at(&key, start + ms(when));
                model.insert(key, when);
            } else if op < 63 && !keys.is_empty() {
                let key = keys[rng.below(keys.len() as u64) as usize];
                assert_eq!(queue.deadline(&key), start + ms(model[&key]));
                assert!(queue.try_remove(&key).is_some());
                model.remove(&key);
            } else if op == 63 {
                queue.clear();
                model.clear();
                cleared += 1;
            } else if op < 66 {
                queue.compact();
            } else if op < 85 {
                // The clock moves on and nobody polls.
                sleep(edge(&mut rng, 0)).await;
                lagged += 1;
            } else if op < 93 {
                while let Some(entry) = unconstrained(queue.next()).now_or_never().flatten() {
                    let when = model.remove(&entry.key()).unwrap();
                    assert!(when <= now(), "seed {seed} step {step}: early");
                    assert_eq!(entry.deadline(), start + ms(when));
                    popped += 1;
                }
                assert!(
                    model.values().all(|w| *w > now()),
                    "seed {seed} step {step}: late"
                );
            } else if let Some(min) = model.values().min().copied() {
                // Waiting for the next one ends exactly when it is due.
                let due = min.max(now());
                let entry = queue.next().await.unwrap();
                assert_eq!(now(), due, "seed {seed} step {step}: wrong time");
                let when = model.remove(&entry.key()).unwrap();
                assert!(when <= now());
                popped += 1;
            }
            assert_eq!(queue.len(), model.len());
            // With nothing overdue, `peek` names an entry with the earliest deadline.
            if model.values().all(|w| *w > now()) {
                assert_eq!(
                    queue.peek().map(|key| model[&key]),
                    model.values().min().copied(),
                    "seed {seed} step {step}: peek"
                );
            }
        }
    }
    println!("RV72 model popped={popped} far={far} ties={ties} cleared={cleared} lagged={lagged}");
}

/// Every pair of deadlines around the edges of four turns of the top level.
#[tokio::test(start_paused = true)]
async fn pairs_around_the_top_level() {
    let mut marks = Vec::new();
    for turn in 0..4 {
        for slot in [0, 1, 2, 63] {
            for off in [-1i64, 0, 1] {
                let when = (turn * TURN + slot * SLOT) as i64 + off;
                if when > 0 {
                    marks.push(when as u64);
                }
            }
        }
    }
    let mut checked = 0;
    for age in [0, SLOT - 1, SLOT, TURN - 1, TURN, TURN + SLOT] {
        for a in &marks {
            for b in &marks {
                let start = Instant::now();
                let mut queue = DelayQueue::new();
                sleep(age).await;
                queue.insert(*a, ms(*a));
                queue.insert(*b, ms(*b));
                for want in [*a.min(b), *a.max(b)] {
                    let peeked = queue.peek().unwrap();
                    let entry = queue.next().await.unwrap();
                    assert_eq!(*entry.get_ref(), want, "age {age} a {a} b {b}");
                    assert_eq!(start.elapsed(), ms(age + want), "age {age} a {a} b {b}");
                    if a != b {
                        assert_eq!(peeked, entry.key(), "age {age} a {a} b {b}");
                    }
                }
                assert!(queue.next().await.is_none());
                checked += 1;
            }
        }
    }
    println!("RV72 pairs checked={checked}");
}

/// A parked task is woken for a nearer entry, after a `reset`, and by the last `remove`.
#[tokio::test(start_paused = true)]
async fn wakes_with_a_far_entry() {
    let mut queue = task::spawn(DelayQueue::new());
    let far = queue.insert("far", ms(3 * TURN + 5));
    assert_pending!(queue.enter(|cx, mut q| q.poll_expired(cx)));
    let near = queue.insert("near", ms(5));
    assert!(queue.is_woken());
    assert_pending!(queue.enter(|cx, mut q| q.poll_expired(cx)));
    sleep(5).await;
    assert!(queue.is_woken());
    let entry = assert_ready!(queue.enter(|cx, mut q| q.poll_expired(cx))).unwrap();
    assert_eq!(entry.key(), near);
    assert_pending!(queue.enter(|cx, mut q| q.poll_expired(cx)));
    queue.reset(&far, ms(7));
    // `reset` leaves polling to the caller, as on master.
    assert_pending!(queue.enter(|cx, mut q| q.poll_expired(cx)));
    sleep(7).await;
    assert!(queue.is_woken());
    let entry = assert_ready!(queue.enter(|cx, mut q| q.poll_expired(cx))).unwrap();
    assert_eq!(entry.key(), far);
    let far = queue.insert("far", ms(2 * TURN));
    assert_pending!(queue.enter(|cx, mut q| q.poll_expired(cx)));
    queue.remove(&far);
    assert!(queue.is_woken());
    assert!(assert_ready!(queue.enter(|cx, mut q| q.poll_expired(cx))).is_none());
    println!("RV72 wakes ok");
}
