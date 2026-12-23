//! Fork-only probe: the edges of the top level of the wheel.
#![cfg(feature = "full")]

use futures::{FutureExt, StreamExt};
use std::panic::{catch_unwind, AssertUnwindSafe};
use tokio::task::unconstrained;
use tokio::time::{sleep_until, Duration, Instant};
use tokio_util::time::delay_queue::Expired;
use tokio_util::time::DelayQueue;

const TURN: u64 = 1 << 36;
const SLOT: u64 = 1 << 30;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// `tokio::time::sleep` stops at 30 years, which is less than 14 turns.
async fn sleep(duration: Duration) {
    sleep_until(Instant::now() + duration).await;
}

/// `None` while nothing is due.
fn poll<T>(queue: &mut DelayQueue<T>) -> Option<Option<Expired<T>>> {
    unconstrained(queue.next()).now_or_never()
}

#[tokio::test(start_paused = true)]
async fn at_past_and_far_past_the_limit() {
    let mut checked = 0;
    for age in [0, 1, SLOT - 1, SLOT, TURN - 1, TURN, TURN + 1, 3 * TURN + 12_345] {
        for timeout in [
            1, SLOT, TURN - SLOT, TURN - 2, TURN - 1, TURN, TURN + 1, TURN + SLOT - 1,
            TURN + SLOT, 2 * TURN - 1, 2 * TURN, 5 * TURN + 3, 1 << 41,
        ] {
            for lagging in [true, false] {
                let mut queue = DelayQueue::new();
                sleep(ms(age)).await;
                if !lagging {
                    // Moves the wheel up to now.
                    queue.insert(0, ms(0));
                    assert!(poll(&mut queue).unwrap().is_some());
                }
                let key = queue.insert(timeout, ms(timeout));
                assert_eq!(queue.peek(), Some(key));
                assert!(poll(&mut queue).is_none(), "age {age} timeout {timeout}: early");
                sleep(ms(timeout - 1)).await;
                assert!(poll(&mut queue).is_none(), "age {age} timeout {timeout}: early");
                sleep(ms(1)).await;
                let entry = poll(&mut queue).expect("late").unwrap();
                assert_eq!(entry.key(), key);
                assert!(poll(&mut queue).unwrap().is_none());
                checked += 1;
            }
        }
    }
    println!("EDGE limits checked={checked}");
}

#[tokio::test(start_paused = true)]
async fn several_in_one_slot_with_one_removed_or_reset() {
    // One top-level slot, zero to three turns away, two of them equal.
    let whens = [3u64, 0, 2, 1, 2].map(|turns| turns * TURN + 5 * SLOT + 7);
    let mut checked = 0;
    for victim in 0..whens.len() {
        for after in [0, 1, TURN + 6 * SLOT] {
            for reset_to in [None, Some(1), Some(SLOT), Some(TURN), Some(4 * TURN), Some(9 * TURN + 1)] {
                let start = Instant::now();
                let now = || start.elapsed().as_millis() as u64;
                let mut queue = DelayQueue::new();
                let keys = whens.map(|when| queue.insert(when, ms(when)));
                let mut left: Vec<(u64, _)> = whens.into_iter().zip(keys).collect();
                sleep(ms(after)).await;
                while let Some(entry) = poll(&mut queue).flatten() {
                    left.retain(|(_, key)| *key != entry.key());
                }
                let Some(at) = left.iter().position(|(_, key)| *key == keys[victim]) else {
                    continue;
                };
                let (_, key) = left.remove(at);
                match reset_to {
                    None => {
                        queue.remove(&key);
                    }
                    Some(timeout) => {
                        queue.reset(&key, ms(timeout));
                        left.push((now() + timeout, key));
                    }
                }
                left.sort_by_key(|(when, _)| *when);
                for (when, _) in &left {
                    let peeked = queue.peek().unwrap();
                    assert!(left.iter().any(|(w, key)| *key == peeked && w == when), "peek");
                    let entry = queue.next().await.unwrap();
                    assert_eq!(now(), *when, "victim {victim} after {after} to {reset_to:?}");
                    assert!(left.iter().any(|(w, key)| *key == entry.key() && w == when));
                }
                assert!(queue.next().await.is_none());
                checked += 1;
            }
        }
    }
    println!("EDGE one_slot checked={checked}");
}

#[tokio::test(start_paused = true)]
async fn duration_max() {
    let mut queue = DelayQueue::new();
    let start = Instant::now();
    let key = queue.insert("kept", ms(5));
    let insert = catch_unwind(AssertUnwindSafe(|| {
        queue.insert("max", Duration::MAX);
    }));
    assert!(insert.is_err());
    let reset = catch_unwind(AssertUnwindSafe(|| queue.reset(&key, Duration::MAX)));
    assert!(reset.is_err());
    // Neither panic leaves the queue damaged.
    assert_eq!(queue.len(), 1);
    assert_eq!(queue.next().await.unwrap().key(), key);
    assert_eq!(start.elapsed(), ms(5));
    println!("EDGE duration_max insert_panics=true reset_panics=true");
}

#[tokio::test(start_paused = true)]
async fn largest_deadlines_after_a_long_run() {
    let mut queue = DelayQueue::new();
    sleep(ms(5 * TURN + 9)).await;
    // The first saturates once it is counted from the creation of the queue.
    let a = queue.insert("a", ms(u64::MAX));
    let b = queue.insert_at("b", Instant::now() + Duration::from_secs(1 << 60));
    let c = queue.insert("c", ms(u64::MAX - 6 * TURN));
    assert_eq!(queue.peek(), Some(c));
    let near = queue.insert("near", ms(2 * TURN + 1));
    assert_eq!(queue.peek(), Some(near));
    let start = Instant::now();
    assert_eq!(queue.next().await.unwrap().key(), near);
    assert_eq!(start.elapsed(), ms(2 * TURN + 1));
    assert_eq!(queue.peek(), Some(c));
    queue.remove(&a);
    queue.reset(&b, ms(1));
    assert_eq!(queue.next().await.unwrap().key(), b);
    queue.remove(&c);
    assert!(queue.next().await.is_none());
    println!("EDGE largest ok");
}

#[tokio::test(start_paused = true)]
async fn clock_after_a_long_run() {
    let start = Instant::now();
    let mut queue = DelayQueue::new();
    let far = queue.insert(0, ms(300 * TURN + 11));
    // A short entry in each of 200 turns, with the far one always waiting.
    for turn in 0..200 {
        let begin = Instant::now();
        let key = queue.insert(turn, ms(3));
        assert_eq!(queue.next().await.unwrap().key(), key);
        assert_eq!(begin.elapsed(), ms(3));
        assert_eq!(queue.peek(), Some(far));
        sleep(ms(TURN)).await;
    }
    assert_eq!(queue.next().await.unwrap().key(), far);
    assert_eq!(start.elapsed(), ms(300 * TURN + 11));

    // Never polled for 1000 turns, with an entry waiting.
    let begin = Instant::now();
    let far = queue.insert(0, ms(1001 * TURN));
    sleep(ms(1000 * TURN)).await;
    let key = queue.insert(1, ms(3));
    assert_eq!(queue.peek(), Some(key));
    assert_eq!(queue.next().await.unwrap().key(), key);
    assert_eq!(begin.elapsed(), ms(1000 * TURN + 3));
    assert_eq!(queue.next().await.unwrap().key(), far);
    assert_eq!(begin.elapsed(), ms(1001 * TURN));
    println!("EDGE long_run ok");
}
