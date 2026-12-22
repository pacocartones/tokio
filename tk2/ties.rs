//! Fork-only probe: the order in which entries with the same deadline come out, and what `peek` says.
#![cfg(feature = "full")]

use futures::StreamExt;
use tokio::time::Duration;
use tokio_util::time::DelayQueue;

#[tokio::test(start_paused = true)]
async fn ties() {
    let mut whens = vec![
        10u64, 64, 100, 4096, 4100, 5000, 262_144, 262_208, 300_000, 16_777_216, 20_000_000,
        1 << 30, (1 << 30) + 5000,
    ];
    if std::env::var("FAR").is_ok_and(|far| far == "true") {
        // The same place in the top level, zero to three rotations later.
        whens.extend((1..=3).map(|rotation| (rotation << 36) + (1 << 30) + 5000));
    }
    for when in whens {
        let mut queue = DelayQueue::new();
        for name in ["a", "b", "c"] {
            queue.insert(name, Duration::from_millis(when));
        }
        let mut out = Vec::new();
        let mut agree = true;
        while !queue.is_empty() {
            let peeked = queue.peek();
            let entry = queue.next().await.unwrap();
            agree &= peeked == Some(entry.key());
            out.push(entry.into_inner());
        }
        println!("TIES when={when} order={} peek_agrees={agree}", out.join(","));
    }
}

/// The wheel lags the clock while the queue still has an entry.
#[tokio::test(start_paused = true)]
async fn lag_with_an_entry() {
    for (name, first, idle, timeout) in [
        ("unpolled", (1u64 << 36) - 1, 1u64 << 36, 1u64),
        ("pending", (1 << 36) - 1, 1 << 35, (1 << 35) + 10),
    ] {
        let mut queue = DelayQueue::new();
        queue.insert("first", Duration::from_millis(first));
        tokio::time::advance(Duration::from_millis(idle / 2)).await;
        tokio::time::advance(Duration::from_millis(idle / 2)).await;
        let insert = std::panic::AssertUnwindSafe(|| {
            queue.insert("second", Duration::from_millis(timeout));
        });
        let panicked = std::panic::catch_unwind(insert).is_err();
        println!("LAG {name} insert_panics={panicked}");
    }
}
