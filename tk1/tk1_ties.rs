//! Fork-only probe: the order in which entries with the same deadline come out, and what `peek` says.
#![cfg(feature = "full")]

use futures::StreamExt;
use tokio::time::Duration;
use tokio_util::time::DelayQueue;

#[tokio::test(start_paused = true)]
async fn ties() {
    for when in [
        10u64, 64, 100, 4096, 4100, 5000, 262_144, 262_208, 300_000, 16_777_216, 20_000_000,
        1 << 30, (1 << 30) + 5000,
    ] {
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
