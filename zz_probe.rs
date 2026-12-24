#![cfg(feature = "full")]
// Prints what `reserve_many` and `try_reserve_many` return, one line per case.
use futures::FutureExt;
use tokio::sync::mpsc;

#[tokio::test]
async fn probe() {
    for closed in [false, true] {
        for taken in [0usize, 1] {
            for n in [0usize, 1, 2, 3, usize::MAX] {
                let (tx, mut rx) = mpsc::channel::<()>(2);
                if taken == 1 {
                    tx.try_send(()).unwrap();
                }
                if closed {
                    rx.close();
                }
                let wait = match tx.reserve_many(n).now_or_never() {
                    None => "pending".to_string(),
                    Some(Ok(it)) => format!("Ok(len {})", it.len()),
                    Some(Err(e)) => format!("Err({e})"),
                };
                let tried = match tx.try_reserve_many(n) {
                    Ok(it) => format!("Ok(len {})", it.len()),
                    Err(e) => format!("Err({e:?})"),
                };
                println!(
                    "CASE cap=2 taken={taken} closed={} n={n}: reserve_many={wait} try_reserve_many={tried}",
                    tx.is_closed()
                );
            }
        }
    }
}
