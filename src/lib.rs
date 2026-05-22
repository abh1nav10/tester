#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    #[test]
    fn check() {
        let (tx, rx) = flume::bounded::<u32>(1);
        compio::runtime::Runtime::new()
            .unwrap()
            .block_on(async move {
                let start = Instant::now();
                compio::runtime::spawn(async move {
                    let val = rx.recv_async().await.unwrap();
                    let elapsed = start.elapsed();
                    println!("received: {val} with {:?}ms", elapsed.as_millis());
                })
                .detach();
                compio::time::sleep(Duration::from_millis(50)).await;
                tx.send(42).unwrap();

                // We must see "Going to sleep printed first" because after waking up the waker for
                // the spawned task, the control flow will reach here and poll this future, it will
                // print and then return Poll::Pending which will lead to the control flow in
                // `block_on` call `run` which will call `tick` on the executor which MUST see the
                // task in the local queue, it should poll it and we must see 42 being printed first
                // before we enter into kqueue on macos.
                async {
                    println!("Going to sleep");
                    compio::time::sleep(Duration::from_millis(500)).await;
                    let elapsed = start.elapsed();
                    println!("Timer has fired!, with time {:?}ms", elapsed.as_millis());
                }
                .await;
            });
    }

    #[test]
    fn check_when_asleep() {
        let (tx, rx) = flume::bounded::<u32>(1);
        compio::runtime::Runtime::new()
            .unwrap()
            .block_on(async move {
                let start = Instant::now();
                compio::runtime::spawn(async move {
                    let val = rx.recv_async().await.unwrap();
                    let elapsed = start.elapsed();
                    // Should be before 900ms, somewhere in between 350 to 360 ms
                    println!("received: {val} with {:?}ms", elapsed.as_millis());
                })
                .detach();
                compio::time::sleep(Duration::from_millis(50)).await;

                std::thread::spawn(move || {
                    // Wait for runtime to have blocked in kevent
                    std::thread::sleep(Duration::from_millis(300));
                    tx.send(42).unwrap();
                });

                // We must see "Going to sleep printed first" because after waking up the waker for
                // the spawned task, the control flow will reach here and poll this future, it will
                // print and then return Poll::Pending which will lead to the control flow in
                // `block_on` call `run` which will call `tick` on the executor which MUST see the
                // task in the local queue, it should poll it and we must see 42 being printed first
                // before we enter into kqueue on macos.
                async {
                    println!("Going to sleep");
                    compio::time::sleep(Duration::from_millis(900)).await;
                    let elapsed = start.elapsed();
                    println!("Timer has fired!, with time {:?}ms", elapsed.as_millis());
                }
                .await;
            });
    }
}
