use std::time::Instant;

pub fn measure(workers: usize, op: impl Fn() + Sync) -> Result<[u128; 3], &'static str> {
    if !(1..=16).contains(&workers) {
        return Err("worker count must be between 1 and 16");
    }
    const SAMPLES: usize = 4096;
    let barrier = std::sync::Barrier::new(workers);
    let mut samples = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut times = Vec::with_capacity(SAMPLES);
                    barrier.wait();
                    for _ in 0..SAMPLES {
                        let start = Instant::now();
                        op();
                        times.push(start.elapsed().as_nanos());
                    }
                    times
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    samples.sort_unstable();
    Ok([50, 95, 99].map(|p| samples[(p * samples.len()).div_ceil(100) - 1]))
}
