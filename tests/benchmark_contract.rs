#[path = "../benches/support/latency.rs"]
mod latency;

#[test]
fn rejects_excess_workers_before_running_payload() {
    for count in [0, 17, usize::MAX] {
        let err = latency::measure(count, || panic!("private-marker")).unwrap_err();
        assert!(!err.contains("private-marker"));
    }
}

#[test]
fn reports_ordered_individual_samples() {
    let [p50, p95, p99] = latency::measure(2, std::thread::yield_now).unwrap();
    assert!(p50 <= p95 && p95 <= p99);
}
