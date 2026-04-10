use prometheus::{register_counter_vec, register_histogram_vec, CounterVec, HistogramVec};
use std::sync::OnceLock;

static REQUEST_TOTAL: OnceLock<CounterVec> = OnceLock::new();
static REQUEST_LATENCY: OnceLock<HistogramVec> = OnceLock::new();

pub fn init() {
    REQUEST_TOTAL.get_or_init(|| {
        register_counter_vec!(
            prometheus::opts!(
                "ferrokv_requests_total",
                "Total gRPC requests by method and status"
            ),
            &["method", "status"]
        )
        .expect("register ferrokv_requests_total")
    });

    REQUEST_LATENCY.get_or_init(|| {
        register_histogram_vec!(
            prometheus::histogram_opts!("ferrokv_request_duration_seconds", "Request latency"),
            &["method"]
        )
        .expect("register ferrokv_request_duration_seconds")
    });
}

pub fn record_request(method: &str, status: &str) {
    if let Some(c) = REQUEST_TOTAL.get() {
        c.with_label_values(&[method, status]).inc();
    }
}

pub fn observe_latency(method: &str, secs: f64) {
    if let Some(h) = REQUEST_LATENCY.get() {
        h.with_label_values(&[method]).observe(secs);
    }
}

pub fn render() -> String {
    use prometheus::Encoder;
    let encoder = prometheus::TextEncoder::new();
    let families = prometheus::gather();
    let mut buf = Vec::new();
    encoder.encode(&families, &mut buf).unwrap_or(());
    String::from_utf8(buf).unwrap_or_default()
}
