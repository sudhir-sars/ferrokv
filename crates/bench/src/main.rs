use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;
use clap::Parser;
use hdrhistogram::Histogram;
use tokio::sync::{Mutex, Semaphore};

use ferrokv_clientSDK::{KvClient, RetryPolicy};

#[derive(Parser, Debug)]
#[command(name = "bench", about = "FerroKV benchmark (raw client)")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:6379")]
    addr: String,

    #[arg(long, default_value_t = 10_000)]
    ops: usize,

    #[arg(long, default_value_t = 32)]
    concurrency: usize,

    #[arg(long, default_value_t = 128)]
    value_size: usize,
}

type SharedHist = Arc<Mutex<Histogram<u64>>>;

fn new_hist() -> SharedHist {
    Arc::new(Mutex::new(
        Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap(),
    ))
}

async fn record(hist: &SharedHist, micros: u64) {
    hist.lock().await.record(micros.max(1)).ok();
}

async fn run_put(
    client: Arc<KvClient>,
    ops: usize,
    concurrency: usize,
    value: Vec<u8>,
) -> SharedHist {
    let hist = new_hist();
    let hist_for_closure = hist.clone();

    run_phase("PUT", ops, concurrency, hist.clone(), move |i| {
        let client = Arc::clone(&client);
        let value = value.clone();
        let hist = hist_for_closure.clone();
        async move {
            let key = format!("bench-key-{i:08}").into_bytes();
            let start = Instant::now();
            client.put(key, value, None).await?;
            record(&hist, start.elapsed().as_micros() as u64).await;
            Ok(())
        }
    })
    .await;

    hist
}

async fn run_get(client: Arc<KvClient>, ops: usize, concurrency: usize) -> SharedHist {
    let hist = new_hist();
    let hist_for_closure = hist.clone();

    run_phase("GET", ops, concurrency, hist.clone(), move |i| {
        let client = Arc::clone(&client);
        let hist = hist_for_closure.clone();
        async move {
            let key = format!("bench-key-{i:08}").into_bytes();
            let start = Instant::now();
            client.get(key).await?;
            record(&hist, start.elapsed().as_micros() as u64).await;
            Ok(())
        }
    })
    .await;

    hist
}

async fn run_delete(client: Arc<KvClient>, ops: usize, concurrency: usize) -> SharedHist {
    let hist = new_hist();
    let hist_for_closure = hist.clone();

    run_phase("DELETE", ops, concurrency, hist.clone(), move |i| {
        let client = Arc::clone(&client);
        let hist = hist_for_closure.clone();
        async move {
            let key = format!("bench-key-{i:08}").into_bytes();
            let start = Instant::now();
            client.delete(key).await?;
            record(&hist, start.elapsed().as_micros() as u64).await;
            Ok(())
        }
    })
    .await;

    hist
}

async fn run_phase<F, Fut>(
    name: &str,
    ops: usize,
    concurrency: usize,
    hist: SharedHist,
    make_task: F,
) where
    F: Fn(usize) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    let make_task = Arc::new(make_task);
    let semaphore = Arc::new(Semaphore::new(concurrency));
    let wall = Instant::now();
    let mut handles = Vec::with_capacity(ops);

    for i in 0..ops {
        let permit = semaphore.clone().acquire_owned().await.unwrap();
        let make_task = make_task.clone();
        handles.push(tokio::spawn(async move {
            let result = make_task(i).await;
            drop(permit);
            result
        }));
    }

    let mut errors = 0usize;
    for h in handles {
        if h.await.unwrap().is_err() {
            errors += 1;
        }
    }

    let elapsed = wall.elapsed();
    let hist = hist.lock().await;
    let secs = elapsed.as_secs_f64();

    let empty = hist.len() == 0;

    println!("\n┌── {name} ─────────────────────────────");
    println!("│  ops         : {ops}");
    println!("│  errors      : {errors}");
    println!("│  concurrency : {concurrency}");
    println!("│  total time  : {:.3}s", secs);
    println!("│  throughput  : {:.0} ops/s", ops as f64 / secs);
    if empty {
        println!("│  latency (µs): (no samples recorded)");
    } else {
        println!("│  latency (µs):");
        println!("│    p50       : {}", hist.value_at_quantile(0.50));
        println!("│    p90       : {}", hist.value_at_quantile(0.90));
        println!("│    p95       : {}", hist.value_at_quantile(0.95));
        println!("│    p99       : {}", hist.value_at_quantile(0.99));
        println!("│    p99.9     : {}", hist.value_at_quantile(0.999));
        println!("│    max       : {}", hist.max());
    }
    println!("└──────────────────────────────────────");
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_env_filter("warn").init();

    let args = Args::parse();

    let policy = RetryPolicy {
        max_attempts: 1,
        base_delay_ms: 10,
        max_delay_ms: 200,
    };

    let value = vec![b'x'; args.value_size];
    let client = Arc::new(KvClient::new(args.addr.clone()).await?.with_policy(policy));

    println!("Addr        : {}", args.addr);
    println!(
        "Ops         : {}  Concurrency: {}  Value: {} bytes",
        args.ops, args.concurrency, args.value_size
    );
    println!("Tip         : run with --concurrency 32 to exercise group-commit WAL batching");

    println!("\nWarming up...");
    {
        let warmup_hist = new_hist();
        let warmup_client = Arc::clone(&client);
        let hist_clone = warmup_hist.clone();

        run_phase("WARMUP", 200, 8, warmup_hist, move |i| {
            let c = Arc::clone(&warmup_client);
            let v = vec![b'w'; 32];
            let hist = hist_clone.clone();
            async move {
                let start = Instant::now();
                c.put(format!("warmup-{i}").into_bytes(), v, None).await?;
                record(&hist, start.elapsed().as_micros() as u64).await;
                Ok(())
            }
        })
        .await;
    }

    run_put(Arc::clone(&client), args.ops, args.concurrency, value).await;
    run_get(Arc::clone(&client), args.ops, args.concurrency).await;
    run_delete(Arc::clone(&client), args.ops, args.concurrency).await;

    Ok(())
}
