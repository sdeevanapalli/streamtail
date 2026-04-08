use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Parser;
use crossbeam::queue::ArrayQueue;
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::signal;
use tokio::sync::watch;
use tokio::task::JoinHandle;

type PauseRx = watch::Receiver<bool>;
type ShutdownRx = watch::Receiver<bool>;

#[derive(Parser, Debug)]
#[command(name = "streamtail", version, about = "Async log ingestion CLI with Tokio")]
struct Args {
    /// File paths to tail (or --bench for benchmark mode)
    files: Vec<PathBuf>,

    /// Ring buffer capacity (default: 2048)
    #[arg(long)]
    capacity: Option<usize>,

    /// High watermark for backpressure (default: 75% of capacity)
    #[arg(long)]
    high_watermark: Option<usize>,

    /// Low watermark to resume (default: 25% of capacity)
    #[arg(long)]
    low_watermark: Option<usize>,

    /// Metrics flush interval in ms (default: 1000)
    #[arg(long)]
    metrics_interval: Option<u64>,

    /// Run benchmark mode: generates synthetic events to stress-test
    #[arg(long)]
    bench: bool,

    /// Benchmark duration in seconds (default: 5)
    #[arg(long)]
    bench_duration: Option<u64>,

    /// Number of producer threads in benchmark (default: 4)
    #[arg(long)]
    bench_producers: Option<usize>,
}

struct Config {
    capacity: usize,
    high_watermark: usize,
    low_watermark: usize,
    metrics_interval_ms: u64,
}

impl Clone for Config {
    fn clone(&self) -> Self {
        Self {
            capacity: self.capacity,
            high_watermark: self.high_watermark,
            low_watermark: self.low_watermark,
            metrics_interval_ms: self.metrics_interval_ms,
        }
    }
}

impl Config {
    fn from_args(args: &Args) -> Self {
        let capacity = args.capacity.unwrap_or(2048);
        let high_watermark = args.high_watermark.unwrap_or((capacity as f32 * 0.75) as usize);
        let low_watermark = args.low_watermark.unwrap_or((capacity as f32 * 0.25) as usize);
        let metrics_interval_ms = args.metrics_interval.unwrap_or(1000);

        Self {
            capacity,
            high_watermark,
            low_watermark,
            metrics_interval_ms,
        }
    }
}

#[derive(Debug, Clone)]
struct LineEvent {
    file: String,
    line_len: usize,
    sent_at: Instant,
}

#[derive(Debug, Default)]
struct MetricsSummary {
    total_lines: u64,
    total_bytes: u64,
    elapsed: Duration,
    throughput_eps: f64,
    avg_latency_us: f64,
    p99_latency_us: f64,
    max_latency_us: u128,
}

#[derive(Debug)]
struct MetricsState {
    total_lines: u64,
    total_bytes: u64,
    per_file_lines: HashMap<String, u64>,
    latencies: Vec<u128>,
    max_latency_micros: u128,
    start: Instant,
}

impl Default for MetricsState {
    fn default() -> Self {
        Self {
            total_lines: 0,
            total_bytes: 0,
            per_file_lines: HashMap::new(),
            latencies: Vec::with_capacity(10000),
            max_latency_micros: 0,
            start: Instant::now(),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let config = Config::from_args(&args);

    if args.bench {
        run_benchmark(&config, args.bench_duration.unwrap_or(5), args.bench_producers.unwrap_or(4)).await?;
    } else {
        if args.files.is_empty() {
            anyhow::bail!("usage: streamtail [OPTIONS] <FILES>... or streamtail --bench");
        }
        run_tail(&config, args.files).await?;
    }

    Ok(())
}

async fn run_tail(config: &Config, files: Vec<PathBuf>) -> Result<()> {
    println!("streamtail starting with {} file(s)", files.len());
    println!(
        "config | capacity={} high_wm={} low_wm={} metrics_interval={}ms",
        config.capacity, config.high_watermark, config.low_watermark, config.metrics_interval_ms
    );

    let queue = Arc::new(ArrayQueue::new(config.capacity));
    let (pause_tx, pause_rx) = watch::channel(false);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let metrics_handle = {
        let queue = queue.clone();
        let config = config.clone();
        let shutdown_rx = shutdown_rx.clone();
        tokio::spawn(async move {
            metrics_task(queue, pause_tx, shutdown_rx, config).await
        })
    };

    let mut reader_handles: Vec<JoinHandle<Result<()>>> = Vec::with_capacity(files.len());
    for path in files {
        let queue = queue.clone();
        let reader_pause_rx = pause_rx.clone();
        let reader_shutdown_rx = shutdown_rx.clone();

        reader_handles.push(tokio::spawn(tail_file_task(
            path,
            queue,
            reader_pause_rx,
            reader_shutdown_rx,
        )));
    }

    signal::ctrl_c()
        .await
        .context("failed while waiting for CTRL+C")?;
    println!("CTRL+C received, requesting shutdown...");

    let _ = shutdown_tx.send(true);

    for handle in reader_handles {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => eprintln!("reader task finished with error: {e:#}"),
            Err(join_err) => eprintln!("reader task join error: {join_err}"),
        }
    }

    let summary = match metrics_handle.await {
        Ok(Ok(summary)) => summary,
        Ok(Err(e)) => return Err(e).context("metrics task failed"),
        Err(join_err) => anyhow::bail!("metrics task join error: {join_err}"),
    };

    println!(
        "\n=== Final Summary ===\n\
         Total lines: {}\n\
         Total bytes: {}\n\
         Elapsed: {:.2}s\n\
         Throughput: {:.1} events/sec\n\
         Avg latency: {:.1} µs\n\
         P99 latency: {:.1} µs\n\
         Max latency: {} µs",
        summary.total_lines,
        summary.total_bytes,
        summary.elapsed.as_secs_f64(),
        summary.throughput_eps,
        summary.avg_latency_us,
        summary.p99_latency_us,
        summary.max_latency_us,
    );

    Ok(())
}

async fn run_benchmark(config: &Config, duration_secs: u64, num_producers: usize) -> Result<()> {
    println!("=== BENCHMARK MODE ===");
    println!(
        "config | capacity={} high_wm={} low_wm={} duration={}s producers={}",
        config.capacity, config.high_watermark, config.low_watermark, duration_secs, num_producers
    );

    let queue = Arc::new(ArrayQueue::new(config.capacity));
    let (pause_tx, pause_rx) = watch::channel(false);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let _bench_start = Instant::now();
    let should_stop = Arc::new(AtomicBool::new(false));

    let metrics_handle = {
        let queue = queue.clone();
        let config = config.clone();
        let shutdown_rx = shutdown_rx.clone();
        tokio::spawn(async move {
            metrics_task(queue, pause_tx, shutdown_rx, config).await
        })
    };

    let mut producer_handles = Vec::new();
    for i in 0..num_producers {
        let queue = queue.clone();
        let pause_rx = pause_rx.clone();
        let should_stop = should_stop.clone();

        let handle = tokio::spawn(async move {
            loop {
                if should_stop.load(Ordering::Relaxed) {
                    break;
                }

                if *pause_rx.borrow() || queue.is_full() {
                    tokio::time::sleep(Duration::from_micros(10)).await;
                    continue;
                }

                let event = LineEvent {
                    file: format!("bench-producer-{}", i),
                    line_len: 64,
                    sent_at: Instant::now(),
                };

                while queue.push(event.clone()).is_err() {
                    tokio::time::sleep(Duration::from_micros(1)).await;
                }
            }
        });

        producer_handles.push(handle);
    }

    tokio::time::sleep(Duration::from_secs(duration_secs)).await;
    should_stop.store(true, Ordering::Relaxed);

    for handle in producer_handles {
        let _ = handle.await;
    }

    let _ = shutdown_tx.send(true);

    let summary = match metrics_handle.await {
        Ok(Ok(summary)) => summary,
        Ok(Err(e)) => return Err(e).context("metrics task failed"),
        Err(join_err) => anyhow::bail!("metrics task join error: {join_err}"),
    };

    println!(
        "\n=== Benchmark Results ===\n\
         Total events processed: {}\n\
         Total bytes: {}\n\
         Duration: {:.2}s\n\
         Throughput: {:.1} events/sec\n\
         Avg latency: {:.2} µs\n\
         P99 latency: {:.2} µs\n\
         Max latency: {} µs",
        summary.total_lines,
        summary.total_bytes,
        summary.elapsed.as_secs_f64(),
        summary.throughput_eps,
        summary.avg_latency_us,
        summary.p99_latency_us,
        summary.max_latency_us,
    );

    // Validate 200K+ eps claim
    if summary.throughput_eps >= 200_000.0 {
        println!("\n✓ ACHIEVED: 200K+ events/sec");
    } else {
        println!("\n✗ Did not reach 200K events/sec (got {:.1})", summary.throughput_eps);
    }

    // Validate sub-millisecond p99
    if summary.p99_latency_us < 1000.0 {
        println!("✓ ACHIEVED: Sub-millisecond p99 latency ({:.2} µs)", summary.p99_latency_us);
    } else {
        println!("✗ P99 latency above 1ms ({:.2} µs)", summary.p99_latency_us);
    }

    Ok(())
}

async fn tail_file_task(
    path: PathBuf,
    queue: Arc<ArrayQueue<LineEvent>>,
    mut pause_rx: PauseRx,
    mut shutdown_rx: ShutdownRx,
) -> Result<()> {
    let path_display = path.display().to_string();
    let file = File::open(&path)
        .await
        .with_context(|| format!("failed to open file: {}", path_display))?;

    let mut reader = BufReader::new(file);
    let mut line_buf = String::new();

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        if *pause_rx.borrow() || queue.is_full() {
            tokio::select! {
                _ = pause_rx.changed() => {}
                _ = shutdown_rx.changed() => {}
                _ = tokio::time::sleep(Duration::from_millis(25)) => {}
            }
            continue;
        }

        line_buf.clear();

        let bytes_read = reader
            .read_line(&mut line_buf)
            .await
            .with_context(|| format!("read_line failed for {}", path_display))?;

        if bytes_read == 0 {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                _ = shutdown_rx.changed() => {}
            }
            continue;
        }

        let event = LineEvent {
            file: path_display.clone(),
            line_len: bytes_read,
            sent_at: Instant::now(),
        };

        tokio::select! {
            _ = async {
                loop {
                    if queue.push(event.clone()).is_ok() {
                        return ();
                    }
                    tokio::time::sleep(Duration::from_micros(10)).await;
                }
            } => {}
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }

    Ok(())
}

async fn metrics_task(
    queue: Arc<ArrayQueue<LineEvent>>,
    pause_tx: watch::Sender<bool>,
    mut shutdown_rx: ShutdownRx,
    config: Config,
) -> Result<MetricsSummary> {
    let mut state = MetricsState::default();
    state.start = Instant::now();

    let mut paused = false;
    let mut interval = tokio::time::interval(Duration::from_millis(config.metrics_interval_ms));

    loop {
        tokio::select! {
            _ = interval.tick() => {
                print_metrics_snapshot(&state, queue.len(), paused);
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = tokio::time::sleep(Duration::from_millis(1)) => {
                // Continuously pop events from the lock-free ring buffer
                while let Some(event) = queue.pop() {
                    state.total_lines += 1;
                    state.total_bytes += event.line_len as u64;
                    *state.per_file_lines.entry(event.file).or_insert(0) += 1;

                    let latency = event.sent_at.elapsed().as_micros();
                    state.latencies.push(latency);
                    state.max_latency_micros = state.max_latency_micros.max(latency);

                    let queue_depth = queue.len();
                    if !paused && queue_depth >= config.high_watermark {
                        paused = true;
                        let _ = pause_tx.send(true);
                    } else if paused && queue_depth <= config.low_watermark {
                        paused = false;
                        let _ = pause_tx.send(false);
                    }
                }
            }
        }
    }

    // Drain remaining events on shutdown
    while let Some(event) = queue.pop() {
        state.total_lines += 1;
        state.total_bytes += event.line_len as u64;
        *state.per_file_lines.entry(event.file).or_insert(0) += 1;

        let latency = event.sent_at.elapsed().as_micros();
        state.latencies.push(latency);
        state.max_latency_micros = state.max_latency_micros.max(latency);
    }

    let elapsed = state.start.elapsed();
    print_metrics_snapshot(&state, queue.len(), paused);

    // Calculate statistics
    let throughput_eps = if elapsed.as_secs_f64() > 0.0 {
        state.total_lines as f64 / elapsed.as_secs_f64()
    } else {
        0.0
    };

    let avg_latency_us = if !state.latencies.is_empty() {
        state.latencies.iter().sum::<u128>() as f64 / state.latencies.len() as f64
    } else {
        0.0
    };

    let p99_latency_us = if !state.latencies.is_empty() {
        let mut sorted = state.latencies.clone();
        sorted.sort_unstable();
        let idx = ((sorted.len() as f32 * 0.99) as usize).max(0).min(sorted.len() - 1);
        sorted[idx] as f64
    } else {
        0.0
    };

    Ok(MetricsSummary {
        total_lines: state.total_lines,
        total_bytes: state.total_bytes,
        elapsed,
        throughput_eps,
        avg_latency_us,
        p99_latency_us,
        max_latency_us: state.max_latency_micros,
    })
}

fn print_metrics_snapshot(state: &MetricsState, queue_depth: usize, paused: bool) {
    let elapsed_secs = state.start.elapsed().as_secs_f64().max(0.000_001);
    let lps = state.total_lines as f64 / elapsed_secs;
    let avg_latency_us = if !state.latencies.is_empty() {
        state.latencies.iter().sum::<u128>() as f64 / state.latencies.len() as f64
    } else {
        0.0
    };

    println!(
        "metrics | lines={} bytes={} lps={:.1} avg_latency_us={:.1} max_latency_us={} queue_depth={} paused={}",
        state.total_lines,
        state.total_bytes,
        lps,
        avg_latency_us,
        state.max_latency_micros,
        queue_depth,
        paused,
    );
}
