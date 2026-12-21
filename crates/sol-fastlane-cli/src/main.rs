use clap::{Parser, Subcommand};
use comfy_table::presets::UTF8_FULL;
use comfy_table::{Cell, Color, ContentArrangement, Table};
use sol_fastlane_core::{
    redact_url, DynamicConnectionPool, DynamicFeeEstimator, EndpointConfig, FeeUrgency,
    JupiterForecastEngine, JupiterQuoteParams, PoolConfig, RpcProbe, SOL_MINT, USDC_MINT,
};
use sol_fastlane_proxy::{serve as serve_proxy, ProxyState, RpcCache, WsMetrics};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

#[derive(Parser, Debug)]
#[command(name = "sol-fastlane")]
#[command(author = "Hrushikesh Jetti <onlybugs05@gmail.com>")]
#[command(version = "0.1.0")]
#[command(about = "Low-latency Solana RPC routing pool, caching proxy, and fee/DEX probe CLI")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Benchmark latency and health across RPC endpoints
    Probe {
        /// RPC endpoints to benchmark (comma-separated or repeated)
        #[arg(
            short,
            long,
            value_delimiter = ',',
            default_value = "https://api.mainnet-beta.solana.com,https://rpc.ankr.com/solana"
        )]
        endpoints: Vec<String>,
        /// Number of probe iterations per endpoint
        #[arg(short, long, default_value_t = 3)]
        count: usize,
    },

    /// Benchmark live DEX route quote latency via Jupiter Swap API v1
    Jupiter {
        /// Input token mint
        #[arg(long, default_value = SOL_MINT)]
        input_mint: String,
        /// Output token mint
        #[arg(long, default_value = USDC_MINT)]
        output_mint: String,
        /// Trade amount in base units (e.g. lamports)
        #[arg(long, default_value_t = 1_000_000_000)]
        amount: u64,
        /// Number of quote probes
        #[arg(short, long, default_value_t = 5)]
        iterations: usize,
    },

    /// Inspect real-time priority fee percentiles on Solana
    Fees {
        /// Target RPC URL
        #[arg(short, long, default_value = "https://api.mainnet-beta.solana.com")]
        rpc: String,
    },

    /// Run continuous live RPC pool monitor until Ctrl+C
    Monitor {
        /// Comma-separated list of RPC endpoints
        #[arg(
            short,
            long,
            value_delimiter = ',',
            default_value = "https://api.mainnet-beta.solana.com,https://rpc.ankr.com/solana"
        )]
        endpoints: Vec<String>,
        /// Probe interval in milliseconds
        #[arg(short, long, default_value_t = 1500)]
        interval_ms: u64,
    },

    /// Run the drop-in JSON-RPC failover and caching proxy
    Serve {
        /// Listen address for the proxy
        #[arg(short, long, default_value = "127.0.0.1:8899")]
        bind: String,
        /// Comma-separated upstream RPC URLs (http/https)
        #[arg(
            short,
            long,
            value_delimiter = ',',
            default_value = "https://api.mainnet-beta.solana.com,https://rpc.ankr.com/solana"
        )]
        endpoints: Vec<String>,
        /// HTTP probe interval in milliseconds
        #[arg(short, long, default_value_t = 1500)]
        interval_ms: u64,
        /// Optional API key required via Authorization: Bearer or x-api-key header (or FASTLANE_API_KEY env var)
        #[arg(long)]
        api_key: Option<String>,
        /// Disable WebSocket slotSubscribe probes
        #[arg(long, default_value_t = false)]
        no_ws_probes: bool,
    },

    /// Verify live RPC failover from an unreachable primary to a healthy backup
    Failover {
        /// Primary RPC endpoint
        #[arg(long, default_value = "https://unreachable-mock-node.solana.com")]
        primary: String,
        /// Failover backup RPC endpoint
        #[arg(long, default_value = "https://api.mainnet-beta.solana.com")]
        backup: String,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();

    match cli.command {
        Commands::Probe { endpoints, count } => {
            println!(
                "sol-fastlane probe: {} endpoint(s), {} iteration(s)\n",
                endpoints.len(),
                count
            );

            let mut table = Table::new();
            table
                .load_preset(UTF8_FULL)
                .set_content_arrangement(ContentArrangement::Dynamic)
                .set_header(vec![
                    "Endpoint",
                    "Slot",
                    "Avg RTT (ms)",
                    "Min RTT (ms)",
                    "Max RTT (ms)",
                    "Status",
                ]);

            for url in endpoints {
                let probe = RpcProbe::new(url.clone(), url.clone());
                let mut latencies = Vec::new();
                let mut last_slot = 0;
                let mut all_ok = true;

                for _ in 0..count {
                    match probe.ping_slot().await {
                        Ok(sample) => {
                            if sample.is_ok {
                                latencies.push(sample.rtt_ms);
                                if sample.slot > last_slot {
                                    last_slot = sample.slot;
                                }
                            } else {
                                all_ok = false;
                            }
                        }
                        Err(_) => {
                            all_ok = false;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(150)).await;
                }

                let display_url = redact_url(&url);
                if latencies.is_empty() {
                    table.add_row(vec![
                        Cell::new(&display_url),
                        Cell::new("-"),
                        Cell::new("ERR"),
                        Cell::new("ERR"),
                        Cell::new("ERR"),
                        Cell::new("UNREACHABLE").fg(Color::Red),
                    ]);
                } else {
                    let sum: f64 = latencies.iter().sum();
                    let avg = sum / latencies.len() as f64;
                    let min = latencies.iter().cloned().fold(f64::INFINITY, f64::min);
                    let max = latencies.iter().cloned().fold(f64::NEG_INFINITY, f64::max);

                    let status_cell = if all_ok {
                        Cell::new("HEALTHY").fg(Color::Green)
                    } else {
                        Cell::new("DEGRADED").fg(Color::Yellow)
                    };

                    table.add_row(vec![
                        Cell::new(&display_url),
                        Cell::new(last_slot.to_string()),
                        Cell::new(format!("{:.1}", avg)),
                        Cell::new(format!("{:.1}", min)),
                        Cell::new(format!("{:.1}", max)),
                        status_cell,
                    ]);
                }
            }

            println!("{table}");
        }

        Commands::Jupiter {
            input_mint,
            output_mint,
            amount,
            iterations,
        } => {
            println!("sol-fastlane jupiter: benchmarking quote latency via api.jup.ag/swap/v1\n");
            let engine = JupiterForecastEngine::new(None);
            let params = JupiterQuoteParams {
                input_mint,
                output_mint,
                amount,
                slippage_bps: 50,
            };

            let mut table = Table::new();
            table
                .load_preset(UTF8_FULL)
                .set_content_arrangement(ContentArrangement::Dynamic)
                .set_header(vec![
                    "Iter",
                    "Quote RTT (ms)",
                    "Out Amount",
                    "Price Impact %",
                    "Slot Safe (400ms)",
                    "Status",
                ]);

            let mut rtts = Vec::new();
            for i in 1..=iterations {
                let sample = engine.benchmark_quote(&params).await?;
                if sample.is_ok {
                    rtts.push(sample.quote_rtt_ms);
                    let safe = engine.is_executable_in_window(sample.quote_rtt_ms, 150.0, 400.0);
                    let safe_cell = if safe {
                        Cell::new("YES").fg(Color::Green)
                    } else {
                        Cell::new("NO").fg(Color::Yellow)
                    };

                    table.add_row(vec![
                        Cell::new(i.to_string()),
                        Cell::new(format!("{:.1}", sample.quote_rtt_ms)),
                        Cell::new(sample.out_amount.to_string()),
                        Cell::new(format!("{:.4}%", sample.price_impact_pct)),
                        safe_cell,
                        Cell::new("OK").fg(Color::Green),
                    ]);
                } else {
                    table.add_row(vec![
                        Cell::new(i.to_string()),
                        Cell::new(format!("{:.1}", sample.quote_rtt_ms)),
                        Cell::new("0"),
                        Cell::new("0"),
                        Cell::new("NO").fg(Color::Red),
                        Cell::new(sample.error_msg.unwrap_or_else(|| "ERR".to_string()))
                            .fg(Color::Red),
                    ]);
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }

            println!("{table}");

            if !rtts.is_empty() {
                let avg = rtts.iter().sum::<f64>() / rtts.len() as f64;
                let min = rtts.iter().cloned().fold(f64::INFINITY, f64::min);
                let max = rtts.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
                println!("avg: {:.1}ms | min: {:.1}ms | max: {:.1}ms", avg, min, max);
            }
        }

        Commands::Fees { rpc } => {
            println!("sol-fastlane fees: {}\n", redact_url(&rpc));
            let estimator = DynamicFeeEstimator::new();
            let p = estimator.fetch_percentiles(&rpc, None).await?;

            let mut table = Table::new();
            table
                .load_preset(UTF8_FULL)
                .set_content_arrangement(ContentArrangement::Dynamic)
                .set_header(vec!["Level", "micro-lamports / CU", "Urgency"]);

            table.add_row(vec!["Min", &p.min.to_string(), "Base"]);
            table.add_row(vec!["P25", &p.p25.to_string(), "Low"]);
            table.add_row(vec!["P50", &p.p50.to_string(), "Medium"]);
            table.add_row(vec!["P75", &p.p75.to_string(), "High"]);
            table.add_row(vec!["P90", &p.p90.to_string(), "Turbo"]);
            table.add_row(vec!["P99", &p.p99.to_string(), "MaxLanding"]);
            table.add_row(vec!["Max", &p.max.to_string(), "Ceiling"]);

            println!("{table}");
            println!("slot: {} | samples: {}", p.slot, p.sample_count);
            println!(
                "recommended turbo fee: {} micro-lamports/CU",
                estimator.recommend_fee(&p, FeeUrgency::Turbo)
            );
        }

        Commands::Monitor {
            endpoints,
            interval_ms,
        } => {
            let pool_cfg = PoolConfig {
                probe_interval_ms: interval_ms,
                ..Default::default()
            };

            let pool = DynamicConnectionPool::new(pool_cfg);
            for (idx, ep) in endpoints.into_iter().enumerate() {
                pool.try_add_endpoint(EndpointConfig::new(format!("rpc-{}", idx + 1), ep))?;
            }

            let handle = pool.start_background_probes();
            let mut cycle: u64 = 0;

            loop {
                cycle += 1;
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {
                        println!("\nstopping monitor");
                        break;
                    }
                    _ = tokio::time::sleep(Duration::from_millis(interval_ms + 100)) => {
                        let scores = pool.get_health_scores();
                        println!("--- cycle {} (ctrl-c to exit) ---", cycle);
                        let mut table = Table::new();
                        table
                            .load_preset(UTF8_FULL)
                            .set_content_arrangement(ContentArrangement::Dynamic)
                            .set_header(vec![
                                "Node",
                                "Score",
                                "Avg RTT (ms)",
                                "P95 RTT (ms)",
                                "Slot",
                                "Lag",
                                "Circuit",
                            ]);

                        for s in &scores {
                            let state_cell = if s.is_healthy {
                                Cell::new(format!("{:?}", s.circuit_state)).fg(Color::Green)
                            } else {
                                Cell::new(format!("{:?}", s.circuit_state)).fg(Color::Red)
                            };

                            table.add_row(vec![
                                Cell::new(&s.name),
                                Cell::new(format!("{:.1}", s.score)),
                                Cell::new(format!("{:.1}", s.avg_rtt_ms)),
                                Cell::new(format!("{:.1}", s.p95_rtt_ms)),
                                Cell::new(s.last_slot.to_string()),
                                Cell::new(s.slot_lag.to_string()),
                                state_cell,
                            ]);
                        }
                        println!("{table}\n");

                        if let Some(best) = pool.get_best_endpoint() {
                            println!("active route: {} ({})\n", best.name, redact_url(&best.http_url));
                        }
                    }
                }
            }

            pool.stop();
            let _ = handle.await;
        }

        Commands::Serve {
            bind,
            endpoints,
            interval_ms,
            api_key,
            no_ws_probes,
        } => {
            let bind_addr: SocketAddr = bind.parse()?;
            let api_key = api_key
                .or_else(|| std::env::var("FASTLANE_API_KEY").ok())
                .filter(|k| !k.is_empty());

            if !bind_addr.ip().is_loopback() && api_key.is_none() {
                eprintln!(
                    "warning: binding non-loopback address {} without --api-key exposes RPC quota",
                    bind_addr
                );
            }

            let pool_cfg = PoolConfig {
                probe_interval_ms: interval_ms,
                max_slot_lag: 3,
                failover_retries: 2,
                request_timeout_ms: 3000,
            };
            let pool = DynamicConnectionPool::new(pool_cfg);

            println!("sol-fastlane proxy");
            for (idx, url) in endpoints.into_iter().enumerate() {
                let cfg = EndpointConfig::new(format!("rpc-{}", idx + 1), url);
                let redacted = redact_url(&cfg.http_url);
                let name = cfg.name.clone();
                pool.try_add_endpoint(cfg)?;
                println!("  upstream  {:<8} {}", name, redacted);
            }

            if pool.stats().total_endpoints == 0 {
                anyhow::bail!("no upstream RPC endpoints configured");
            }

            pool.probe_all_nodes().await;
            let probe_handle = pool.start_background_probes();
            let ws_handles = if no_ws_probes {
                Vec::new()
            } else {
                pool.start_ws_probes()
            };

            let fee_estimator = DynamicFeeEstimator::new();
            let initial_fees = if let Some(best) = pool.get_best_endpoint() {
                fee_estimator
                    .fetch_percentiles(&best.http_url, None)
                    .await
                    .ok()
            } else {
                None
            };

            println!();
            println!("  rpc       http://{}/", bind_addr);
            println!("  ws        ws://{}/", bind_addr);
            println!("  status    http://{}/api/v1/status", bind_addr);
            println!("  metrics   http://{}/metrics", bind_addr);
            println!("  health    http://{}/healthz", bind_addr);
            println!(
                "  auth      {}",
                if api_key.is_some() {
                    "enabled"
                } else {
                    "disabled (loopback)"
                }
            );
            println!("\npress ctrl-c to stop");

            let state = ProxyState {
                pool: Arc::clone(&pool),
                cache: Arc::new(RpcCache::new()),
                ws_metrics: Arc::new(WsMetrics::default()),
                fee_estimator,
                latest_fees: Arc::new(parking_lot::RwLock::new(initial_fees)),
                api_key,
            };

            serve_proxy(bind_addr, state).await?;
            pool.stop();
            let _ = probe_handle.await;
            for h in ws_handles {
                h.abort();
            }
        }

        Commands::Failover { primary, backup } => {
            let pool_cfg = PoolConfig {
                failover_retries: 2,
                request_timeout_ms: 1500,
                ..Default::default()
            };

            let pool = DynamicConnectionPool::new(pool_cfg);
            pool.try_add_endpoint(EndpointConfig::new("primary", &primary))?;
            pool.try_add_endpoint(EndpointConfig::new("backup", &backup))?;

            pool.probe_all_nodes().await;
            let scores = pool.get_health_scores();
            let mut table = Table::new();
            table
                .load_preset(UTF8_FULL)
                .set_content_arrangement(ContentArrangement::Dynamic)
                .set_header(vec!["Endpoint", "Circuit", "Score", "Avg RTT (ms)"]);

            for s in &scores {
                let status_cell = if s.is_healthy {
                    Cell::new(format!("{:?}", s.circuit_state)).fg(Color::Green)
                } else {
                    Cell::new(format!("{:?}", s.circuit_state)).fg(Color::Red)
                };
                table.add_row(vec![
                    Cell::new(&s.name),
                    status_cell,
                    Cell::new(format!("{:.1}", s.score)),
                    Cell::new(format!("{:.1}", s.avg_rtt_ms)),
                ]);
            }
            println!("{table}\n");

            let start = std::time::Instant::now();
            match pool.get_latest_blockhash().await {
                Ok(blockhash) => {
                    println!(
                        "getLatestBlockhash ok ({:.1}ms): {}",
                        start.elapsed().as_secs_f64() * 1000.0,
                        blockhash
                    );
                }
                Err(e) => {
                    println!("getLatestBlockhash failed: {}", e);
                }
            }

            let start = std::time::Instant::now();
            match pool.get_slot().await {
                Ok(slot) => {
                    println!(
                        "getSlot ok ({:.1}ms): {}",
                        start.elapsed().as_secs_f64() * 1000.0,
                        slot
                    );
                }
                Err(e) => {
                    println!("getSlot failed: {}", e);
                }
            }
        }
    }

    Ok(())
}
