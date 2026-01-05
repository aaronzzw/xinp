use chrono::Utc;
use prediction_bot::infra::{ClobClient, RoundWatcher, WsClient};
use prediction_bot::strategy::StrategyEngine;
use prediction_bot::{create_shared_state, BotError, Profile, Result, RoundInfo};
use std::env;
use std::fs::OpenOptions;
use std::io::Write;
use std::panic;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{interval, sleep, Instant};
use tracing::{error, info, warn};
use tracing_subscriber;

const HEARTBEAT_INTERVAL_MINS: u64 = 5;
const MARKET_SLUG: &str = "btc-updown-15m";

struct BotConfig {
    rounds: u32,
    profile: Profile,
    api_key: String,
    api_secret: String,
    passphrase: String,
    private_key: String,
    market_slug: String,
}

impl BotConfig {
    fn from_env() -> Result<Self> {
        let args: Vec<String> = env::args().collect();
        
        let rounds = args
            .get(1)
            .and_then(|s| s.parse().ok())
            .unwrap_or(10);
        
        let profile = args
            .get(2)
            .and_then(|s| s.parse().ok())
            .unwrap_or(Profile::Core);
        
        let api_key = env::var("POLYMARKET_API_KEY")
            .map_err(|_| BotError::ParseError("Missing POLYMARKET_API_KEY".to_string()))?;
        
        let api_secret = env::var("POLYMARKET_API_SECRET")
            .map_err(|_| BotError::ParseError("Missing POLYMARKET_API_SECRET".to_string()))?;
        
        let passphrase = env::var("POLYMARKET_PASSPHRASE")
            .map_err(|_| BotError::ParseError("Missing POLYMARKET_PASSPHRASE".to_string()))?;
        
        let private_key = env::var("WALLET_PRIVATE_KEY")
            .map_err(|_| BotError::ParseError("Missing WALLET_PRIVATE_KEY".to_string()))?;
        
        let market_slug = env::var("POLYMARKET_MARKET_SLUG")
            .unwrap_or_else(|_| MARKET_SLUG.to_string());
        
        Ok(Self {
            rounds,
            profile,
            api_key,
            api_secret,
            passphrase,
            private_key,
            market_slug,
        })
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();
    
    panic::set_hook(Box::new(|panic_info| {
        error!("PANIC: {}", panic_info);
    }));
    
    info!("=== Polymarket Prediction Bot (Mainnet) ===");
    
    let config = match BotConfig::from_env() {
        Ok(c) => c,
        Err(e) => {
            error!("Configuration error: {}", e);
            error!("Required environment variables:");
            error!("  - POLYMARKET_API_KEY");
            error!("  - POLYMARKET_API_SECRET");
            error!("  - POLYMARKET_PASSPHRASE");
            error!("  - WALLET_PRIVATE_KEY");
            error!("Optional:");
            error!("  - POLYMARKET_MARKET_SLUG (default: {})", MARKET_SLUG);
            return;
        }
    };
    
    info!("Rounds: {}", config.rounds);
    info!("Profile: {:?}", config.profile);
    info!("Market: {}", config.market_slug);
    info!(
        "Profile params: move_pct={:.2}%, sum_target={:.2}%, window={}min, escape={}s",
        config.profile.move_pct() * 100.0,
        config.profile.sum_target() * 100.0,
        config.profile.window_min(),
        config.profile.escape_seconds()
    );
    
    let start_time = Instant::now();
    let state = create_shared_state();
    
    let clob_client = match ClobClient::new(
        config.api_key.clone(),
        config.api_secret.clone(),
        config.passphrase.clone(),
        &config.private_key,
    ) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            error!("Failed to create CLOB client: {}", e);
            return;
        }
    };
    
    let mut round_watcher = RoundWatcher::new(&config.market_slug);
    let (mut ws_client, mut market_rx) = WsClient::new();
    let mut strategy = StrategyEngine::new(config.profile, state.clone());
    
    let heartbeat_state = state.clone();
    let heartbeat_profile = config.profile;
    tokio::spawn(async move {
        let mut heartbeat = interval(Duration::from_secs(HEARTBEAT_INTERVAL_MINS * 60));
        loop {
            heartbeat.tick().await;
            let uptime = start_time.elapsed();
            let state = heartbeat_state.read().await;
            info!(
                "[HEARTBEAT] Profile: {:?} | Uptime: {:?} | Daily PnL: ${:.2} | Halted: {}",
                heartbeat_profile,
                uptime,
                state.daily_pnl,
                state.is_halted
            );
        }
    });
    
    let csv_filename = format!(
        "mainnet_{}_{}.csv",
        config.profile.to_string().to_lowercase(),
        Utc::now().format("%Y%m%d_%H%M%S")
    );
    
    if let Ok(mut file) = OpenOptions::new()
        .create(true)
        .write(true)
        .open(&csv_filename)
    {
        let _ = writeln!(file, "timestamp,round,action,price,size,pnl,status");
    }
    
    info!("Logging to: {}", csv_filename);
    
    let bot_handle = tokio::spawn(async move {
        run_bot(
            &mut round_watcher,
            &mut ws_client,
            &mut strategy,
            &clob_client,
            &mut market_rx,
            config.rounds,
            &csv_filename,
        )
        .await
    });
    
    match bot_handle.await {
        Ok(Ok(())) => info!("Bot completed successfully"),
        Ok(Err(e)) => error!("Bot error: {}", e),
        Err(e) => error!("Bot task panicked: {}", e),
    }
    
    info!("Bot process continuing for monitoring...");
    loop {
        sleep(Duration::from_secs(60)).await;
    }
}

async fn run_bot(
    round_watcher: &mut RoundWatcher,
    ws_client: &mut WsClient,
    strategy: &mut StrategyEngine,
    clob_client: &Arc<ClobClient>,
    market_rx: &mut tokio::sync::broadcast::Receiver<prediction_bot::MarketData>,
    max_rounds: u32,
    csv_file: &str,
) -> Result<()> {
    let mut completed_rounds = 0;
    let mut current_round_number: Option<u64>;
    let mut current_yes_token: Option<String>;
    
    info!("Fetching initial round...");
    let initial_round = round_watcher.fetch_current_round().await?;
    info!(
        "Initial round: {} (ends in {}s, YES token: {}...)",
        initial_round.round_number,
        initial_round.time_remaining_secs(),
        &initial_round.yes_token_id[..20.min(initial_round.yes_token_id.len())]
    );
    
    ws_client.start(&initial_round).await?;
    current_round_number = Some(initial_round.round_number);
    current_yes_token = Some(initial_round.yes_token_id.clone());
    
    loop {
        if completed_rounds >= max_rounds {
            info!("Completed {} rounds, stopping", max_rounds);
            break;
        }
        
        let check_interval = round_watcher.get_recommended_check_interval_secs();
        
        if round_watcher.is_near_round_boundary() {
            info!(
                "Near round boundary ({}s remaining), checking more frequently...",
                round_watcher.get_time_to_next_round().unwrap_or(0)
            );
        }
        
        if let Some(new_round) = round_watcher.check_round_change().await? {
            let is_new_round = Some(new_round.round_number) != current_round_number;
            let is_new_token = current_yes_token.as_ref() != Some(&new_round.yes_token_id);
            
            if is_new_round || is_new_token {
                info!(
                    "=== ROUND/TOKEN CHANGE: Round {} -> {}, Token changed: {} ===",
                    current_round_number.unwrap_or(0),
                    new_round.round_number,
                    is_new_token
                );
                
                ws_client.update_subscription(&new_round).await?;
                strategy.handle_round_change(&new_round).await?;
                
                current_round_number = Some(new_round.round_number);
                current_yes_token = Some(new_round.yes_token_id.clone());
                
                log_csv(csv_file, &new_round, "ROUND_START", 0.0, 0.0, 0.0, "ok");
                
                info!(
                    "Subscription updated for round {} (next check in {}s)",
                    new_round.round_number,
                    check_interval
                );
            }
        }
        
        if let Some(ref round) = round_watcher.get_current_round().cloned() {
            let remaining = round.time_remaining_secs();
            
            if round.is_active() && remaining > 30 {
                match strategy.run_cycle(round, clob_client.as_ref(), market_rx).await {
                    Ok(()) => {
                        completed_rounds += 1;
                        log_csv(csv_file, round, "CYCLE_COMPLETE", 0.0, 0.0, 0.0, "ok");
                    }
                    Err(e) => {
                        warn!("Cycle error: {}", e);
                        log_csv(csv_file, round, "CYCLE_ERROR", 0.0, 0.0, 0.0, &e.to_string());
                    }
                }
            } else if remaining <= 30 && remaining > 0 {
                info!(
                    "Round {} ending in {}s, preparing for switch...",
                    round.round_number,
                    remaining
                );
            }
        }
        
        sleep(Duration::from_secs(check_interval)).await;
    }
    
    ws_client.shutdown().await;
    Ok(())
}

fn log_csv(
    filename: &str,
    round: &RoundInfo,
    action: &str,
    price: f64,
    size: f64,
    pnl: f64,
    status: &str,
) {
    if let Ok(mut file) = OpenOptions::new().append(true).open(filename) {
        let _ = writeln!(
            file,
            "{},{},{},{:.4},{:.2},{:.4},{}",
            Utc::now().to_rfc3339(),
            round.round_number,
            action,
            price,
            size,
            pnl,
            status
        );
    }
}

