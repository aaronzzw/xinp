use prediction_bot::infra::{ClobClient, RoundWatcher, WsClient};
use prediction_bot::strategy::StrategyEngine;
use prediction_bot::{create_shared_state, BotError, Profile, Result};
use std::env;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{interval, sleep, Instant};
use tracing::{error, info, warn};
use tracing_subscriber;

const MARKET_SLUG: &str = "btc-updown-15m";
const ROUND_CHECK_INTERVAL_SECS: u64 = 5;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();
    
    info!("=== Polymarket Prediction Bot (Live Mode) ===");
    
    let args: Vec<String> = env::args().collect();
    
    let rounds: u32 = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(10);
    let profile: Profile = args
        .get(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(Profile::Core);
    
    let api_key = match env::var("POLYMARKET_API_KEY") {
        Ok(k) => k,
        Err(_) => {
            error!("Missing POLYMARKET_API_KEY environment variable");
            return;
        }
    };
    
    let api_secret = match env::var("POLYMARKET_API_SECRET") {
        Ok(s) => s,
        Err(_) => {
            error!("Missing POLYMARKET_API_SECRET environment variable");
            return;
        }
    };
    
    let passphrase = match env::var("POLYMARKET_PASSPHRASE") {
        Ok(p) => p,
        Err(_) => {
            error!("Missing POLYMARKET_PASSPHRASE environment variable");
            return;
        }
    };
    
    let private_key = match env::var("WALLET_PRIVATE_KEY") {
        Ok(k) => k,
        Err(_) => {
            error!("Missing WALLET_PRIVATE_KEY environment variable");
            return;
        }
    };
    
    let market_slug = env::var("POLYMARKET_MARKET_SLUG")
        .unwrap_or_else(|_| MARKET_SLUG.to_string());
    
    info!("Configuration:");
    info!("  Rounds: {}", rounds);
    info!("  Profile: {:?}", profile);
    info!("  Market: {}", market_slug);
    
    let state = create_shared_state();
    
    let clob_client = match ClobClient::new(api_key, api_secret, passphrase, &private_key) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            error!("Failed to create CLOB client: {}", e);
            return;
        }
    };
    
    let mut round_watcher = RoundWatcher::new(&market_slug);
    let (mut ws_client, mut market_rx) = WsClient::new();
    let mut strategy = StrategyEngine::new(profile, state.clone());
    
    let mut completed_rounds = 0;
    let mut current_round_number: Option<u64> = None;
    
    info!("Starting live trading loop...");
    
    match round_watcher.fetch_current_round().await {
        Ok(round) => {
            info!(
                "Initial round: {} (token: {})",
                round.round_number, round.yes_token_id
            );
            
            if let Err(e) = ws_client.start(&round).await {
                error!("Failed to start WebSocket: {}", e);
                return;
            }
            
            current_round_number = Some(round.round_number);
        }
        Err(e) => {
            error!("Failed to fetch initial round: {}", e);
            return;
        }
    }
    
    loop {
        if completed_rounds >= rounds {
            info!("Completed {} rounds, stopping", rounds);
            break;
        }
        
        match round_watcher.check_round_change().await {
            Ok(Some(new_round)) => {
                if Some(new_round.round_number) != current_round_number {
                    info!(
                        "Round change: {} -> {}",
                        current_round_number.unwrap_or(0),
                        new_round.round_number
                    );
                    
                    if let Err(e) = ws_client.update_subscription(&new_round).await {
                        warn!("Failed to update subscription: {}", e);
                    }
                    
                    if let Err(e) = strategy.handle_round_change(&new_round).await {
                        warn!("Failed to handle round change: {}", e);
                    }
                    
                    current_round_number = Some(new_round.round_number);
                }
            }
            Ok(None) => {}
            Err(e) => {
                warn!("Error checking round change: {}", e);
            }
        }
        
        if let Some(round) = round_watcher.get_current_round().cloned() {
            if round.is_active() && round.time_remaining_secs() > 30 {
                match strategy
                    .run_cycle(&round, clob_client.as_ref(), &mut market_rx)
                    .await
                {
                    Ok(()) => {
                        completed_rounds += 1;
                        info!("Cycle complete. Total: {}/{}", completed_rounds, rounds);
                    }
                    Err(e) => {
                        warn!("Cycle error: {}", e);
                    }
                }
            }
        }
        
        sleep(Duration::from_secs(ROUND_CHECK_INTERVAL_SECS)).await;
    }
    
    ws_client.shutdown().await;
    info!("Live trading complete.");
}
