use chrono::Utc;
use prediction_bot::infra::{RoundWatcher, WsClient};
use prediction_bot::{create_shared_state, MarketData, PositionState, Profile};
use std::collections::VecDeque;
use std::env;
use std::time::Duration;
use tokio::time::sleep;
use tracing::{info, warn};
use tracing_subscriber;

const MARKET_SLUG: &str = "btc-updown-15m";
const PRICE_WINDOW_SIZE: usize = 100;
const MIN_TICKS_FOR_SIGNAL: usize = 3;

struct SimTrade {
    round: u64,
    entry_price: f64,
    exit_price: f64,
    size: f64,
    pnl: f64,
    reason: String,
    duration_secs: i64,
}

struct SimStats {
    trades: Vec<SimTrade>,
    total_pnl: f64,
    wins: u32,
    losses: u32,
}

impl SimStats {
    fn new() -> Self {
        Self {
            trades: Vec::new(),
            total_pnl: 0.0,
            wins: 0,
            losses: 0,
        }
    }
    
    fn add_trade(&mut self, trade: SimTrade) {
        if trade.pnl > 0.0 {
            self.wins += 1;
        } else if trade.pnl < 0.0 {
            self.losses += 1;
        }
        self.total_pnl += trade.pnl;
        self.trades.push(trade);
    }
    
    fn print_summary(&self) {
        info!("========================================");
        info!("        SIMULATION SUMMARY              ");
        info!("========================================");
        info!("Total trades: {}", self.trades.len());
        info!("Wins: {} | Losses: {}", self.wins, self.losses);
        let win_rate = if self.trades.is_empty() {
            0.0
        } else {
            (self.wins as f64 / self.trades.len() as f64) * 100.0
        };
        info!("Win rate: {:.1}%", win_rate);
        info!("Total PnL: ${:.2}", self.total_pnl);
        info!("----------------------------------------");
        for (i, t) in self.trades.iter().enumerate() {
            info!(
                "Trade {}: Round {} | Entry: {:.4} -> Exit: {:.4} | PnL: ${:.2} ({})",
                i + 1, t.round, t.entry_price, t.exit_price, t.pnl, t.reason
            );
        }
        info!("========================================");
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();
    
    info!("=== Polymarket Simulation Mode ===");
    info!("NO REAL ORDERS - Testing strategy with live prices");
    
    let args: Vec<String> = env::args().collect();
    let max_trades: u32 = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(10);
    let size: f64 = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(10.0);
    let profile: Profile = args
        .get(3)
        .and_then(|s| s.parse().ok())
        .unwrap_or(Profile::Core);
    
    info!("Max trades: {}", max_trades);
    info!("Position size: {} USDC", size);
    info!("Profile: {:?}", profile);
    info!(
        "Params: move_pct={:.2}%, sum_target={:.2}%, window={}min, escape={}s",
        profile.move_pct() * 100.0,
        profile.sum_target() * 100.0,
        profile.window_min(),
        profile.escape_seconds()
    );
    
    let market_slug = env::var("POLYMARKET_MARKET_SLUG")
        .unwrap_or_else(|_| MARKET_SLUG.to_string());
    
    let mut round_watcher = RoundWatcher::new(&market_slug);
    let (mut ws_client, mut market_rx) = WsClient::new();
    let mut stats = SimStats::new();
    
    info!("Fetching initial round...");
    let initial_round = match round_watcher.fetch_current_round().await {
        Ok(r) => r,
        Err(e) => {
            warn!("Failed to fetch round: {}", e);
            return;
        }
    };
    
    info!(
        "Connected to round {} (ends in {}s)",
        initial_round.round_number,
        initial_round.time_remaining_secs()
    );
    
    if let Err(e) = ws_client.start(&initial_round).await {
        warn!("Failed to start WebSocket: {}", e);
        return;
    }
    
    let mut price_history: VecDeque<(chrono::DateTime<Utc>, f64)> = VecDeque::new();
    let mut position: Option<(f64, chrono::DateTime<Utc>)> = None;
    let mut current_round = initial_round;
    let mut trade_count = 0u32;
    
    info!("Starting simulation loop...");
    
    loop {
        if trade_count >= max_trades {
            info!("Reached {} trades, stopping simulation", max_trades);
            break;
        }
        
        let remaining = current_round.time_remaining_secs();
        if remaining <= 5 {
            if let Some((entry_price, entry_time)) = position.take() {
                let exit_price = price_history.back().map(|(_, p)| *p).unwrap_or(entry_price);
                let pnl = (exit_price - entry_price) * size / entry_price;
                let duration = (Utc::now() - entry_time).num_seconds();
                
                stats.add_trade(SimTrade {
                    round: current_round.round_number,
                    entry_price,
                    exit_price,
                    size,
                    pnl,
                    reason: "round_end".to_string(),
                    duration_secs: duration,
                });
                trade_count += 1;
                
                info!(
                    "[SIM TRADE #{}] FORCED EXIT (round end): entry={:.4} exit={:.4} PnL=${:.2}",
                    trade_count, entry_price, exit_price, pnl
                );
            }
            
            info!("Round {} ending, fetching next...", current_round.round_number);
            sleep(Duration::from_secs(10)).await;
            
            match round_watcher.fetch_current_round().await {
                Ok(r) => {
                    current_round = r.clone();
                    let _ = ws_client.subscribe(&r).await;
                    price_history.clear();
                    info!("Switched to round {}", r.round_number);
                }
                Err(e) => {
                    warn!("Failed to fetch next round: {}", e);
                    sleep(Duration::from_secs(5)).await;
                    continue;
                }
            }
        }
        
        let market_data = match tokio::time::timeout(
            Duration::from_secs(5),
            market_rx.recv(),
        ).await {
            Ok(Ok(data)) => data,
            _ => continue,
        };
        
        let mid = market_data.mid_price();
        price_history.push_back((market_data.timestamp, mid));
        while price_history.len() > PRICE_WINDOW_SIZE {
            price_history.pop_front();
        }
        
        let drop = calculate_drop(&price_history, profile.window_min());
        
        if price_history.len() % 20 == 0 {
            let pos_str = if position.is_some() { "LONG" } else { "FLAT" };
            info!(
                "[LIVE] bid={:.4} ask={:.4} mid={:.4} | drop={:.3}% | pos={} | trades={}/{}",
                market_data.best_bid,
                market_data.best_ask,
                mid,
                drop * 100.0,
                pos_str,
                trade_count,
                max_trades
            );
        }
        
        if position.is_none() {
            if price_history.len() >= MIN_TICKS_FOR_SIGNAL && drop >= profile.move_pct() {
                let entry_price = market_data.best_ask;
                position = Some((entry_price, Utc::now()));
                
                info!(
                    "[SIM] ENTRY: BUY {} USDC at {:.4} (drop={:.3}%)",
                    size, entry_price, drop * 100.0
                );
            }
        } else if let Some((entry_price, entry_time)) = position {
            let elapsed = (Utc::now() - entry_time).num_seconds();
            let current = mid;
            let yes_price = market_data.best_bid;
            let combined = yes_price + (1.0 - yes_price);
            
            let mut should_exit = false;
            let mut reason = String::new();
            
            if combined >= profile.sum_target() && current > entry_price {
                should_exit = true;
                reason = format!("sum_target ({:.2})", combined);
            } else if current > entry_price {
                let profit_pct = ((current - entry_price) / entry_price) * 100.0;
                if profit_pct >= 0.3 {
                    should_exit = true;
                    reason = format!("profit ({:.2}%)", profit_pct);
                }
            } else if elapsed >= profile.escape_seconds() as i64 {
                should_exit = true;
                reason = format!("escape ({}s)", elapsed);
            }
            
            if should_exit {
                let exit_price = market_data.best_bid;
                let pnl = (exit_price - entry_price) * size / entry_price;
                
                stats.add_trade(SimTrade {
                    round: current_round.round_number,
                    entry_price,
                    exit_price,
                    size,
                    pnl,
                    reason: reason.clone(),
                    duration_secs: elapsed,
                });
                trade_count += 1;
                
                let result = if pnl > 0.0 { "WIN" } else { "LOSS" };
                info!(
                    "[SIM TRADE #{}] {} EXIT ({}): entry={:.4} exit={:.4} PnL=${:.2}",
                    trade_count, result, reason, entry_price, exit_price, pnl
                );
                
                position = None;
                price_history.clear();
            }
        }
        
        sleep(Duration::from_millis(100)).await;
    }
    
    stats.print_summary();
}

fn calculate_drop(history: &VecDeque<(chrono::DateTime<Utc>, f64)>, window_mins: u64) -> f64 {
    if history.is_empty() {
        return 0.0;
    }
    
    let cutoff = Utc::now() - chrono::Duration::minutes(window_mins as i64);
    let relevant: Vec<f64> = history
        .iter()
        .filter(|(ts, _)| *ts >= cutoff)
        .map(|(_, p)| *p)
        .collect();
    
    if relevant.is_empty() {
        return 0.0;
    }
    
    let max_price = relevant.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let current = relevant.last().copied().unwrap_or(0.0);
    
    if max_price > 0.0 {
        (max_price - current) / max_price
    } else {
        0.0
    }
}
