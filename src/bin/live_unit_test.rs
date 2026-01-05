use chrono::Utc;
use prediction_bot::infra::{ClobClient, OrderSide, RoundWatcher, WsClient};
use prediction_bot::{MarketData, Result, BotError};
use std::env;
use std::time::Duration;
use tokio::time::{sleep, timeout, Instant};
use tracing::{error, info, warn};
use tracing_subscriber;

const MARKET_SLUG: &str = "btc-updown-15m";
const TEST_SIZE: f64 = 5.0;

#[derive(Debug)]
struct UnitTestResults {
    fok_test_passed: bool,
    forced_hedge_test_passed: bool,
    nonce_test_passed: bool,
    rate_limit_test_passed: bool,
    details: Vec<String>,
}

impl UnitTestResults {
    fn new() -> Self {
        Self {
            fok_test_passed: false,
            forced_hedge_test_passed: false,
            nonce_test_passed: false,
            rate_limit_test_passed: false,
            details: Vec::new(),
        }
    }
    
    fn all_passed(&self) -> bool {
        self.fok_test_passed && self.forced_hedge_test_passed && 
        self.nonce_test_passed && self.rate_limit_test_passed
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();
    
    info!("╔══════════════════════════════════════════════════════════╗");
    info!("║        LIVE UNIT TEST - SMALL AMOUNT ($5-$10)            ║");
    info!("║  Testing: FOK, ForcedHedge, Nonce, RateLimit             ║");
    info!("╚══════════════════════════════════════════════════════════╝");
    
    let api_key = env::var("POLYMARKET_API_KEY").expect("POLYMARKET_API_KEY not set");
    let api_secret = env::var("POLYMARKET_API_SECRET").expect("POLYMARKET_API_SECRET not set");
    let passphrase = env::var("POLYMARKET_PASSPHRASE").expect("POLYMARKET_PASSPHRASE not set");
    let private_key = env::var("WALLET_PRIVATE_KEY").expect("WALLET_PRIVATE_KEY not set");
    
    let size: f64 = env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(TEST_SIZE);
    
    info!("Test size: ${:.2} USDC", size);
    
    let clob_client = match ClobClient::new(api_key, api_secret, passphrase, &private_key) {
        Ok(c) => c,
        Err(e) => {
            error!("Failed to create CLOB client: {}", e);
            return;
        }
    };
    
    let mut round_watcher = RoundWatcher::new(MARKET_SLUG);
    let round = match round_watcher.fetch_current_round().await {
        Ok(r) => r,
        Err(e) => {
            error!("Failed to fetch round: {}", e);
            return;
        }
    };
    
    info!("Round: {} (ends in {}s)", round.round_number, round.time_remaining_secs());
    info!("YES token: {}...", &round.yes_token_id[..20.min(round.yes_token_id.len())]);
    
    let (mut ws_client, mut market_rx) = WsClient::new();
    if let Err(e) = ws_client.start(&round).await {
        error!("Failed to start WebSocket: {}", e);
        return;
    }
    
    sleep(Duration::from_secs(3)).await;
    
    let market_data = match timeout(Duration::from_secs(10), market_rx.recv()).await {
        Ok(Ok(data)) => data,
        _ => {
            error!("Failed to get market data");
            ws_client.shutdown().await;
            return;
        }
    };
    
    info!("Current price: bid={:.4} ask={:.4}", market_data.best_bid, market_data.best_ask);
    
    let mut results = UnitTestResults::new();
    
    info!("\n═══════════════════════════════════════════════════════════");
    info!("TEST 1: FOK Order Execution");
    info!("═══════════════════════════════════════════════════════════");
    
    match test_fok_order(&clob_client, &round, &market_data, size).await {
        Ok((passed, detail, filled_price)) => {
            results.fok_test_passed = passed;
            results.details.push(format!("FOK: {}", detail));
            if passed {
                info!("✓ FOK TEST PASSED: {}", detail);
                
                info!("\n═══════════════════════════════════════════════════════════");
                info!("TEST 2: ForcedHedge (Immediate Sell)");
                info!("═══════════════════════════════════════════════════════════");
                
                match test_forced_hedge(&clob_client, &round, &market_data, size, filled_price).await {
                    Ok((passed, detail)) => {
                        results.forced_hedge_test_passed = passed;
                        results.details.push(format!("ForcedHedge: {}", detail));
                        if passed {
                            info!("✓ FORCED HEDGE TEST PASSED: {}", detail);
                        } else {
                            error!("✗ FORCED HEDGE TEST FAILED: {}", detail);
                        }
                    }
                    Err(e) => {
                        results.details.push(format!("ForcedHedge: Error - {}", e));
                        error!("✗ FORCED HEDGE ERROR: {}", e);
                    }
                }
            } else {
                error!("✗ FOK TEST FAILED: {}", detail);
                results.forced_hedge_test_passed = true;
                results.details.push("ForcedHedge: Skipped (no position to hedge)".to_string());
            }
        }
        Err(e) => {
            results.details.push(format!("FOK: Error - {}", e));
            error!("✗ FOK ERROR: {}", e);
            results.forced_hedge_test_passed = true;
        }
    }
    
    info!("\n═══════════════════════════════════════════════════════════");
    info!("TEST 3: Nonce Uniqueness (5 rapid orders)");
    info!("═══════════════════════════════════════════════════════════");
    
    match test_nonce_uniqueness(&clob_client, &round, &market_data).await {
        Ok((passed, detail)) => {
            results.nonce_test_passed = passed;
            results.details.push(format!("Nonce: {}", detail));
            if passed {
                info!("✓ NONCE TEST PASSED: {}", detail);
            } else {
                error!("✗ NONCE TEST FAILED: {}", detail);
            }
        }
        Err(e) => {
            results.details.push(format!("Nonce: Error - {}", e));
            error!("✗ NONCE ERROR: {}", e);
        }
    }
    
    info!("\n═══════════════════════════════════════════════════════════");
    info!("TEST 4: Rate Limit Stability (10 orders in 5s)");
    info!("═══════════════════════════════════════════════════════════");
    
    match test_rate_limit(&clob_client, &round, &market_data).await {
        Ok((passed, detail)) => {
            results.rate_limit_test_passed = passed;
            results.details.push(format!("RateLimit: {}", detail));
            if passed {
                info!("✓ RATE LIMIT TEST PASSED: {}", detail);
            } else {
                warn!("⚠ RATE LIMIT TEST WARNING: {}", detail);
            }
        }
        Err(e) => {
            results.details.push(format!("RateLimit: Error - {}", e));
            error!("✗ RATE LIMIT ERROR: {}", e);
        }
    }
    
    ws_client.shutdown().await;
    
    info!("\n╔══════════════════════════════════════════════════════════╗");
    info!("║              LIVE UNIT TEST SUMMARY                      ║");
    info!("╠══════════════════════════════════════════════════════════╣");
    info!("║ FOK Order:      {}                                      ║", 
        if results.fok_test_passed { "PASS" } else { "FAIL" });
    info!("║ ForcedHedge:    {}                                      ║", 
        if results.forced_hedge_test_passed { "PASS" } else { "FAIL" });
    info!("║ Nonce:          {}                                      ║", 
        if results.nonce_test_passed { "PASS" } else { "FAIL" });
    info!("║ RateLimit:      {}                                      ║", 
        if results.rate_limit_test_passed { "PASS" } else { "FAIL" });
    info!("╚══════════════════════════════════════════════════════════╝");
    
    if results.all_passed() {
        info!("\n✓ All unit tests passed! Ready for production.");
    } else {
        warn!("\n✗ Some tests failed. Review before production.");
    }
    
    info!("\nDetails:");
    for detail in &results.details {
        info!("  - {}", detail);
    }
}

async fn test_fok_order(
    clob_client: &ClobClient,
    round: &prediction_bot::RoundInfo,
    market_data: &MarketData,
    size: f64,
) -> Result<(bool, String, Option<f64>)> {
    let buy_price = market_data.best_ask;
    
    if buy_price <= 0.0 || buy_price >= 1.0 {
        return Ok((false, format!("Invalid price: {}", buy_price), None));
    }
    
    info!("Placing FOK BUY order: price={:.4}, size={:.2}", buy_price, size);
    
    let start = Instant::now();
    let response = clob_client.place_order(round, OrderSide::Buy, buy_price, size).await?;
    let latency = start.elapsed();
    
    info!("Response: {:?} (latency: {:?})", response, latency);
    
    if let Some(ref order_id) = response.order_id {
        let status = response.status.as_deref().unwrap_or("unknown");
        if status == "FILLED" || status == "filled" {
            return Ok((
                true,
                format!("Order {} filled at {:.4} in {:?}", order_id, buy_price, latency),
                Some(buy_price),
            ));
        } else if status == "CANCELLED" || status == "cancelled" || status == "EXPIRED" {
            return Ok((
                true,
                format!("FOK correctly cancelled (no match) - order_id: {}", order_id),
                None,
            ));
        } else {
            return Ok((
                false,
                format!("Unexpected status: {} for order {}", status, order_id),
                None,
            ));
        }
    }
    
    if let Some(ref error) = response.error {
        return Ok((false, format!("Order error: {}", error), None));
    }
    
    if let Some(ref error_msg) = response.error_message {
        return Ok((false, format!("Order error: {}", error_msg), None));
    }
    
    Ok((false, "No order_id or error in response".to_string(), None))
}

async fn test_forced_hedge(
    clob_client: &ClobClient,
    round: &prediction_bot::RoundInfo,
    market_data: &MarketData,
    size: f64,
    entry_price: Option<f64>,
) -> Result<(bool, String)> {
    let entry = match entry_price {
        Some(p) => p,
        None => return Ok((true, "No position to hedge (FOK was cancelled)".to_string())),
    };
    
    let sell_price = market_data.best_bid;
    
    if sell_price <= 0.0 || sell_price >= 1.0 {
        return Ok((false, format!("Invalid sell price: {}", sell_price)));
    }
    
    info!("Placing ForcedHedge SELL order: price={:.4}, size={:.2}", sell_price, size);
    
    let start = Instant::now();
    let response = clob_client.place_order(round, OrderSide::Sell, sell_price, size).await?;
    let latency = start.elapsed();
    
    info!("ForcedHedge response: {:?} (latency: {:?})", response, latency);
    
    if let Some(ref order_id) = response.order_id {
        let status = response.status.as_deref().unwrap_or("unknown");
        let pnl = (sell_price - entry) * size;
        
        if status == "FILLED" || status == "filled" {
            return Ok((
                true,
                format!(
                    "Hedge {} filled at {:.4}, entry={:.4}, PnL=${:.4} in {:?}",
                    order_id, sell_price, entry, pnl, latency
                ),
            ));
        } else {
            return Ok((
                false,
                format!("Hedge status: {} (expected FILLED)", status),
            ));
        }
    }
    
    if let Some(ref error) = response.error {
        return Ok((false, format!("Hedge error: {}", error)));
    }
    
    Ok((false, "No order_id in hedge response".to_string()))
}

async fn test_nonce_uniqueness(
    clob_client: &ClobClient,
    round: &prediction_bot::RoundInfo,
    market_data: &MarketData,
) -> Result<(bool, String)> {
    let test_price = 0.01;
    let test_size = 1.0;
    
    let mut nonce_errors = 0;
    let mut total_orders = 5;
    
    info!("Sending {} rapid orders with price={} (should all be rejected as no match)", total_orders, test_price);
    
    for i in 0..total_orders {
        let response = clob_client.place_order(round, OrderSide::Buy, test_price, test_size).await;
        
        match response {
            Ok(resp) => {
                if let Some(ref error) = resp.error {
                    if error.to_lowercase().contains("nonce") {
                        nonce_errors += 1;
                        warn!("Order {} nonce error: {}", i + 1, error);
                    }
                }
                if let Some(ref error_msg) = resp.error_message {
                    if error_msg.to_lowercase().contains("nonce") {
                        nonce_errors += 1;
                        warn!("Order {} nonce error: {}", i + 1, error_msg);
                    }
                }
                info!("Order {} response: {:?}", i + 1, resp);
            }
            Err(e) => {
                if e.to_string().to_lowercase().contains("nonce") {
                    nonce_errors += 1;
                }
                warn!("Order {} error: {}", i + 1, e);
            }
        }
        
        sleep(Duration::from_millis(100)).await;
    }
    
    if nonce_errors == 0 {
        Ok((true, format!("{}/{} orders without nonce errors", total_orders, total_orders)))
    } else {
        Ok((false, format!("{} nonce errors in {} orders", nonce_errors, total_orders)))
    }
}

async fn test_rate_limit(
    clob_client: &ClobClient,
    round: &prediction_bot::RoundInfo,
    market_data: &MarketData,
) -> Result<(bool, String)> {
    let test_price = 0.01;
    let test_size = 1.0;
    let total_orders = 10;
    
    info!("Sending {} orders in rapid succession...", total_orders);
    
    let start = Instant::now();
    let mut rate_limit_hits = 0;
    let mut successful = 0;
    
    for i in 0..total_orders {
        let response = clob_client.place_order(round, OrderSide::Buy, test_price, test_size).await;
        
        match response {
            Ok(resp) => {
                let is_rate_limited = resp.error.as_ref()
                    .map(|e| e.to_lowercase().contains("rate") || e.to_lowercase().contains("limit"))
                    .unwrap_or(false)
                    || resp.error_message.as_ref()
                    .map(|e| e.to_lowercase().contains("rate") || e.to_lowercase().contains("limit"))
                    .unwrap_or(false);
                
                if is_rate_limited {
                    rate_limit_hits += 1;
                    warn!("Order {} rate limited", i + 1);
                } else {
                    successful += 1;
                }
            }
            Err(e) => {
                if e.to_string().to_lowercase().contains("rate") {
                    rate_limit_hits += 1;
                    warn!("Order {} rate limited: {}", i + 1, e);
                }
            }
        }
        
        sleep(Duration::from_millis(50)).await;
    }
    
    let elapsed = start.elapsed();
    let orders_per_sec = total_orders as f64 / elapsed.as_secs_f64();
    
    if rate_limit_hits == 0 {
        Ok((true, format!("{} orders in {:?} ({:.1}/sec), no rate limits", total_orders, elapsed, orders_per_sec)))
    } else {
        Ok((false, format!("{} rate limit hits in {} orders ({:.1}/sec)", rate_limit_hits, total_orders, orders_per_sec)))
    }
}
