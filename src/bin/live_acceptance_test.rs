use chrono::Utc;
use prediction_bot::infra::{RoundWatcher, WsClient};
use prediction_bot::{MarketData, Result};
use reqwest::Client;
use std::env;
use std::time::Duration;
use tokio::time::{sleep, timeout, Instant};
use tracing::{error, info, warn};
use tracing_subscriber;

const MARKET_SLUG: &str = "btc-updown-15m";
const TICK_TOLERANCE: f64 = 0.01;
const MIN_PUSH_FREQUENCY_PER_SEC: f64 = 1.0;
const TEST_DURATION_SECS: u64 = 30;

#[derive(Debug)]
struct TestResults {
    l1_passed: bool,
    l2_passed: bool,
    l3_passed: bool,
    l4_passed: bool,
    details: Vec<String>,
}

impl TestResults {
    fn new() -> Self {
        Self {
            l1_passed: false,
            l2_passed: false,
            l3_passed: false,
            l4_passed: false,
            details: Vec::new(),
        }
    }
    
    fn all_passed(&self) -> bool {
        self.l1_passed && self.l2_passed && self.l3_passed && self.l4_passed
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();
    
    info!("=== Live Acceptance Test ===");
    info!("Run this before live trading to verify API connectivity");
    
    let market_slug = env::var("POLYMARKET_MARKET_SLUG")
        .unwrap_or_else(|_| MARKET_SLUG.to_string());
    
    info!("Market: {}", market_slug);
    
    let mut results = TestResults::new();
    
    info!("\n--- L1: WS vs REST Price Consistency ---");
    match test_l1_price_consistency(&market_slug).await {
        Ok((passed, detail)) => {
            results.l1_passed = passed;
            results.details.push(format!("L1: {}", detail));
            if passed {
                info!("L1 PASSED: {}", detail);
            } else {
                error!("L1 FAILED: {}", detail);
            }
        }
        Err(e) => {
            results.details.push(format!("L1: Error - {}", e));
            error!("L1 ERROR: {}", e);
        }
    }
    
    info!("\n--- L2: Token ID & Round Validation ---");
    match test_l2_token_validation(&market_slug).await {
        Ok((passed, detail)) => {
            results.l2_passed = passed;
            results.details.push(format!("L2: {}", detail));
            if passed {
                info!("L2 PASSED: {}", detail);
            } else {
                error!("L2 FAILED: {}", detail);
            }
        }
        Err(e) => {
            results.details.push(format!("L2: Error - {}", e));
            error!("L2 ERROR: {}", e);
        }
    }
    
    info!("\n--- L3: WS Push Frequency ---");
    match test_l3_push_frequency(&market_slug).await {
        Ok((passed, detail)) => {
            results.l3_passed = passed;
            results.details.push(format!("L3: {}", detail));
            if passed {
                info!("L3 PASSED: {}", detail);
            } else {
                warn!("L3 WARNING: {}", detail);
            }
        }
        Err(e) => {
            results.details.push(format!("L3: Error - {}", e));
            error!("L3 ERROR: {}", e);
        }
    }
    
    info!("\n--- L4: API Instance Consistency ---");
    match test_l4_api_consistency().await {
        Ok((passed, detail)) => {
            results.l4_passed = passed;
            results.details.push(format!("L4: {}", detail));
            if passed {
                info!("L4 PASSED: {}", detail);
            } else {
                error!("L4 FAILED: {}", detail);
            }
        }
        Err(e) => {
            results.details.push(format!("L4: Error - {}", e));
            error!("L4 ERROR: {}", e);
        }
    }
    
    info!("\n=== Test Summary ===");
    info!("L1 (Price Consistency): {}", if results.l1_passed { "PASS" } else { "FAIL" });
    info!("L2 (Token Validation):  {}", if results.l2_passed { "PASS" } else { "FAIL" });
    info!("L3 (Push Frequency):    {}", if results.l3_passed { "PASS" } else { "WARN" });
    info!("L4 (API Consistency):   {}", if results.l4_passed { "PASS" } else { "FAIL" });
    
    if results.all_passed() {
        info!("\n✓ All tests passed. Ready for live trading.");
    } else {
        warn!("\n✗ Some tests failed. Review before live trading.");
    }
}

async fn test_l1_price_consistency(market_slug: &str) -> Result<(bool, String)> {
    let mut round_watcher = RoundWatcher::new(market_slug);
    let round = round_watcher.fetch_current_round().await?;
    
    let (mut ws_client, mut market_rx) = WsClient::new();
    ws_client.start(&round).await?;
    
    sleep(Duration::from_secs(3)).await;
    
    let ws_price = match timeout(Duration::from_secs(10), market_rx.recv()).await {
        Ok(Ok(data)) => Some(data.mid_price()),
        _ => None,
    };
    
    ws_client.shutdown().await;
    
    let rest_price = fetch_rest_price(market_slug).await?;
    
    match (ws_price, rest_price) {
        (Some(ws), Some(rest)) => {
            let diff = (ws - rest).abs();
            let passed = diff <= TICK_TOLERANCE;
            Ok((
                passed,
                format!(
                    "WS: {:.4}, REST: {:.4}, Diff: {:.4} (tolerance: {:.2})",
                    ws, rest, diff, TICK_TOLERANCE
                ),
            ))
        }
        (None, _) => Ok((false, "Failed to get WS price".to_string())),
        (_, None) => Ok((false, "Failed to get REST price".to_string())),
    }
}

async fn test_l2_token_validation(market_slug: &str) -> Result<(bool, String)> {
    let mut round_watcher = RoundWatcher::new(market_slug);
    let round = round_watcher.fetch_current_round().await?;
    
    let yes_valid = !round.yes_token_id.is_empty() && round.yes_token_id_u256().is_ok();
    let no_valid = !round.no_token_id.is_empty() && round.no_token_id_u256().is_ok();
    let round_valid = round.round_number > 0;
    
    let passed = yes_valid && no_valid && round_valid;
    
    Ok((
        passed,
        format!(
            "Round: {}, YES token: {} (valid: {}), NO token: {} (valid: {})",
            round.round_number,
            &round.yes_token_id[..20.min(round.yes_token_id.len())],
            yes_valid,
            &round.no_token_id[..20.min(round.no_token_id.len())],
            no_valid
        ),
    ))
}

async fn test_l3_push_frequency(market_slug: &str) -> Result<(bool, String)> {
    let mut round_watcher = RoundWatcher::new(market_slug);
    let round = round_watcher.fetch_current_round().await?;
    
    let (mut ws_client, mut market_rx) = WsClient::new();
    ws_client.start(&round).await?;
    
    let start = Instant::now();
    let mut message_count = 0;
    
    while start.elapsed().as_secs() < TEST_DURATION_SECS {
        match timeout(Duration::from_secs(5), market_rx.recv()).await {
            Ok(Ok(_)) => message_count += 1,
            _ => {}
        }
    }
    
    ws_client.shutdown().await;
    
    let frequency = message_count as f64 / TEST_DURATION_SECS as f64;
    let passed = frequency >= MIN_PUSH_FREQUENCY_PER_SEC;
    
    Ok((
        passed,
        format!(
            "{} messages in {}s = {:.2}/sec (min: {:.1}/sec)",
            message_count, TEST_DURATION_SECS, frequency, MIN_PUSH_FREQUENCY_PER_SEC
        ),
    ))
}

async fn test_l4_api_consistency() -> Result<(bool, String)> {
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| prediction_bot::BotError::NetworkError(e.to_string()))?;
    
    let gamma_response = client
        .get("https://gamma-api.polymarket.com/markets?limit=1")
        .send()
        .await;
    
    let clob_response = client
        .get("https://clob.polymarket.com/")
        .send()
        .await;
    
    let ws_reachable = tokio_tungstenite::connect_async(
        "wss://ws-subscriptions-clob.polymarket.com/ws/market",
    )
    .await
    .is_ok();
    
    let gamma_ok = gamma_response.map(|r| r.status().is_success()).unwrap_or(false);
    let clob_ok = clob_response.is_ok();
    
    let passed = gamma_ok && ws_reachable;
    
    Ok((
        passed,
        format!(
            "Gamma API: {}, CLOB: {}, WS: {}",
            if gamma_ok { "OK" } else { "FAIL" },
            if clob_ok { "OK" } else { "FAIL" },
            if ws_reachable { "OK" } else { "FAIL" }
        ),
    ))
}

async fn fetch_rest_price(market_slug: &str) -> Result<Option<f64>> {
    let mut round_watcher = RoundWatcher::new(market_slug);
    let round = round_watcher.fetch_current_round().await?;
    
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| prediction_bot::BotError::NetworkError(e.to_string()))?;
    
    let url = format!(
        "https://clob.polymarket.com/book?token_id={}",
        round.yes_token_id
    );
    
    let response = client
        .get(&url)
        .send()
        .await
        .map_err(|e| prediction_bot::BotError::NetworkError(e.to_string()))?;
    
    let book: serde_json::Value = response
        .json()
        .await
        .map_err(|e| prediction_bot::BotError::ParseError(e.to_string()))?;
    
    let best_bid = book["bids"].as_array()
        .and_then(|b| b.first())
        .and_then(|p| p["price"].as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);
    
    let best_ask = book["asks"].as_array()
        .and_then(|a| a.first())
        .and_then(|p| p["price"].as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);
    
    if best_bid > 0.0 && best_ask > 0.0 {
        let mid = (best_bid + best_ask) / 2.0;
        info!("REST CLOB book: bid={:.4} ask={:.4} mid={:.4}", best_bid, best_ask, mid);
        return Ok(Some(mid));
    }
    
    Ok(None)
}
