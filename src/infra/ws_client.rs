use crate::{BotError, MarketData, Result, RoundInfo};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch, RwLock};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info, warn};

const WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
const MAX_RECONNECT_ATTEMPTS: u32 = 10;
const INITIAL_BACKOFF_MS: u64 = 1000;
const MAX_BACKOFF_MS: u64 = 30000;
const SUBSCRIPTION_CHECK_INTERVAL_MS: u64 = 500;
const HEARTBEAT_INTERVAL_SECS: u64 = 5;
const HEARTBEAT_TIMEOUT_SECS: u64 = 10;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum WsMessage {
    #[serde(rename = "book")]
    Book {
        market: String,
        bids: Vec<(String, String)>,
        asks: Vec<(String, String)>,
    },
    #[serde(rename = "price_change")]
    PriceChange {
        market: String,
        #[serde(default)]
        best_bid: Option<String>,
        #[serde(default)]
        best_ask: Option<String>,
    },
    #[serde(rename = "last_trade_price")]
    LastTradePrice {
        market: String,
        price: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscription {
    pub yes_token_id: String,
    pub no_token_id: String,
    pub round_number: u64,
}

#[derive(Debug, Clone)]
pub struct WsStats {
    pub disconnects: u32,
    pub successful_reconnects: u32,
    pub failed_reconnects: u32,
    pub messages_received: u64,
    pub subscription_switches: u32,
}

impl Default for WsStats {
    fn default() -> Self {
        Self {
            disconnects: 0,
            successful_reconnects: 0,
            failed_reconnects: 0,
            messages_received: 0,
            subscription_switches: 0,
        }
    }
}

pub struct WsClient {
    subscription_tx: watch::Sender<Option<Subscription>>,
    subscription_rx: watch::Receiver<Option<Subscription>>,
    market_tx: broadcast::Sender<MarketData>,
    stats: Arc<RwLock<WsStats>>,
    shutdown_tx: Option<mpsc::Sender<()>>,
}

impl WsClient {
    pub fn new() -> (Self, broadcast::Receiver<MarketData>) {
        let (market_tx, market_rx) = broadcast::channel(1000);
        let (subscription_tx, subscription_rx) = watch::channel(None);
        
        (
            Self {
                subscription_tx,
                subscription_rx,
                market_tx,
                stats: Arc::new(RwLock::new(WsStats::default())),
                shutdown_tx: None,
            },
            market_rx,
        )
    }

    pub async fn subscribe(&self, round: &RoundInfo) -> Result<()> {
        let new_sub = Subscription {
            yes_token_id: round.yes_token_id.clone(),
            no_token_id: round.no_token_id.clone(),
            round_number: round.round_number,
        };
        
        {
            let current = self.subscription_rx.borrow();
            if let Some(ref existing) = *current {
                if existing.yes_token_id == new_sub.yes_token_id 
                    && existing.no_token_id == new_sub.no_token_id 
                {
                    debug!("Already subscribed to this market");
                    return Ok(());
                }
            }
        }
        
        info!(
            "=== SUBSCRIPTION SWITCH: Round {} -> YES: {}, NO: {} ===",
            round.round_number, 
            &round.yes_token_id[..20.min(round.yes_token_id.len())],
            &round.no_token_id[..20.min(round.no_token_id.len())]
        );
        
        self.subscription_tx.send(Some(new_sub))
            .map_err(|_| BotError::WebSocket("Failed to update subscription".to_string()))?;
        
        {
            let mut stats = self.stats.write().await;
            stats.subscription_switches += 1;
        }
        
        Ok(())
    }

    pub async fn start(&mut self, round: &RoundInfo) -> Result<()> {
        self.subscribe(round).await?;
        
        let (shutdown_tx, shutdown_rx) = mpsc::channel(1);
        self.shutdown_tx = Some(shutdown_tx);
        
        let subscription_rx = self.subscription_rx.clone();
        let market_tx = self.market_tx.clone();
        let stats = self.stats.clone();
        
        tokio::spawn(async move {
            Self::run_connection_loop(subscription_rx, market_tx, stats, shutdown_rx).await;
        });
        
        Ok(())
    }

    async fn run_connection_loop(
        subscription_rx: watch::Receiver<Option<Subscription>>,
        market_tx: broadcast::Sender<MarketData>,
        stats: Arc<RwLock<WsStats>>,
        mut shutdown_rx: mpsc::Receiver<()>,
    ) {
        let mut reconnect_attempts = 0;
        let mut backoff_ms = INITIAL_BACKOFF_MS;
        
        loop {
            tokio::select! {
                _ = shutdown_rx.recv() => {
                    info!("WebSocket shutdown requested");
                    return;
                }
                result = Self::connect_and_run(&subscription_rx, &market_tx, &stats) => {
                    match result {
                        Ok(()) => {
                            info!("WebSocket connection closed normally");
                            reconnect_attempts = 0;
                            backoff_ms = INITIAL_BACKOFF_MS;
                        }
                        Err(e) => {
                            error!("WebSocket error: {}", e);
                            {
                                let mut s = stats.write().await;
                                s.disconnects += 1;
                            }
                            
                            reconnect_attempts += 1;
                            if reconnect_attempts > MAX_RECONNECT_ATTEMPTS {
                                error!("Max reconnect attempts ({}) exceeded", MAX_RECONNECT_ATTEMPTS);
                                {
                                    let mut s = stats.write().await;
                                    s.failed_reconnects += 1;
                                }
                                return;
                            }
                            
                            warn!(
                                "Reconnecting in {}ms (attempt {}/{})",
                                backoff_ms, reconnect_attempts, MAX_RECONNECT_ATTEMPTS
                            );
                            sleep(Duration::from_millis(backoff_ms)).await;
                            backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                        }
                    }
                }
            }
            
            sleep(Duration::from_millis(100)).await;
        }
    }

    async fn connect_and_run(
        subscription_rx: &watch::Receiver<Option<Subscription>>,
        market_tx: &broadcast::Sender<MarketData>,
        stats: &Arc<RwLock<WsStats>>,
    ) -> Result<()> {
        let (ws_stream, _) = connect_async(WS_URL)
            .await
            .map_err(|e| BotError::WebSocket(format!("Connection failed: {}", e)))?;
        
        info!("WebSocket connected to {}", WS_URL);
        
        {
            let mut s = stats.write().await;
            s.successful_reconnects += 1;
        }
        
        let (mut write, mut read) = ws_stream.split();
        
        let mut last_subscription: Option<Subscription> = None;
        let mut subscription_rx = subscription_rx.clone();
        
        loop {
            let current_sub = subscription_rx.borrow().clone();
            
            if current_sub != last_subscription {
                if let Some(ref sub) = current_sub {
                    let subscribe_msg = json!({
                        "assets_ids": [&sub.yes_token_id, &sub.no_token_id],
                        "type": "market"
                    });
                    
                    info!(
                        ">>> Sending NEW subscription for round {}: {:?}",
                        sub.round_number,
                        subscribe_msg
                    );
                    
                    write
                        .send(Message::Text(subscribe_msg.to_string()))
                        .await
                        .map_err(|e| BotError::WebSocket(format!("Send failed: {}", e)))?;
                    
                    last_subscription = current_sub.clone();
                }
            }
            
            tokio::select! {
                _ = subscription_rx.changed() => {
                    info!("Subscription change detected, will send new subscription");
                    continue;
                }
                msg_result = timeout(Duration::from_millis(SUBSCRIPTION_CHECK_INTERVAL_MS), read.next()) => {
                    match msg_result {
                        Ok(Some(Ok(Message::Text(text)))) => {
                            {
                                let mut s = stats.write().await;
                                s.messages_received += 1;
                            }
                            
                            let yes_id = last_subscription.as_ref().map(|s| s.yes_token_id.as_str()).unwrap_or("");
                            if let Err(e) = Self::process_message_with_filter(&text, market_tx, yes_id).await {
                                debug!("Failed to process message: {}", e);
                            }
                        }
                        Ok(Some(Ok(Message::Ping(data)))) => {
                            write
                                .send(Message::Pong(data))
                                .await
                                .map_err(|e| BotError::WebSocket(format!("Pong failed: {}", e)))?;
                        }
                        Ok(Some(Ok(Message::Close(_)))) => {
                            info!("Server closed connection");
                            return Ok(());
                        }
                        Ok(Some(Err(e))) => {
                            return Err(BotError::WebSocket(format!("Read error: {}", e)));
                        }
                        Ok(None) => {
                            return Err(BotError::WebSocket("Stream ended".to_string()));
                        }
                        Err(_) => {
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    async fn process_message_with_filter(
        text: &str,
        market_tx: &broadcast::Sender<MarketData>,
        yes_token_id: &str,
    ) -> Result<()> {
        let msg: serde_json::Value = serde_json::from_str(text)
            .map_err(|e| BotError::ParseError(format!("JSON parse error: {}", e)))?;
        
        let event_type = msg.get("event_type").and_then(|v| v.as_str()).unwrap_or("");
        let msg_asset_id = msg.get("asset_id").and_then(|v| v.as_str()).unwrap_or("");
        
        let is_yes_token = msg_asset_id == yes_token_id;
        
        let market_data = match event_type {
            "price_change" => {
                if let Some(changes) = msg.get("price_changes").and_then(|v| v.as_array()) {
                    let mut result: Option<MarketData> = None;
                    for change in changes {
                        let change_asset = change.get("asset_id").and_then(|v| v.as_str()).unwrap_or("");
                        if change_asset != yes_token_id {
                            continue;
                        }
                        
                        let best_bid: f64 = change
                            .get("best_bid")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(0.0);
                        let best_ask: f64 = change
                            .get("best_ask")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(0.0);
                        
                        if best_bid > 0.0 && best_ask > 0.0 {
                            debug!("[PRICE-YES] bid={:.4} ask={:.4}", best_bid, best_ask);
                            result = Some(MarketData {
                                best_bid,
                                best_ask,
                                last_trade_price: None,
                                timestamp: Utc::now(),
                            });
                            break;
                        }
                    }
                    result
                } else {
                    None
                }
            }
            "book" => {
                if !is_yes_token {
                    return Ok(());
                }
                
                let bids = msg.get("bids").and_then(|v| v.as_array());
                let asks = msg.get("asks").and_then(|v| v.as_array());
                
                if let (Some(bids), Some(asks)) = (bids, asks) {
                    let best_bid = bids
                        .iter()
                        .filter_map(|b| {
                            b.get("price")
                                .and_then(|p| p.as_str())
                                .and_then(|s| s.parse::<f64>().ok())
                        })
                        .max_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal))
                        .unwrap_or(0.0);
                    let best_ask = asks
                        .iter()
                        .filter_map(|a| {
                            a.get("price")
                                .and_then(|p| p.as_str())
                                .and_then(|s| s.parse::<f64>().ok())
                        })
                        .min_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal))
                        .unwrap_or(0.0);
                    
                    if best_bid > 0.0 && best_ask > 0.0 {
                        debug!("[BOOK-YES] bid={:.4} ask={:.4}", best_bid, best_ask);
                        Some(MarketData {
                            best_bid,
                            best_ask,
                            last_trade_price: None,
                            timestamp: Utc::now(),
                        })
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
            _ => None,
        };
        
        if let Some(data) = market_data {
            let _ = market_tx.send(data);
        }
        
        Ok(())
    }
    
    pub async fn get_stats(&self) -> WsStats {
        self.stats.read().await.clone()
    }

    pub async fn update_subscription(&self, round: &RoundInfo) -> Result<()> {
        self.subscribe(round).await
    }

    pub async fn shutdown(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(()).await;
        }
    }

    pub fn get_current_subscription(&self) -> Option<Subscription> {
        self.subscription_rx.borrow().clone()
    }
}

impl Default for WsClient {
    fn default() -> Self {
        Self::new().0
    }
}
