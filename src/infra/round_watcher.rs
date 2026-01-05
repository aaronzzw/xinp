use crate::{BotError, Result, RoundInfo};
use chrono::{DateTime, Datelike, Duration as ChronoDuration, Timelike, Utc};
use reqwest::Client;
use serde::Deserialize;
use std::time::Duration;
use tokio::time::sleep;
use tracing::{debug, info, warn};

const GAMMA_API_BASE: &str = "https://gamma-api.polymarket.com";
const REQUEST_TIMEOUT_SECS: u64 = 5;
const MAX_RETRIES: u32 = 5;
const INITIAL_RETRY_MS: u64 = 500;
const MAX_RETRY_MS: u64 = 10000;
const ROUND_DURATION_MINS: i64 = 15;
const ROUND_BOUNDARY_BUFFER_SECS: i64 = 30;

#[derive(Debug, Deserialize)]
struct GammaMarket {
    #[serde(rename = "conditionId")]
    _condition_id: Option<String>,
    slug: String,
    #[serde(rename = "clobTokenIds")]
    clob_token_ids: Option<String>,
    #[serde(rename = "startDate")]
    _start_date: Option<String>,
    #[serde(rename = "endDate")]
    _end_date: Option<String>,
    #[serde(rename = "outcomes")]
    _outcomes: Option<String>,
    active: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct RoundWatcherStats {
    pub total_requests: u64,
    pub successful: u64,
    pub failed: u64,
    pub retries: u64,
    pub rate_limited: u64,
    pub round_changes: u64,
}

impl Default for RoundWatcherStats {
    fn default() -> Self {
        Self {
            total_requests: 0,
            successful: 0,
            failed: 0,
            retries: 0,
            rate_limited: 0,
            round_changes: 0,
        }
    }
}

pub struct RoundWatcher {
    client: Client,
    market_slug: String,
    stats: RoundWatcherStats,
    current_round: Option<RoundInfo>,
    last_round_number: Option<u64>,
}

impl RoundWatcher {
    pub fn new(market_slug: &str) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
            .build()
            .expect("Failed to create HTTP client");
        
        Self {
            client,
            market_slug: market_slug.to_string(),
            stats: RoundWatcherStats::default(),
            current_round: None,
            last_round_number: None,
        }
    }

    pub fn is_near_round_boundary(&self) -> bool {
        if let Some(ref round) = self.current_round {
            let remaining = round.time_remaining_secs();
            remaining <= ROUND_BOUNDARY_BUFFER_SECS && remaining > 0
        } else {
            false
        }
    }

    pub fn should_force_round_check(&self) -> bool {
        if let Some(ref round) = self.current_round {
            let remaining = round.time_remaining_secs();
            remaining <= 0
        } else {
            true
        }
    }

    pub fn get_recommended_check_interval_secs(&self) -> u64 {
        if let Some(ref round) = self.current_round {
            let remaining = round.time_remaining_secs();
            if remaining <= 5 {
                1
            } else if remaining <= 30 {
                2
            } else if remaining <= 60 {
                5
            } else {
                10
            }
        } else {
            1
        }
    }

    pub async fn fetch_current_round(&mut self) -> Result<RoundInfo> {
        let mut retry_count = 0;
        let mut backoff_ms = INITIAL_RETRY_MS;
        
        loop {
            self.stats.total_requests += 1;
            
            match self.do_fetch().await {
                Ok(round) => {
                    self.stats.successful += 1;
                    
                    if let Some(last) = self.last_round_number {
                        if round.round_number != last {
                            info!(
                                "=== ROUND CHANGE DETECTED: {} -> {} ===",
                                last, round.round_number
                            );
                            self.stats.round_changes += 1;
                        }
                    }
                    
                    self.last_round_number = Some(round.round_number);
                    self.current_round = Some(round.clone());
                    return Ok(round);
                }
                Err(e) => {
                    retry_count += 1;
                    self.stats.retries += 1;
                    
                    if let BotError::Api(ref msg) = e {
                        if msg.contains("429") {
                            self.stats.rate_limited += 1;
                        }
                    }
                    
                    if retry_count > MAX_RETRIES {
                        self.stats.failed += 1;
                        return Err(e);
                    }
                    
                    warn!(
                        "Fetch failed (attempt {}/{}): {}. Retrying in {}ms",
                        retry_count, MAX_RETRIES, e, backoff_ms
                    );
                    
                    sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms * 2).min(MAX_RETRY_MS);
                }
            }
        }
    }

    fn compute_current_round_slug(&self) -> String {
        let now = Utc::now();
        let timestamp = now.timestamp();
        let round_start = (timestamp / 900) * 900;
        format!("btc-updown-15m-{}", round_start)
    }

    async fn do_fetch(&self) -> Result<RoundInfo> {
        let dynamic_slug = self.compute_current_round_slug();
        let url = format!(
            "{}/markets?slug={}",
            GAMMA_API_BASE, dynamic_slug
        );
        
        debug!("Fetching market data from: {} (computed slug: {})", url, dynamic_slug);
        
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| BotError::NetworkError(format!("Request failed: {}", e)))?;
        
        let status = response.status();
        if !status.is_success() {
            return Err(BotError::Api(format!("HTTP {}: {}", status.as_u16(), status)));
        }
        
        let markets: Vec<GammaMarket> = response
            .json()
            .await
            .map_err(|e| BotError::ParseError(format!("JSON parse error: {}", e)))?;
        
        if markets.is_empty() {
            let fallback_url = format!(
                "{}/events?active=true&closed=false&limit=100",
                GAMMA_API_BASE
            );
            debug!("No market found, trying events API fallback");
            
            let fallback_response = self
                .client
                .get(&fallback_url)
                .send()
                .await
                .map_err(|e| BotError::NetworkError(format!("Fallback request failed: {}", e)))?;
            
            if fallback_response.status().is_success() {
                let events: Vec<serde_json::Value> = fallback_response
                    .json()
                    .await
                    .map_err(|e| BotError::ParseError(format!("Events JSON parse error: {}", e)))?;
                
                for event in events {
                    let slug = event.get("slug").and_then(|s| s.as_str()).unwrap_or("");
                    if slug.starts_with("btc-updown-15m") {
                        info!("Found BTC updown 15m event: {}", slug);
                        if let Some(markets_arr) = event.get("markets").and_then(|m| m.as_array()) {
                            if let Some(market_json) = markets_arr.first() {
                                let market: GammaMarket = serde_json::from_value(market_json.clone())
                                    .map_err(|e| BotError::ParseError(format!("Market parse error: {}", e)))?;
                                return self.parse_market(market);
                            }
                        }
                    }
                }
            }
            
            return Err(BotError::Api(format!(
                "No active BTC-UPDOWN-15M market found. Computed slug: {}",
                dynamic_slug
            )));
        }
        
        let market = markets
            .into_iter()
            .find(|m| m.active.unwrap_or(true))
            .ok_or_else(|| BotError::Api("No active market found".to_string()))?;
        
        info!("Found market: {} (computed: {})", market.slug, dynamic_slug);
        self.parse_market(market)
    }

    fn parse_market(&self, market: GammaMarket) -> Result<RoundInfo> {
        let token_ids_str = market
            .clob_token_ids
            .ok_or_else(|| BotError::ParseError("Missing clob_token_ids".to_string()))?;
        
        let token_ids_str = token_ids_str.trim_matches(|c| c == '[' || c == ']' || c == '"');
        let token_ids: Vec<&str> = token_ids_str
            .split(',')
            .map(|s| s.trim().trim_matches('"'))
            .collect();
        
        if token_ids.len() < 2 {
            return Err(BotError::ParseError(format!(
                "Expected 2 token IDs, got {}",
                token_ids.len()
            )));
        }
        
        let yes_token_id = token_ids[0].to_string();
        let no_token_id = token_ids[1].to_string();
        
        if yes_token_id.is_empty() || no_token_id.is_empty() {
            return Err(BotError::InvalidTokenId(
                "Token ID is empty".to_string(),
            ));
        }
        
        let now = Utc::now();
        let round_number = self.calculate_round_number(now);
        let (start_time, end_time) = self.calculate_round_times(round_number);
        
        Ok(RoundInfo {
            round_number,
            token_id: yes_token_id.clone(),
            yes_token_id,
            no_token_id,
            slug: market.slug,
            start_time,
            end_time,
        })
    }

    fn calculate_round_number(&self, now: DateTime<Utc>) -> u64 {
        let minutes_since_midnight = now.time().num_seconds_from_midnight() / 60;
        (minutes_since_midnight / ROUND_DURATION_MINS as u32) as u64
    }

    fn calculate_round_times(&self, round_number: u64) -> (DateTime<Utc>, DateTime<Utc>) {
        let now = Utc::now();
        let today_start = now
            .date_naive()
            .and_hms_opt(0, 0, 0)
            .unwrap();
        let today_start: DateTime<Utc> = DateTime::from_naive_utc_and_offset(today_start, Utc);
        
        let start_minutes = round_number as i64 * ROUND_DURATION_MINS;
        let start_time = today_start + ChronoDuration::minutes(start_minutes);
        let end_time = start_time + ChronoDuration::minutes(ROUND_DURATION_MINS);
        
        (start_time, end_time)
    }

    pub async fn wait_for_next_round(&mut self) -> Result<RoundInfo> {
        if let Some(ref current) = self.current_round {
            let remaining = current.time_remaining_secs();
            if remaining > 0 {
                info!("Waiting {}s for next round", remaining);
                sleep(Duration::from_secs(remaining as u64 + 1)).await;
            }
        }
        
        self.fetch_current_round().await
    }

    pub async fn check_round_change(&mut self) -> Result<Option<RoundInfo>> {
        if self.should_force_round_check() {
            info!("Round time expired, forcing round check...");
        }
        
        let new_round = self.fetch_current_round().await?;
        
        if let Some(ref current) = self.current_round {
            if new_round.round_number != current.round_number 
               || new_round.yes_token_id != current.yes_token_id
               || new_round.no_token_id != current.no_token_id
            {
                info!(
                    "Round change detected: {} (tokens: {}...) -> {} (tokens: {}...)",
                    current.round_number,
                    &current.yes_token_id[..10.min(current.yes_token_id.len())],
                    new_round.round_number,
                    &new_round.yes_token_id[..10.min(new_round.yes_token_id.len())]
                );
                self.current_round = Some(new_round.clone());
                return Ok(Some(new_round));
            }
        } else {
            self.current_round = Some(new_round.clone());
            return Ok(Some(new_round));
        }
        
        Ok(None)
    }

    pub fn get_current_round(&self) -> Option<&RoundInfo> {
        self.current_round.as_ref()
    }

    pub fn get_stats(&self) -> &RoundWatcherStats {
        &self.stats
    }

    pub fn update_market_slug(&mut self, slug: &str) {
        self.market_slug = slug.to_string();
        info!("Market slug updated to: {}", slug);
    }

    pub fn get_time_to_next_round(&self) -> Option<i64> {
        self.current_round.as_ref().map(|r| r.time_remaining_secs())
    }
}
