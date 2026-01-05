use crate::governor::Governor;
use crate::infra::{ClobClient, OrderSide};
use crate::{
    BotError, MarketData, PositionState, Profile, Result, RoundInfo,
    SharedState,
};
use chrono::{DateTime, Utc};
use std::collections::VecDeque;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::{sleep, Instant};
use tracing::{debug, error, info, warn};

const PRICE_WINDOW_SIZE: usize = 100;
const MIN_TICKS_FOR_SIGNAL: usize = 3;

pub struct StrategyEngine {
    profile: Profile,
    state: SharedState,
    governor: Governor,
    price_history: VecDeque<(DateTime<Utc>, f64)>,
    window_start: Option<Instant>,
    leg1_entry: Option<(f64, DateTime<Utc>)>,
}

impl StrategyEngine {
    pub fn new(profile: Profile, state: SharedState) -> Self {
        let governor = Governor::new(state.clone());
        
        Self {
            profile,
            state,
            governor,
            price_history: VecDeque::with_capacity(PRICE_WINDOW_SIZE),
            window_start: None,
            leg1_entry: None,
        }
    }

    pub async fn run_cycle(
        &mut self,
        round: &RoundInfo,
        clob_client: &ClobClient,
        market_rx: &mut broadcast::Receiver<MarketData>,
    ) -> Result<()> {
        self.governor.run_all_checks().await?;
        
        info!(
            "Starting cycle for round {} with profile {:?}",
            round.round_number, self.profile
        );
        
        self.price_history.clear();
        self.window_start = Some(Instant::now());
        self.leg1_entry = None;
        
        {
            let mut state = self.state.write().await;
            state.current_round = Some(round.clone());
            state.position.round_number = round.round_number;
            state.position.reset();
        }
        
        let cycle_deadline = round.end_time;
        
        loop {
            if Utc::now() >= cycle_deadline {
                warn!("Round {} ended, abandoning cycle", round.round_number);
                self.handle_round_end(round, clob_client).await?;
                break;
            }
            
            let market_data = match tokio::time::timeout(
                Duration::from_secs(5),
                market_rx.recv(),
            )
            .await
            {
                Ok(Ok(data)) => data,
                Ok(Err(_)) => continue,
                Err(_) => {
                    debug!("Market data timeout, continuing...");
                    continue;
                }
            };
            
            self.update_price_history(&market_data);
            
            let position_state = self.state.read().await.position.state;
            
            match position_state {
                PositionState::Flat => {
                    if self.check_leg1_trigger(&market_data).await {
                        self.execute_leg1(round, clob_client, &market_data).await?;
                    }
                }
                PositionState::Leg1Open => {
                    if self.check_hedge_trigger(&market_data).await {
                        self.execute_hedge(round, clob_client, &market_data).await?;
                        self.governor.record_success().await;
                        break;
                    }
                    
                    if self.check_forced_hedge().await {
                        warn!("Forced hedge triggered after escape timeout");
                        self.execute_forced_hedge(round, clob_client, &market_data)
                            .await?;
                        break;
                    }
                }
                PositionState::Hedged => {
                    info!("Position fully hedged, cycle complete");
                    break;
                }
            }
            
            sleep(Duration::from_millis(100)).await;
        }
        
        Ok(())
    }

    fn update_price_history(&mut self, market_data: &MarketData) {
        let mid = market_data.mid_price();
        self.price_history
            .push_back((market_data.timestamp, mid));
        
        while self.price_history.len() > PRICE_WINDOW_SIZE {
            self.price_history.pop_front();
        }
        
        let drop = self.calculate_drop();
        
        if self.price_history.len() % 10 == 0 {
            info!(
                "[PRICE] bid={:.4} ask={:.4} mid={:.4} | drop={:.3}%",
                market_data.best_bid,
                market_data.best_ask,
                mid,
                drop * 100.0
            );
        }
    }

    async fn check_leg1_trigger(&self, _market_data: &MarketData) -> bool {
        if self.price_history.len() < MIN_TICKS_FOR_SIGNAL {
            return false;
        }
        
        let drop = self.calculate_drop();
        let move_pct = self.profile.move_pct();
        
        if drop >= move_pct {
            info!(
                "Leg1 trigger: drop={:.4}% >= threshold={:.4}% (within {}min window)",
                drop * 100.0,
                move_pct * 100.0,
                self.profile.window_min()
            );
            return true;
        }
        
        false
    }

    fn calculate_drop(&self) -> f64 {
        if self.price_history.is_empty() {
            return 0.0;
        }
        
        let window_mins = self.profile.window_min() as i64;
        let cutoff = Utc::now() - chrono::Duration::minutes(window_mins);
        
        let relevant_prices: Vec<f64> = self
            .price_history
            .iter()
            .filter(|(ts, _)| *ts >= cutoff)
            .map(|(_, p)| *p)
            .collect();
        
        if relevant_prices.is_empty() {
            return 0.0;
        }
        
        let max_price = relevant_prices
            .iter()
            .copied()
            .fold(f64::NEG_INFINITY, f64::max);
        let current_price = relevant_prices.last().copied().unwrap_or(0.0);
        
        if max_price > 0.0 {
            (max_price - current_price) / max_price
        } else {
            0.0
        }
    }

    async fn check_hedge_trigger(&self, market_data: &MarketData) -> bool {
        let state = self.state.read().await;
        
        if let Some(entry_price) = state.position.entry_price {
            let sum_target = self.profile.sum_target();
            let current = market_data.mid_price();
            let yes_price = market_data.best_bid;
            let no_price = 1.0 - yes_price;
            let combined = yes_price + no_price;
            
            if combined >= sum_target {
                let profit_pct = ((current - entry_price) / entry_price) * 100.0;
                info!(
                    "Hedge trigger: YES+NO={:.4} >= sum_target={:.4}, profit={:.2}%",
                    combined,
                    sum_target,
                    profit_pct
                );
                return true;
            }
            
            if current > entry_price {
                let profit_pct = ((current - entry_price) / entry_price) * 100.0;
                if profit_pct >= 0.5 {
                    info!(
                        "Hedge trigger: price={:.4} > entry={:.4}, profit={:.2}%",
                        current,
                        entry_price,
                        profit_pct
                    );
                    return true;
                }
            }
        }
        
        false
    }

    async fn check_forced_hedge(&self) -> bool {
        if let Some((_, entry_time)) = self.leg1_entry {
            let escape_secs = self.profile.escape_seconds();
            let elapsed = (Utc::now() - entry_time).num_seconds();
            
            if elapsed >= escape_secs as i64 {
                return true;
            }
        }
        
        false
    }

    async fn execute_leg1(
        &mut self,
        round: &RoundInfo,
        clob_client: &ClobClient,
        market_data: &MarketData,
    ) -> Result<()> {
        clob_client.verify_token_match(round, round.round_number)?;
        
        let price = market_data.best_ask;
        let size = 10.0;
        
        info!("Executing Leg1: BUY at {}", price);
        
        match clob_client
            .place_fok_order(round, OrderSide::Buy, price, size)
            .await
        {
            Ok(response) => {
                info!("Leg1 executed: {:?}", response);
                
                let now = Utc::now();
                self.leg1_entry = Some((price, now));
                
                let mut state = self.state.write().await;
                state.position.state = PositionState::Leg1Open;
                state.position.entry_price = Some(price);
                state.position.entry_time = Some(now);
                state.position.size = size;
                
                Ok(())
            }
            Err(e) => {
                error!("Leg1 failed: {}", e);
                self.governor.record_failure().await;
                Err(e)
            }
        }
    }

    async fn execute_hedge(
        &mut self,
        round: &RoundInfo,
        clob_client: &ClobClient,
        market_data: &MarketData,
    ) -> Result<()> {
        clob_client.verify_token_match(round, round.round_number)?;
        
        let state = self.state.read().await;
        let size = state.position.size;
        let entry_price = state.position.entry_price.unwrap_or(0.0);
        drop(state);
        
        let price = market_data.best_bid;
        
        info!("Executing hedge: SELL at {}", price);
        
        match clob_client
            .place_fok_order(round, OrderSide::Sell, price, size)
            .await
        {
            Ok(response) => {
                info!("Hedge executed: {:?}", response);
                
                let pnl = (price - entry_price) * size;
                self.governor.update_pnl(pnl).await;
                
                let mut state = self.state.write().await;
                state.position.state = PositionState::Hedged;
                
                Ok(())
            }
            Err(e) => {
                error!("Hedge failed: {}", e);
                self.execute_forced_hedge(round, clob_client, market_data).await
            }
        }
    }

    async fn execute_forced_hedge(
        &mut self,
        round: &RoundInfo,
        clob_client: &ClobClient,
        market_data: &MarketData,
    ) -> Result<()> {
        clob_client.verify_token_match(round, round.round_number)?;
        
        let state = self.state.read().await;
        let size = state.position.size;
        let entry_price = state.position.entry_price.unwrap_or(0.0);
        drop(state);
        
        let discounts = [0.99, 0.98, 0.97, 0.96];
        
        for (i, discount) in discounts.iter().enumerate() {
            let price = market_data.best_bid * discount;
            
            warn!(
                "Forced hedge attempt {}: SELL at {} ({}% discount)",
                i + 1,
                price,
                (1.0 - discount) * 100.0
            );
            
            match clob_client
                .place_fok_order(round, OrderSide::Sell, price, size)
                .await
            {
                Ok(response) => {
                    info!("Forced hedge executed: {:?}", response);
                    
                    let pnl = (price - entry_price) * size;
                    self.governor.update_pnl(pnl).await;
                    
                    let mut state = self.state.write().await;
                    state.position.state = PositionState::Hedged;
                    
                    return Ok(());
                }
                Err(e) => {
                    warn!("Forced hedge attempt {} failed: {}", i + 1, e);
                }
            }
            
            sleep(Duration::from_millis(500)).await;
        }
        
        error!("All forced hedge attempts failed!");
        self.governor.record_failure().await;
        self.governor
            .halt("All forced hedge attempts failed")
            .await;
        
        Err(BotError::OrderFailed(
            "All forced hedge attempts failed".to_string(),
        ))
    }

    async fn handle_round_end(
        &mut self,
        round: &RoundInfo,
        _clob_client: &ClobClient,
    ) -> Result<()> {
        let state = self.state.read().await;
        let position = state.position.clone();
        drop(state);
        
        self.governor.check_unhedged_settlement(&position).await?;
        
        if position.state == PositionState::Leg1Open {
            error!(
                "CRITICAL: Round {} ended with unhedged position!",
                round.round_number
            );
            self.governor
                .halt("Unhedged settlement at round end")
                .await;
        }
        
        let mut state = self.state.write().await;
        state.position.reset();
        state.current_round = None;
        
        Ok(())
    }

    pub async fn handle_round_change(&mut self, new_round: &RoundInfo) -> Result<()> {
        new_round.token_id_u256()?;
        
        let state = self.state.read().await;
        let old_round = state.current_round.clone();
        let position = state.position.clone();
        drop(state);
        
        if let Some(ref old) = old_round {
            if position.state == PositionState::Leg1Open {
                error!(
                    "Round change {} -> {} with open position! Logging unhedged settlement.",
                    old.round_number, new_round.round_number
                );
            }
        }
        
        info!(
            "Switching to round {}: token_id={}",
            new_round.round_number, new_round.token_id
        );
        
        let mut state = self.state.write().await;
        state.current_round = Some(new_round.clone());
        state.position.reset();
        state.position.round_number = new_round.round_number;
        
        self.price_history.clear();
        self.window_start = Some(Instant::now());
        self.leg1_entry = None;
        
        Ok(())
    }

    pub fn profile(&self) -> Profile {
        self.profile
    }
}
