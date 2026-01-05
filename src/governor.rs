use crate::{BotError, Position, PositionState, Result, SharedState};
use tracing::{error, info, warn};

const DAILY_LOSS_LIMIT: f64 = 10.0;
const MAX_CONSECUTIVE_FAILURES: u32 = 3;

pub struct Governor {
    state: SharedState,
}

impl Governor {
    pub fn new(state: SharedState) -> Self {
        Self { state }
    }

    pub async fn check_gate1_daily_loss(&self) -> Result<()> {
        let state = self.state.read().await;
        
        if state.daily_pnl <= -DAILY_LOSS_LIMIT {
            error!(
                "Gate 1 HALT: Daily loss limit reached. PnL: ${:.2}",
                state.daily_pnl
            );
            return Err(BotError::GovernanceHalt(format!(
                "Daily loss limit reached: ${:.2}",
                state.daily_pnl
            )));
        }
        
        Ok(())
    }

    pub async fn check_gate2_market_quality(&self, swing: f64, move_pct: f64) -> bool {
        if swing < move_pct {
            info!(
                "Gate 2: Skipping low-volatility round. Swing: {:.4}%, Required: {:.4}%",
                swing * 100.0,
                move_pct * 100.0
            );
            return false;
        }
        true
    }

    pub async fn check_gate3_consecutive_failures(&self) -> Result<()> {
        let state = self.state.read().await;
        
        if state.consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
            error!(
                "Gate 3 HALT: {} consecutive failures. Awaiting human review.",
                state.consecutive_failures
            );
            return Err(BotError::GovernanceHalt(format!(
                "{} consecutive failures",
                state.consecutive_failures
            )));
        }
        
        Ok(())
    }

    pub async fn record_success(&self) {
        let mut state = self.state.write().await;
        state.consecutive_failures = 0;
    }

    pub async fn record_failure(&self) {
        let mut state = self.state.write().await;
        state.consecutive_failures += 1;
        warn!(
            "Failure recorded. Consecutive failures: {}",
            state.consecutive_failures
        );
    }

    pub async fn update_pnl(&self, pnl: f64) {
        let mut state = self.state.write().await;
        state.daily_pnl += pnl;
        info!("PnL updated: ${:.2}, Daily total: ${:.2}", pnl, state.daily_pnl);
    }

    pub async fn check_unhedged_settlement(&self, position: &Position) -> Result<()> {
        if position.state == PositionState::Leg1Open {
            error!("CRITICAL: Unhedged settlement detected!");
            return Err(BotError::GovernanceHalt(
                "Unhedged settlement - single-sided settlement is SYSTEM FAIL".to_string(),
            ));
        }
        Ok(())
    }

    pub async fn halt(&self, reason: &str) {
        let mut state = self.state.write().await;
        state.is_halted = true;
        state.halt_reason = Some(reason.to_string());
        error!("BOT HALTED: {}", reason);
    }

    pub async fn is_halted(&self) -> bool {
        self.state.read().await.is_halted
    }

    pub async fn run_all_checks(&self) -> Result<()> {
        self.check_gate1_daily_loss().await?;
        self.check_gate3_consecutive_failures().await?;
        Ok(())
    }
}
