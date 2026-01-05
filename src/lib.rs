pub mod infra;
pub mod strategy;
pub mod governor;

use chrono::{DateTime, Utc};
use ethers::types::U256;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::RwLock;

#[derive(Error, Debug)]
pub enum BotError {
    #[error("WebSocket error: {0}")]
    WebSocket(String),
    #[error("API error: {0}")]
    Api(String),
    #[error("Invalid token ID: {0}")]
    InvalidTokenId(String),
    #[error("Order execution failed: {0}")]
    OrderFailed(String),
    #[error("Round mismatch: expected {expected}, got {actual}")]
    RoundMismatch { expected: u64, actual: u64 },
    #[error("Governance halt: {0}")]
    GovernanceHalt(String),
    #[error("Parse error: {0}")]
    ParseError(String),
    #[error("Network error: {0}")]
    NetworkError(String),
}

pub type Result<T> = std::result::Result<T, BotError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Profile {
    Conservative,
    Core,
    Aggressive,
}

impl Profile {
    pub fn move_pct(&self) -> f64 {
        match self {
            Profile::Conservative => 0.0018,
            Profile::Core => 0.0015,
            Profile::Aggressive => 0.0012,
        }
    }

    pub fn sum_target(&self) -> f64 {
        match self {
            Profile::Conservative => 0.97,
            Profile::Core => 0.95,
            Profile::Aggressive => 0.93,
        }
    }

    pub fn window_min(&self) -> u64 {
        match self {
            Profile::Conservative => 1,
            Profile::Core => 2,
            Profile::Aggressive => 3,
        }
    }

    pub fn escape_seconds(&self) -> u64 {
        match self {
            Profile::Conservative => 45,
            Profile::Core => 30,
            Profile::Aggressive => 20,
        }
    }
}

impl std::str::FromStr for Profile {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self> {
        match s.to_lowercase().as_str() {
            "conservative" => Ok(Profile::Conservative),
            "core" => Ok(Profile::Core),
            "aggressive" => Ok(Profile::Aggressive),
            _ => Err(BotError::ParseError(format!("Unknown profile: {}", s))),
        }
    }
}

impl Default for Profile {
    fn default() -> Self {
        Profile::Core
    }
}

impl std::fmt::Display for Profile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Profile::Conservative => write!(f, "conservative"),
            Profile::Core => write!(f, "core"),
            Profile::Aggressive => write!(f, "aggressive"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoundInfo {
    pub round_number: u64,
    pub token_id: String,
    pub yes_token_id: String,
    pub no_token_id: String,
    pub slug: String,
    pub start_time: DateTime<Utc>,
    pub end_time: DateTime<Utc>,
}

impl RoundInfo {
    pub fn token_id_u256(&self) -> Result<U256> {
        if self.token_id.is_empty() {
            return Err(BotError::InvalidTokenId("Token ID is empty".to_string()));
        }
        U256::from_dec_str(&self.token_id)
            .map_err(|e| BotError::InvalidTokenId(format!("Invalid token ID format: {}", e)))
    }

    pub fn yes_token_id_u256(&self) -> Result<U256> {
        if self.yes_token_id.is_empty() {
            return Err(BotError::InvalidTokenId("YES Token ID is empty".to_string()));
        }
        U256::from_dec_str(&self.yes_token_id)
            .map_err(|e| BotError::InvalidTokenId(format!("Invalid YES token ID: {}", e)))
    }

    pub fn no_token_id_u256(&self) -> Result<U256> {
        if self.no_token_id.is_empty() {
            return Err(BotError::InvalidTokenId("NO Token ID is empty".to_string()));
        }
        U256::from_dec_str(&self.no_token_id)
            .map_err(|e| BotError::InvalidTokenId(format!("Invalid NO token ID: {}", e)))
    }

    pub fn is_active(&self) -> bool {
        let now = Utc::now();
        now >= self.start_time && now < self.end_time
    }

    pub fn time_remaining_secs(&self) -> i64 {
        let now = Utc::now();
        (self.end_time - now).num_seconds()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketData {
    pub best_bid: f64,
    pub best_ask: f64,
    pub last_trade_price: Option<f64>,
    pub timestamp: DateTime<Utc>,
}

impl MarketData {
    pub fn mid_price(&self) -> f64 {
        (self.best_bid + self.best_ask) / 2.0
    }

    pub fn spread(&self) -> f64 {
        self.best_ask - self.best_bid
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PositionState {
    Flat,
    Leg1Open,
    Hedged,
}

#[derive(Debug, Clone)]
pub struct Position {
    pub state: PositionState,
    pub entry_price: Option<f64>,
    pub entry_time: Option<DateTime<Utc>>,
    pub size: f64,
    pub round_number: u64,
}

impl Position {
    pub fn new() -> Self {
        Self {
            state: PositionState::Flat,
            entry_price: None,
            entry_time: None,
            size: 0.0,
            round_number: 0,
        }
    }

    pub fn reset(&mut self) {
        self.state = PositionState::Flat;
        self.entry_price = None;
        self.entry_time = None;
        self.size = 0.0;
    }
}

impl Default for Position {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone)]
pub struct BotState {
    pub current_round: Option<RoundInfo>,
    pub position: Position,
    pub daily_pnl: f64,
    pub consecutive_failures: u32,
    pub is_halted: bool,
    pub halt_reason: Option<String>,
}

impl BotState {
    pub fn new() -> Self {
        Self {
            current_round: None,
            position: Position::new(),
            daily_pnl: 0.0,
            consecutive_failures: 0,
            is_halted: false,
            halt_reason: None,
        }
    }
}

impl Default for BotState {
    fn default() -> Self {
        Self::new()
    }
}

pub type SharedState = Arc<RwLock<BotState>>;

pub fn create_shared_state() -> SharedState {
    Arc::new(RwLock::new(BotState::new()))
}
