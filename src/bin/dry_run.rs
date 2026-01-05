use chrono::Utc;
use prediction_bot::infra::{RoundWatcher, WsClient};
use prediction_bot::{MarketData, Profile, RoundInfo};
use std::collections::VecDeque;
use std::env;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::time::Duration;
use tokio::time::{sleep, Instant};
use tracing::{error, info, warn};

const MARKET_SLUG: &str = "btc-updown-15m";
const PRICE_WINDOW_SIZE: usize = 100;
const MIN_TICKS_FOR_SIGNAL: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq)]
enum DryRunState {
    WaitRound,
    WatchWindow,
    Leg1Executing,
    WaitHedge,
    ForcedHedge,
    CycleDone,
}

impl DryRunState {
    fn name(&self) -> &'static str {
        match self {
            DryRunState::WaitRound => "WaitRound",
            DryRunState::WatchWindow => "WatchWindow",
            DryRunState::Leg1Executing => "Leg1Executing",
            DryRunState::WaitHedge => "WaitHedge",
            DryRunState::ForcedHedge => "ForcedHedge",
            DryRunState::CycleDone => "CycleDone",
        }
    }
}

struct CsvRecorder {
    file: Option<File>,
    filename: String,
}

impl CsvRecorder {
    fn new() -> Self {
        let filename = format!("dry_run_{}.csv", Utc::now().format("%Y%m%d_%H%M%S"));
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&filename)
            .ok();
        
        if let Some(ref mut f) = file.as_ref() {
            let _ = writeln!(
                f.try_clone().unwrap(),
                "timestamp,round,state,yes_bid,yes_ask,no_bid,no_ask,move_pct,intent,trigger_reason"
            );
        }
        
        info!("[RECORDER] CSV file: {}", filename);
        Self { file, filename }
    }

    fn record(&mut self, round: u64, state: &str, data: &MarketData, move_pct: f64, intent: &str, trigger: &str) {
        if let Some(ref mut f) = self.file {
            let _ = writeln!(
                f,
                "{},{},{},{:.4},{:.4},{:.4},{:.4},{:.4},{},{}",
                Utc::now().format("%Y-%m-%dT%H:%M:%S%.3f"),
                round,
                state,
                data.best_bid,
                data.best_ask,
                1.0 - data.best_ask,
                1.0 - data.best_bid,
                move_pct * 100.0,
                intent,
                trigger
            );
            let _ = f.flush();
        }
    }
}

const WARMUP_SECONDS: u64 = 10;

struct DryRunEngine {
    profile: Profile,
    state: DryRunState,
    price_history: VecDeque<(chrono::DateTime<Utc>, f64)>,
    leg1_entry: Option<(f64, chrono::DateTime<Utc>)>,
    last_market_data: Option<MarketData>,
    position_size: f64,
    cycle_count: u32,
    success_count: u32,
    fail_count: u32,
    recorder: CsvRecorder,
    last_hedge_log: Option<Instant>,
    forced_hedge_triggered: bool,
    cycle_start_time: Instant,
    baseline_price: Option<f64>,
}

impl DryRunEngine {
    fn new(profile: Profile, position_size: f64) -> Self {
        Self {
            profile,
            state: DryRunState::WaitRound,
            price_history: VecDeque::with_capacity(PRICE_WINDOW_SIZE),
            leg1_entry: None,
            last_market_data: None,
            position_size,
            cycle_count: 0,
            success_count: 0,
            fail_count: 0,
            recorder: CsvRecorder::new(),
            last_hedge_log: None,
            forced_hedge_triggered: false,
            cycle_start_time: Instant::now(),
            baseline_price: None,
        }
    }

    fn is_warmed_up(&self) -> bool {
        self.cycle_start_time.elapsed().as_secs() >= WARMUP_SECONDS && self.baseline_price.is_some()
    }

    fn warmup_remaining(&self) -> u64 {
        let elapsed = self.cycle_start_time.elapsed().as_secs();
        if elapsed >= WARMUP_SECONDS { 0 } else { WARMUP_SECONDS - elapsed }
    }

    fn transition_state(&mut self, new_state: DryRunState, trigger_reason: &str) {
        let old_state = self.state;
        if old_state != new_state {
            info!("[STATE] {} → {} (trigger: {})", old_state.name(), new_state.name(), trigger_reason);
            self.state = new_state;
        }
    }

    fn reset_cycle(&mut self, round: u64) {
        let old_state = self.state;
        self.state = DryRunState::WatchWindow;
        self.price_history.clear();
        self.leg1_entry = None;
        self.forced_hedge_triggered = false;
        self.last_hedge_log = None;
        self.cycle_start_time = Instant::now();
        self.baseline_price = None;
        
        if old_state != DryRunState::WaitRound {
            info!("[STATE] {} → WatchWindow (cycle_reset)", old_state.name());
        }
        info!("[ROUND] Active round {} - state reset, warmup={}s, no residual data", round, WARMUP_SECONDS);
    }

    fn update_price(&mut self, data: &MarketData) {
        let mid = data.mid_price();
        self.price_history.push_back((data.timestamp, mid));
        while self.price_history.len() > PRICE_WINDOW_SIZE {
            self.price_history.pop_front();
        }
        self.last_market_data = Some(data.clone());
        
        if self.baseline_price.is_none() && self.cycle_start_time.elapsed().as_secs() >= WARMUP_SECONDS {
            self.baseline_price = Some(mid);
            info!("[WARMUP] Complete. Baseline price set: {:.4}", mid);
        }
    }

    fn get_last_price(&self) -> Option<&MarketData> {
        self.last_market_data.as_ref()
    }

    fn calculate_drop(&self) -> f64 {
        if self.price_history.is_empty() || !self.is_warmed_up() {
            return 0.0;
        }

        let baseline = match self.baseline_price {
            Some(b) if b > 0.0 => b,
            _ => return 0.0,
        };

        let current = self.price_history.back().map(|(_, p)| *p).unwrap_or(0.0);
        
        if current >= baseline {
            return 0.0;
        }
        
        (baseline - current) / baseline
    }

    fn check_leg1_trigger(&self, _data: &MarketData) -> bool {
        if !self.is_warmed_up() {
            return false;
        }
        if self.price_history.len() < MIN_TICKS_FOR_SIGNAL {
            return false;
        }
        let drop = self.calculate_drop();
        drop >= self.profile.move_pct()
    }

    fn check_hedge_trigger(&self, data: &MarketData) -> bool {
        if let Some((entry_price, _)) = self.leg1_entry {
            let current = data.mid_price();
            let sum_target = self.profile.sum_target();
            
            if current >= entry_price * sum_target {
                return true;
            }
            
            if current > entry_price {
                let profit_pct = (current - entry_price) / entry_price;
                if profit_pct >= 0.003 {
                    return true;
                }
            }
        }
        false
    }

    fn get_escape_elapsed(&self) -> i64 {
        if let Some((_, entry_time)) = self.leg1_entry {
            (Utc::now() - entry_time).num_seconds()
        } else {
            0
        }
    }

    fn check_forced_hedge(&self) -> bool {
        self.get_escape_elapsed() >= self.profile.escape_seconds() as i64
    }

    fn execute_leg1(&mut self, round: &RoundInfo, data: &MarketData) {
        let entry_price = data.best_ask;
        let drop = self.calculate_drop();

        self.transition_state(DryRunState::Leg1Executing, &format!("drop={:.3}%", drop * 100.0));

        info!("[TRIGGER] movePct={:.3}% threshold={:.3}%", drop * 100.0, self.profile.move_pct() * 100.0);
        info!("[TRIGGER] window={}min ticks={}", self.profile.window_min(), self.price_history.len());

        info!("[INTENT] Leg1 BUY YES");
        info!("  price={:.4}", entry_price);
        info!("  size={:.2}", self.position_size);
        info!("  order_type=FOK");
        info!("  round={}", round.round_number);
        info!("  token={}...", &round.yes_token_id[..20.min(round.yes_token_id.len())]);

        self.recorder.record(
            round.round_number,
            "Leg1Executing",
            data,
            drop,
            "BUY_YES",
            &format!("drop={:.3}%", drop * 100.0)
        );

        self.leg1_entry = Some((entry_price, Utc::now()));
        self.transition_state(DryRunState::WaitHedge, "leg1_filled");
    }

    fn execute_hedge(&mut self, round: &RoundInfo, data: &MarketData, reason: &str) {
        let exit_price = data.best_bid;
        let (entry_price, entry_time) = self.leg1_entry.unwrap();
        let elapsed = (Utc::now() - entry_time).num_seconds();
        let pnl = (exit_price - entry_price) * self.position_size / entry_price;
        let result = if pnl >= 0.0 { "WIN" } else { "LOSS" };

        info!("[INTENT] Hedge SELL YES");
        info!("  entry={:.4}", entry_price);
        info!("  exit={:.4}", exit_price);
        info!("  size={:.2}", self.position_size);
        info!("  order_type=FOK");
        info!("  duration={}s", elapsed);
        info!("  reason={}", reason);
        info!("  pnl=${:.4} ({})", pnl, result);

        self.recorder.record(
            round.round_number,
            "CycleDone",
            data,
            0.0,
            "SELL_YES",
            reason
        );

        self.transition_state(DryRunState::CycleDone, reason);
        self.cycle_count += 1;
        if pnl >= 0.0 {
            self.success_count += 1;
        } else {
            self.fail_count += 1;
        }
    }

    fn log_hedge_waiting(&mut self, data: &MarketData, round_left: i64) {
        if let Some((entry_price, _)) = self.leg1_entry {
            let should_log = self.last_hedge_log
                .map(|t| t.elapsed() >= Duration::from_secs(2))
                .unwrap_or(true);
            
            if should_log {
                let current = data.mid_price();
                let sum = data.best_bid + (1.0 - data.best_ask);
                let escape_elapsed = self.get_escape_elapsed();
                let escape_remaining = self.profile.escape_seconds() as i64 - escape_elapsed;
                
                info!("[HEDGE] waiting sum={:.4} target={:.2} price={:.4} entry={:.4}", 
                      sum, self.profile.sum_target(), current, entry_price);
                info!("[TIMER] escape_remaining={}s round_left={}s", escape_remaining, round_left);
                
                self.last_hedge_log = Some(Instant::now());
            }
        }
    }

    fn handle_round_end(&mut self, round: &RoundInfo, data: &MarketData) {
        if self.state == DryRunState::WaitHedge || self.state == DryRunState::ForcedHedge {
            warn!("[TIMER] round_left=0s → FORCED_ROUND_END");
            self.transition_state(DryRunState::ForcedHedge, "round_ended");
            self.execute_hedge(round, data, "FORCED_ROUND_END");
            self.fail_count += 1;
        }
    }

    fn print_summary(&self) {
        let win_rate = if self.cycle_count > 0 {
            (self.success_count as f64 / self.cycle_count as f64) * 100.0
        } else {
            0.0
        };

        info!("");
        info!("╔══════════════════════════════════════════════════════════╗");
        info!("║              DRY-RUN SUMMARY                              ║");
        info!("╠══════════════════════════════════════════════════════════╣");
        info!("║ Total Cycles:    {}                                       ", self.cycle_count);
        info!("║ Successful:      {}                                       ", self.success_count);
        info!("║ Failed:          {}                                       ", self.fail_count);
        info!("║ Win Rate:        {:.1}%                                   ", win_rate);
        info!("║ Profile:         {:?}                                     ", self.profile);
        info!("║ CSV:             {}                                       ", self.recorder.filename);
        info!("╚══════════════════════════════════════════════════════════╝");
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    info!("╔══════════════════════════════════════════════════════════╗");
    info!("║          DRY-RUN MODE (STEP 1 VALIDATION)                 ║");
    info!("║  Real CLOB WebSocket + Real Token IDs + Full State Machine║");
    info!("║  NO ON-CHAIN ORDERS - Logging all would-be executions     ║");
    info!("╚══════════════════════════════════════════════════════════╝");
    info!("");

    let args: Vec<String> = env::args().collect();
    let max_cycles: u32 = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(10);
    let size: f64 = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(10.0);
    let profile: Profile = args
        .get(3)
        .and_then(|s| s.parse().ok())
        .unwrap_or(Profile::Core);

    info!("Configuration:");
    info!("  Max cycles:     {}", max_cycles);
    info!("  Position size:  {} USDC", size);
    info!("  Profile:        {:?}", profile);
    info!("  Parameters:");
    info!("    move_pct:     {:.2}%", profile.move_pct() * 100.0);
    info!("    sum_target:   {:.2}", profile.sum_target());
    info!("    window_min:   {} min", profile.window_min());
    info!("    escape_sec:   {} s", profile.escape_seconds());
    info!("");

    let market_slug = env::var("POLYMARKET_MARKET_SLUG")
        .unwrap_or_else(|_| MARKET_SLUG.to_string());

    info!("Data Sources (LIVE - NO MOCK):");
    info!("  CLOB WebSocket: wss://ws-subscriptions-clob.polymarket.com/ws/market");
    info!("  Gamma API:      https://gamma-api.polymarket.com/markets?slug={}...", market_slug);
    info!("");

    let mut round_watcher = RoundWatcher::new(&market_slug);
    let (mut ws_client, mut market_rx) = WsClient::new();
    let mut engine = DryRunEngine::new(profile, size);

    info!("Fetching initial round from Gamma API...");
    let mut current_round = match round_watcher.fetch_current_round().await {
        Ok(r) => r,
        Err(e) => {
            error!("Failed to fetch round: {}", e);
            return;
        }
    };

    info!("[ROUND] new btc-15m-{} (ends in {}s)", 
          current_round.round_number, current_round.time_remaining_secs());
    info!("  YES token: {}...", &current_round.yes_token_id[..20.min(current_round.yes_token_id.len())]);
    info!("  NO  token: {}...", &current_round.no_token_id[..20.min(current_round.no_token_id.len())]);

    if let Err(e) = ws_client.start(&current_round).await {
        error!("Failed to start WebSocket: {}", e);
        return;
    }

    info!("");
    info!("═══════════════════════════════════════════════════════════════");
    info!("Starting Dry-Run loop. Waiting for signals...");
    info!("═══════════════════════════════════════════════════════════════");
    info!("");

    engine.reset_cycle(current_round.round_number);
    let mut last_status_log = Instant::now();

    loop {
        if engine.cycle_count >= max_cycles {
            info!("Reached {} cycles, stopping dry-run", max_cycles);
            break;
        }

        let remaining = current_round.time_remaining_secs();
        
        if remaining <= 5 {
            let old_round = current_round.round_number;
            
            if let Some(last_data) = engine.get_last_price() {
                engine.handle_round_end(&current_round, &last_data.clone());
            }

            info!("[ROUND] ended btc-15m-{}", old_round);
            sleep(Duration::from_secs(3)).await;

            match round_watcher.fetch_current_round().await {
                Ok(r) => {
                    current_round = r.clone();
                    info!("[ROUND] new btc-15m-{} (ends in {}s)", 
                          current_round.round_number, current_round.time_remaining_secs());
                    info!("  YES token: {}...", &current_round.yes_token_id[..20.min(current_round.yes_token_id.len())]);
                    
                    let _ = ws_client.subscribe(&current_round).await;
                    engine.reset_cycle(current_round.round_number);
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

        engine.update_price(&market_data);

        if last_status_log.elapsed() >= Duration::from_secs(5) {
            let drop = engine.calculate_drop();
            let warmup_status = if engine.is_warmed_up() {
                "READY".to_string()
            } else {
                format!("WARMUP({}s)", engine.warmup_remaining())
            };
            
            let scenario = if engine.state == DryRunState::WatchWindow {
                if drop < engine.profile.move_pct() {
                    "A:STABLE"
                } else {
                    "B:DROP"
                }
            } else if engine.state == DryRunState::WaitHedge {
                let sum = market_data.best_bid + (1.0 - market_data.best_ask);
                if sum >= engine.profile.sum_target() {
                    "B:HEDGE_OK"
                } else {
                    "C:WAIT_ESCAPE"
                }
            } else {
                "-"
            };
            
            info!(
                "[LIVE] R{} | {}s | bid={:.4} ask={:.4} | drop={:.3}% | {} | state={} | scenario={} | cycles={}/{}",
                current_round.round_number,
                remaining,
                market_data.best_bid,
                market_data.best_ask,
                drop * 100.0,
                warmup_status,
                engine.state.name(),
                scenario,
                engine.cycle_count,
                max_cycles
            );
            
            engine.recorder.record(
                current_round.round_number,
                engine.state.name(),
                &market_data,
                drop,
                "",
                ""
            );
            
            last_status_log = Instant::now();
        }

        match engine.state {
            DryRunState::WaitRound => {
                engine.transition_state(DryRunState::WatchWindow, "round_active");
            }
            DryRunState::WatchWindow => {
                if engine.check_leg1_trigger(&market_data) {
                    engine.execute_leg1(&current_round, &market_data);
                }
            }
            DryRunState::Leg1Executing => {
            }
            DryRunState::WaitHedge => {
                engine.log_hedge_waiting(&market_data, remaining);
                
                if engine.check_hedge_trigger(&market_data) {
                    let sum = market_data.best_bid + (1.0 - market_data.best_ask);
                    info!("[TRIGGER] hedge sum={:.4} >= target={:.2}", sum, engine.profile.sum_target());
                    engine.execute_hedge(&current_round, &market_data, "sum_target");
                    engine.reset_cycle(current_round.round_number);
                } else if engine.check_forced_hedge() && !engine.forced_hedge_triggered {
                    engine.forced_hedge_triggered = true;
                    let elapsed = engine.get_escape_elapsed();
                    warn!("[TIMER] escape_elapsed={}s >= {}s → FORCED_HEDGE", elapsed, engine.profile.escape_seconds());
                    engine.transition_state(DryRunState::ForcedHedge, "escape_timeout");
                    engine.execute_hedge(&current_round, &market_data, "escape_timeout");
                    engine.reset_cycle(current_round.round_number);
                }
            }
            DryRunState::ForcedHedge => {
            }
            DryRunState::CycleDone => {
                engine.reset_cycle(current_round.round_number);
            }
        }

        sleep(Duration::from_millis(10)).await;
    }

    engine.print_summary();
    
    info!("");
    info!("Dry-Run complete. Review:");
    info!("  1. [STATE] logs - state machine transitions");
    info!("  2. [TRIGGER] logs - entry/exit trigger reasons");
    info!("  3. [INTENT] logs - order details");
    info!("  4. [HEDGE]/[TIMER] logs - hedge waiting and escape");
    info!("  5. [ROUND] logs - round switches");
    info!("  6. CSV file: {}", engine.recorder.filename);
}
