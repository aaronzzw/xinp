use chrono::{Local, Utc};
use crossterm::{
    event::{self, DisableMouseCapture, EnableMouseCapture, Event, KeyCode, KeyEventKind},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use prediction_bot::infra::{RoundWatcher, WsClient};
use prediction_bot::{MarketData, Profile, RoundInfo};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, List, ListItem, Paragraph},
    Frame, Terminal,
};
use std::env;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, Mutex};

const MARKET_SLUG: &str = "btc-updown-15m";

#[derive(Clone)]
struct ConfigStatus {
    api_key: bool,
    api_secret: bool,
    passphrase: bool,
    wallet_key: bool,
}

impl ConfigStatus {
    fn check() -> Self {
        Self {
            api_key: std::env::var("POLYMARKET_API_KEY").map(|v| !v.is_empty()).unwrap_or(false),
            api_secret: std::env::var("POLYMARKET_API_SECRET").map(|v| !v.is_empty()).unwrap_or(false),
            passphrase: std::env::var("POLYMARKET_PASSPHRASE").map(|v| !v.is_empty()).unwrap_or(false),
            wallet_key: std::env::var("WALLET_PRIVATE_KEY").map(|v| !v.is_empty()).unwrap_or(false),
        }
    }

    fn all_configured(&self) -> bool {
        self.api_key && self.api_secret && self.passphrase && self.wallet_key
    }
}

#[derive(Clone)]
struct HedgeState {
    current_round: u32,
    bet_size: f64,
    total_pnl: f64,
    streak_direction: String,
    streak_count: u32,
    target_direction: String,
    price_range: (f64, f64),
    has_order: bool,
    state: String,
}

impl Default for HedgeState {
    fn default() -> Self {
        Self {
            current_round: 0,
            bet_size: 10.0,
            total_pnl: 0.0,
            streak_direction: "---".to_string(),
            streak_count: 0,
            target_direction: "UP".to_string(),
            price_range: (0.0, 0.0),
            has_order: false,
            state: "FLAT".to_string(),
        }
    }
}

#[derive(Clone)]
struct OrderInfo {
    time: String,
    direction: String,
    size: f64,
    price: f64,
    tx_hash: String,
}

#[derive(Clone)]
struct HistoryEntry {
    time: String,
    result: String,
}

struct AppState {
    round: Option<RoundInfo>,
    market_data: Option<MarketData>,
    hedge_state: HedgeState,
    active_orders: Vec<OrderInfo>,
    history: Vec<HistoryEntry>,
    logs: Vec<String>,
    dry_run: bool,
    connected: bool,
    command_input: String,
    profile: Profile,
    running: bool,
    config: ConfigStatus,
}

impl AppState {
    fn new() -> Self {
        Self {
            round: None,
            market_data: None,
            hedge_state: HedgeState::default(),
            active_orders: Vec::new(),
            history: Vec::new(),
            logs: Vec::new(),
            dry_run: true,
            connected: false,
            command_input: String::new(),
            profile: Profile::Core,
            running: false,
            config: ConfigStatus::check(),
        }
    }

    fn add_log(&mut self, msg: String) {
        let now = Local::now().format("%H:%M:%S").to_string();
        self.logs.push(format!("{} {}", now, msg));
        if self.logs.len() > 100 {
            self.logs.remove(0);
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, EnableMouseCapture)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let state = Arc::new(Mutex::new(AppState::new()));
    let state_clone = state.clone();

    let (ws_tx, mut ws_rx) = mpsc::channel::<MarketData>(100);
    let (round_tx, mut round_rx) = mpsc::channel::<RoundInfo>(10);

    tokio::spawn(async move {
        let mut round_watcher = RoundWatcher::new(MARKET_SLUG);
        
        loop {
            match round_watcher.fetch_current_round().await {
                Ok(round) => {
                    let _ = round_tx.send(round.clone()).await;
                    
                    let (mut ws_client, mut market_rx) = WsClient::new();
                    if ws_client.start(&round).await.is_ok() {
                        while let Ok(data) = market_rx.recv().await {
                            if ws_tx.send(data).await.is_err() {
                                break;
                            }
                        }
                    }
                    ws_client.shutdown().await;
                }
                Err(_) => {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    });

    tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(round) = round_rx.recv() => {
                    let mut s = state_clone.lock().await;
                    s.round = Some(round.clone());
                    s.connected = true;
                    s.hedge_state.current_round = round.round_number as u32;
                    s.add_log(format!("Round {} started", round.round_number));
                }
                Some(data) = ws_rx.recv() => {
                    let mut s = state_clone.lock().await;
                    s.market_data = Some(data.clone());
                    s.hedge_state.price_range = (data.best_bid, data.best_ask);
                }
            }
        }
    });

    let res = run_app(&mut terminal, state).await;

    disable_raw_mode()?;
    execute!(
        terminal.backend_mut(),
        LeaveAlternateScreen,
        DisableMouseCapture
    )?;
    terminal.show_cursor()?;

    if let Err(err) = res {
        println!("Error: {:?}", err);
    }

    Ok(())
}

async fn run_app<B: ratatui::backend::Backend>(
    terminal: &mut Terminal<B>,
    state: Arc<Mutex<AppState>>,
) -> io::Result<()> {
    let tick_rate = Duration::from_millis(100);
    let mut last_tick = Instant::now();

    loop {
        {
            let s = state.lock().await;
            terminal.draw(|f| ui(f, &s))?;
        }

        let timeout = tick_rate
            .checked_sub(last_tick.elapsed())
            .unwrap_or_else(|| Duration::from_secs(0));

        if crossterm::event::poll(timeout)? {
            if let Event::Key(key) = event::read()? {
                if key.kind == KeyEventKind::Press {
                    let mut s = state.lock().await;
                    match key.code {
                        KeyCode::Char('q') => return Ok(()),
                        KeyCode::Char('d') => {
                            s.dry_run = !s.dry_run;
                            let mode = if s.dry_run { "ON" } else { "OFF" };
                            s.add_log(format!("Dry-run: {}", mode));
                        }
                        KeyCode::Char('s') => {
                            s.running = !s.running;
                            let status = if s.running { "STARTED" } else { "STOPPED" };
                            s.add_log(format!("Bot: {}", status));
                        }
                        KeyCode::Char('1') => {
                            s.profile = Profile::Conservative;
                            s.add_log("Profile: CONSERVATIVE".to_string());
                        }
                        KeyCode::Char('2') => {
                            s.profile = Profile::Core;
                            s.add_log("Profile: CORE".to_string());
                        }
                        KeyCode::Char('3') => {
                            s.profile = Profile::Aggressive;
                            s.add_log("Profile: AGGRESSIVE".to_string());
                        }
                        KeyCode::Char('+') | KeyCode::Char('=') => {
                            s.hedge_state.bet_size += 1.0;
                            let size = s.hedge_state.bet_size;
                            s.add_log(format!("Bet size: {} USDC", size));
                        }
                        KeyCode::Char('-') => {
                            if s.hedge_state.bet_size > 1.0 {
                                s.hedge_state.bet_size -= 1.0;
                            }
                            let size = s.hedge_state.bet_size;
                            s.add_log(format!("Bet size: {} USDC", size));
                        }
                        _ => {}
                    }
                }
            }
        }

        if last_tick.elapsed() >= tick_rate {
            last_tick = Instant::now();
        }
    }
}

fn ui(f: &mut Frame, state: &AppState) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(10),
            Constraint::Length(8),
            Constraint::Length(5),
            Constraint::Length(8),
            Constraint::Min(12),
            Constraint::Length(3),
        ])
        .split(f.area());

    let top_chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(chunks[0]);

    render_market_info(f, top_chunks[0], state);
    render_hedge_status(f, top_chunks[1], state);

    let mid_chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(chunks[1]);

    render_active_orders(f, mid_chunks[0], state);
    render_history(f, mid_chunks[1], state);

    render_config_status(f, chunks[2], state);
    render_status(f, chunks[3], state);
    render_logs(f, chunks[4], state);
    render_command_bar(f, chunks[5], state);
}

fn render_market_info(f: &mut Frame, area: Rect, state: &AppState) {
    let block = Block::default()
        .title(" 市场信息 ")
        .borders(Borders::ALL)
        .style(Style::default().fg(Color::Cyan));

    let (market_name, status, up_pct, down_pct, remaining, current_time) = if let Some(ref round) = state.round {
        let remaining_secs = round.time_remaining_secs();
        let mins = remaining_secs / 60;
        let secs = remaining_secs % 60;
        
        let (up, down) = if let Some(ref data) = state.market_data {
            (format!("{:.2}%", data.best_bid * 100.0), format!("{:.2}%", (1.0 - data.best_ask) * 100.0))
        } else {
            ("--".to_string(), "--".to_string())
        };
        
        (
            format!("btc-updown-15m-{}", round.end_time.timestamp()),
            "进行中".to_string(),
            up,
            down,
            format!("剩余 {:02}:{:02}", mins, secs),
            Local::now().format("%d/%m/%Y, %H:%M:%S").to_string(),
        )
    } else {
        (
            "等待连接...".to_string(),
            "未连接".to_string(),
            "--".to_string(),
            "--".to_string(),
            "--:--".to_string(),
            Local::now().format("%d/%m/%Y, %H:%M:%S").to_string(),
        )
    };

    let dry_run_status = if state.dry_run { "DRY_RUN ON" } else { "DRY_RUN OFF" };
    let conn_status = if state.connected { "connected" } else { "disconnected" };

    let text = vec![
        Line::from(vec![
            Span::styled("当前市场: ", Style::default().fg(Color::Gray)),
            Span::styled(&market_name, Style::default().fg(Color::White)),
        ]),
        Line::from(vec![
            Span::styled("状态: ", Style::default().fg(Color::Gray)),
            Span::styled(&status, Style::default().fg(Color::Green)),
        ]),
        Line::from(vec![
            Span::styled("代币:", Style::default().fg(Color::Gray)),
        ]),
        Line::from(vec![
            Span::styled("  Up: ", Style::default().fg(Color::Gray)),
            Span::styled(&up_pct, Style::default().fg(Color::Green)),
        ]),
        Line::from(vec![
            Span::styled("  Down: ", Style::default().fg(Color::Gray)),
            Span::styled(&down_pct, Style::default().fg(Color::Red)),
        ]),
        Line::from(vec![
            Span::styled("窗口: ", Style::default().fg(Color::Gray)),
            Span::styled(&remaining, Style::default().fg(Color::Yellow)),
        ]),
        Line::from(vec![
            Span::styled("时间: ", Style::default().fg(Color::Gray)),
            Span::styled(&current_time, Style::default().fg(Color::White)),
        ]),
        Line::from(vec![
            Span::styled("连接: ", Style::default().fg(Color::Gray)),
            Span::styled(conn_status, Style::default().fg(if state.connected { Color::Green } else { Color::Red })),
            Span::styled(" | ", Style::default().fg(Color::Gray)),
            Span::styled(dry_run_status, Style::default().fg(if state.dry_run { Color::Yellow } else { Color::Red })),
        ]),
    ];

    let paragraph = Paragraph::new(text).block(block);
    f.render_widget(paragraph, area);
}

fn render_hedge_status(f: &mut Frame, area: Rect, state: &AppState) {
    let block = Block::default()
        .title(" 对冲状态 ")
        .borders(Borders::ALL)
        .style(Style::default().fg(Color::Cyan));

    let hs = &state.hedge_state;
    let profile_name = match state.profile {
        Profile::Conservative => "CONSERVATIVE",
        Profile::Core => "CORE",
        Profile::Aggressive => "AGGRESSIVE",
    };

    let text = vec![
        Line::from(vec![
            Span::styled("当前轮次: ", Style::default().fg(Color::Gray)),
            Span::styled(format!("{}", hs.current_round), Style::default().fg(Color::White)),
        ]),
        Line::from(vec![
            Span::styled("下注金额: ", Style::default().fg(Color::Gray)),
            Span::styled(format!("{:.2} USDC", hs.bet_size), Style::default().fg(Color::Yellow)),
        ]),
        Line::from(vec![
            Span::styled("总盈亏: ", Style::default().fg(Color::Gray)),
            Span::styled(
                format!("{:+.2} USDC", hs.total_pnl),
                Style::default().fg(if hs.total_pnl >= 0.0 { Color::Green } else { Color::Red }),
            ),
        ]),
        Line::from(vec![
            Span::styled("策略: ", Style::default().fg(Color::Gray)),
            Span::styled(profile_name, Style::default().fg(Color::Magenta)),
        ]),
        Line::from(vec![
            Span::styled("状态: ", Style::default().fg(Color::Gray)),
            Span::styled(&hs.state, Style::default().fg(Color::Cyan)),
        ]),
        Line::from(vec![
            Span::styled("价格区间: ", Style::default().fg(Color::Gray)),
            Span::styled(
                format!("{:.3} - {:.3}", hs.price_range.0, hs.price_range.1),
                Style::default().fg(Color::White),
            ),
        ]),
        Line::from(vec![
            Span::styled("运行中: ", Style::default().fg(Color::Gray)),
            Span::styled(
                if state.running { "是" } else { "否" },
                Style::default().fg(if state.running { Color::Green } else { Color::Gray }),
            ),
        ]),
    ];

    let paragraph = Paragraph::new(text).block(block);
    f.render_widget(paragraph, area);
}

fn render_active_orders(f: &mut Frame, area: Rect, state: &AppState) {
    let block = Block::default()
        .title(" 活跃订单 ")
        .borders(Borders::ALL)
        .style(Style::default().fg(Color::Cyan));

    let items: Vec<ListItem> = if state.active_orders.is_empty() {
        vec![ListItem::new(Span::styled(
            "暂无活跃订单",
            Style::default().fg(Color::DarkGray),
        ))]
    } else {
        state
            .active_orders
            .iter()
            .map(|o| {
                ListItem::new(Line::from(vec![
                    Span::styled(&o.time, Style::default().fg(Color::Gray)),
                    Span::raw(" "),
                    Span::styled(&o.direction, Style::default().fg(if o.direction == "UP" { Color::Green } else { Color::Red })),
                    Span::raw(" "),
                    Span::styled(format!("{:.2}", o.size), Style::default().fg(Color::White)),
                    Span::raw(" @ "),
                    Span::styled(format!("{:.4}", o.price), Style::default().fg(Color::Yellow)),
                ]))
            })
            .collect()
    };

    let list = List::new(items).block(block);
    f.render_widget(list, area);
}

fn render_history(f: &mut Frame, area: Rect, _state: &AppState) {
    let block = Block::default()
        .title(" 历史结果（最近8个）")
        .borders(Borders::ALL)
        .style(Style::default().fg(Color::Cyan));

    let sample_history = vec![
        ("14:15:00", "DOWN"),
        ("14:00:00", "UP"),
        ("13:45:00", "UP"),
        ("13:30:00", "DOWN"),
        ("13:15:00", "UP"),
        ("13:00:00", "UP"),
        ("12:45:00", "DOWN"),
        ("12:30:00", "UP"),
    ];

    let items: Vec<ListItem> = sample_history
        .iter()
        .map(|(time, result)| {
            ListItem::new(Line::from(vec![
                Span::styled(*time, Style::default().fg(Color::Gray)),
                Span::raw(" "),
                Span::styled(
                    *result,
                    Style::default().fg(if *result == "UP" { Color::Green } else { Color::Red }),
                ),
            ]))
        })
        .collect();

    let list = List::new(items).block(block);
    f.render_widget(list, area);
}

fn render_config_status(f: &mut Frame, area: Rect, state: &AppState) {
    let block = Block::default()
        .title(" API 配置 ")
        .borders(Borders::ALL)
        .style(Style::default().fg(Color::Cyan));

    let cfg = &state.config;
    let status_icon = |configured: bool| -> (String, Color) {
        if configured {
            ("OK".to_string(), Color::Green)
        } else {
            ("未配置".to_string(), Color::Red)
        }
    };

    let (api_status, api_color) = status_icon(cfg.api_key);
    let (secret_status, secret_color) = status_icon(cfg.api_secret);
    let (pass_status, pass_color) = status_icon(cfg.passphrase);
    let (wallet_status, wallet_color) = status_icon(cfg.wallet_key);

    let overall = if cfg.all_configured() {
        ("全部就绪", Color::Green)
    } else {
        ("部分缺失", Color::Yellow)
    };

    let text = vec![
        Line::from(vec![
            Span::styled("总体状态: ", Style::default().fg(Color::Gray)),
            Span::styled(overall.0, Style::default().fg(overall.1).add_modifier(Modifier::BOLD)),
        ]),
        Line::from(vec![
            Span::styled("POLYMARKET_API_KEY: ", Style::default().fg(Color::Gray)),
            Span::styled(&api_status, Style::default().fg(api_color)),
            Span::styled("  |  POLYMARKET_API_SECRET: ", Style::default().fg(Color::Gray)),
            Span::styled(&secret_status, Style::default().fg(secret_color)),
        ]),
        Line::from(vec![
            Span::styled("POLYMARKET_PASSPHRASE: ", Style::default().fg(Color::Gray)),
            Span::styled(&pass_status, Style::default().fg(pass_color)),
            Span::styled("  |  WALLET_PRIVATE_KEY: ", Style::default().fg(Color::Gray)),
            Span::styled(&wallet_status, Style::default().fg(wallet_color)),
        ]),
    ];

    let paragraph = Paragraph::new(text).block(block);
    f.render_widget(paragraph, area);
}

fn render_status(f: &mut Frame, area: Rect, state: &AppState) {
    let block = Block::default()
        .title(" 状态 ")
        .borders(Borders::ALL)
        .style(Style::default().fg(Color::Cyan));

    let running_status = if state.running { "运行中" } else { "已停止" };
    let account_status = if state.connected { "ready" } else { "未连接" };

    let mut lines: Vec<Line> = vec![
        Line::from(vec![
            Span::styled(running_status, Style::default().fg(if state.running { Color::Green } else { Color::Yellow })),
            Span::styled(" | 账户: ", Style::default().fg(Color::Gray)),
            Span::styled(account_status, Style::default().fg(Color::Green)),
        ]),
        Line::from(Span::styled("最近订单:", Style::default().fg(Color::Gray))),
    ];

    let log_start = if state.logs.len() > 4 { state.logs.len() - 4 } else { 0 };
    for log in state.logs.iter().skip(log_start).take(4) {
        lines.push(Line::from(Span::styled(log, Style::default().fg(Color::White))));
    }

    let paragraph = Paragraph::new(lines).block(block);
    f.render_widget(paragraph, area);
}

fn render_logs(f: &mut Frame, area: Rect, state: &AppState) {
    let block = Block::default()
        .title(" 实时日志 (最近20条) ")
        .borders(Borders::ALL)
        .style(Style::default().fg(Color::Cyan));

    let available_height = area.height.saturating_sub(2) as usize;
    let show_count = available_height.min(20);
    
    let log_start = if state.logs.len() > show_count { state.logs.len() - show_count } else { 0 };
    let lines: Vec<Line> = state.logs.iter()
        .skip(log_start)
        .map(|log| Line::from(Span::styled(log, Style::default().fg(Color::White))))
        .collect();

    let paragraph = Paragraph::new(lines).block(block);
    f.render_widget(paragraph, area);
}

fn render_command_bar(f: &mut Frame, area: Rect, _state: &AppState) {
    let block = Block::default()
        .borders(Borders::ALL)
        .style(Style::default().fg(Color::DarkGray));

    let help_text = Line::from(vec![
        Span::styled("[Q]", Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Span::styled(" 退出 ", Style::default().fg(Color::Gray)),
        Span::styled("[S]", Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Span::styled(" 启动/停止 ", Style::default().fg(Color::Gray)),
        Span::styled("[D]", Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Span::styled(" DryRun ", Style::default().fg(Color::Gray)),
        Span::styled("[1/2/3]", Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Span::styled(" 策略 ", Style::default().fg(Color::Gray)),
        Span::styled("[+/-]", Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Span::styled(" 下注额 ", Style::default().fg(Color::Gray)),
    ]);

    let paragraph = Paragraph::new(help_text).block(block);
    f.render_widget(paragraph, area);
}
