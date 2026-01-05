use prediction_bot::{create_shared_state, Profile};
use tracing::info;
use tracing_subscriber;

fn main() {
    tracing_subscriber::fmt::init();
    
    info!("Prediction Bot v0.1.0");
    info!("Use 'cargo run --bin mainnet [ROUNDS] [PROFILE]' for live trading");
    info!("Use 'cargo run --bin dry-run' for simulation");
    info!("");
    info!("Available profiles: conservative, core, aggressive");
    info!("Default profile: core");
}
