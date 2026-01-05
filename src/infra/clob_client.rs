use crate::{BotError, Result, RoundInfo};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use chrono::Utc;
use ethers::signers::{LocalWallet, Signer};
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::Sha256;
use std::time::Duration;
use tracing::{debug, info, warn};

const CLOB_API_BASE: &str = "https://clob.polymarket.com";
const ORDER_ENDPOINT: &str = "/order";
const REQUEST_TIMEOUT_SECS: u64 = 10;
const MAX_RETRIES: u32 = 3;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Serialize)]
pub struct OrderRequest {
    pub token_id: String,
    pub price: String,
    pub size: String,
    pub side: String,
    pub order_type: String,
    pub expiration: String,
    pub nonce: String,
    pub signature: String,
    pub maker: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct OrderResponse {
    pub order_id: Option<String>,
    pub status: Option<String>,
    pub error: Option<String>,
    #[serde(rename = "errorMessage")]
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderSide {
    Buy,
    Sell,
}

impl OrderSide {
    pub fn as_str(&self) -> &str {
        match self {
            OrderSide::Buy => "BUY",
            OrderSide::Sell => "SELL",
        }
    }
}

pub struct ClobClient {
    client: Client,
    api_key: String,
    api_secret: String,
    passphrase: String,
    wallet: LocalWallet,
    wallet_address: String,
}

impl ClobClient {
    pub fn new(
        api_key: String,
        api_secret: String,
        passphrase: String,
        private_key: &str,
    ) -> Result<Self> {
        let wallet: LocalWallet = private_key
            .parse()
            .map_err(|e| BotError::ParseError(format!("Invalid private key: {}", e)))?;
        
        let wallet_address = format!("{:?}", wallet.address());
        
        let client = Client::builder()
            .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
            .build()
            .map_err(|e| BotError::NetworkError(format!("Failed to create client: {}", e)))?;
        
        Ok(Self {
            client,
            api_key,
            api_secret,
            passphrase,
            wallet,
            wallet_address,
        })
    }

    pub async fn place_order(
        &self,
        round: &RoundInfo,
        side: OrderSide,
        price: f64,
        size: f64,
    ) -> Result<OrderResponse> {
        round.token_id_u256()?;
        
        let token_id = match side {
            OrderSide::Buy => &round.yes_token_id,
            OrderSide::Sell => &round.yes_token_id,
        };
        
        if token_id.is_empty() {
            return Err(BotError::InvalidTokenId("Token ID is empty".to_string()));
        }
        
        info!(
            "Placing {} order: price={}, size={}, token={}",
            side.as_str(),
            price,
            size,
            token_id
        );
        
        self.execute_order(token_id, side, price, size).await
    }

    async fn execute_order(
        &self,
        token_id: &str,
        side: OrderSide,
        price: f64,
        size: f64,
    ) -> Result<OrderResponse> {
        let timestamp = Utc::now().timestamp_millis().to_string();
        let nonce = format!("{}", Utc::now().timestamp_nanos_opt().unwrap_or(0));
        
        let order_body = json!({
            "tokenID": token_id,
            "price": format!("{:.2}", price),
            "size": format!("{:.2}", size),
            "side": side.as_str(),
            "orderType": "FOK",
            "expiration": "0",
            "nonce": nonce,
            "maker": self.wallet_address,
        });
        
        let signature = self.sign_order(&order_body.to_string())?;
        
        let mut order_with_sig = order_body.as_object().unwrap().clone();
        order_with_sig.insert("signature".to_string(), json!(signature));
        
        let url = format!("{}{}", CLOB_API_BASE, ORDER_ENDPOINT);
        let auth_header = self.create_auth_header("POST", ORDER_ENDPOINT, &timestamp)?;
        
        let mut retry_count = 0;
        let mut last_error = None;
        
        while retry_count < MAX_RETRIES {
            let response = self
                .client
                .post(&url)
                .header("POLY_API_KEY", &self.api_key)
                .header("POLY_SIGNATURE", &auth_header)
                .header("POLY_TIMESTAMP", &timestamp)
                .header("POLY_PASSPHRASE", &self.passphrase)
                .header("Content-Type", "application/json")
                .json(&order_with_sig)
                .send()
                .await;
            
            match response {
                Ok(resp) => {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    
                    debug!("Order response: status={}, body={}", status, body);
                    
                    if status.is_success() {
                        let order_resp: OrderResponse = serde_json::from_str(&body)
                            .unwrap_or(OrderResponse {
                                order_id: None,
                                status: Some("unknown".to_string()),
                                error: None,
                                error_message: None,
                            });
                        
                        if order_resp.error.is_some() || order_resp.error_message.is_some() {
                            let err_msg = order_resp
                                .error_message
                                .or(order_resp.error)
                                .unwrap_or_default();
                            warn!("Order error: {}", err_msg);
                            return Err(BotError::OrderFailed(err_msg));
                        }
                        
                        return Ok(order_resp);
                    } else {
                        let discount_factor = 1.0 - (retry_count as f64 * 0.01);
                        warn!(
                            "Order failed with status {}. Retry {}/{} with discount {}",
                            status, retry_count + 1, MAX_RETRIES, discount_factor
                        );
                        last_error = Some(BotError::OrderFailed(format!(
                            "HTTP {}: {}",
                            status.as_u16(),
                            body
                        )));
                    }
                }
                Err(e) => {
                    warn!("Request error: {}. Retry {}/{}", e, retry_count + 1, MAX_RETRIES);
                    last_error = Some(BotError::NetworkError(e.to_string()));
                }
            }
            
            retry_count += 1;
            tokio::time::sleep(Duration::from_millis(500 * retry_count as u64)).await;
        }
        
        Err(last_error.unwrap_or_else(|| BotError::OrderFailed("Max retries exceeded".to_string())))
    }

    fn sign_order(&self, message: &str) -> Result<String> {
        let message_hash = ethers::utils::keccak256(message.as_bytes());
        Ok(hex::encode(message_hash))
    }

    fn create_auth_header(&self, method: &str, path: &str, timestamp: &str) -> Result<String> {
        let message = format!("{}{}{}{}", timestamp, method, path, "");
        
        let mut mac = HmacSha256::new_from_slice(self.api_secret.as_bytes())
            .map_err(|e| BotError::ParseError(format!("HMAC error: {}", e)))?;
        mac.update(message.as_bytes());
        let result = mac.finalize();
        
        Ok(BASE64.encode(result.into_bytes()))
    }

    pub async fn place_fok_order(
        &self,
        round: &RoundInfo,
        side: OrderSide,
        price: f64,
        size: f64,
    ) -> Result<OrderResponse> {
        self.place_order(round, side, price, size).await
    }

    pub fn verify_token_match(&self, round: &RoundInfo, expected_round: u64) -> Result<()> {
        if round.round_number != expected_round {
            return Err(BotError::RoundMismatch {
                expected: expected_round,
                actual: round.round_number,
            });
        }
        Ok(())
    }
}
