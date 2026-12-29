use super::limit_base::limit_base_config;
use crate::gas::{FallbackGasFeeEstimator, BLOB_GAS_PER_BLOB};
use crate::provider::layer_extensions::RpcLoggingLayer;
use crate::relayer::Relayer;
use crate::wallet::{
    AwsKmsWalletManager, CompositeWalletManager, FireblocksWalletManager, ImportKeyResult,
    MnemonicWalletManager, Pkcs11WalletManager, PrivateKeyWalletManager, PrivyWalletManager,
    TurnkeyWalletManager, WalletError, WalletManagerTrait,
};
use crate::yaml::{
    AwsKmsSigningProviderConfig, FireblocksSigningProviderConfig, Pkcs11SigningProviderConfig,
    TurnkeySigningProviderConfig,
};
use crate::{
    gas::{
        BaseGasFeeEstimator, BlobGasEstimatorResult, BlobGasPriceResult, GasEstimatorError,
        GasEstimatorResult, GasLimit,
    },
    network::ChainId,
    shared::common_types::{EvmAddress, WalletOrProviderError},
    transaction::types::{TransactionHash, TransactionNonce},
    NetworkSetupConfig,
};
use alloy::consensus::{SignableTransaction, TxEnvelope};
use alloy::network::{AnyNetwork, AnyTransactionReceipt};
use alloy::rpc::client::RpcClient;
use alloy::rpc::types::serde_helpers::WithOtherFields;
use alloy::{
    consensus::TypedTransaction,
    dyn_abi::eip712::TypedData,
    eips::{eip1559::BaseFeeParams, BlockId, BlockNumberOrTag},
    network::Ethereum,
    network::TransactionBuilderError,
    primitives::Signature,
    providers::{Provider, ProviderBuilder},
    rpc::types::TransactionRequest,
    signers::local::LocalSignerError,
    transports::{
        http::{reqwest::Error as ReqwestError, Client, Http},
        layers::RetryBackoffLayer,
        RpcError, TransportErrorKind,
    },
};
use alloy_eips::eip2718::Encodable2718;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use rand::{thread_rng, Rng};
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION};
use reqwest::Url;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::{info, warn};

pub type RelayerProvider = Box<dyn Provider<AnyNetwork> + Send + Sync>;

// ArbGasInfo.getPricesInWei quotes one compressed byte and a reference
// transaction of 140 such bytes. They are two views of the same price.
fn elysium_posting_gas(
    prices: &str,
    base_fee: Option<u64>,
    transaction: &TypedTransaction,
) -> Option<u64> {
    let words = prices.strip_prefix("0x")?;
    if words.len() != 384 || !words.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let word = |index: usize| u128::from_str_radix(&words[index * 64..(index + 1) * 64], 16).ok();
    let per_byte = word(1)?;
    if word(0)? != per_byte.checked_mul(140)? {
        return None;
    }
    if per_byte == 0 {
        return Some(0);
    }
    let base = u128::from(base_fee.filter(|fee| *fee > 0)?);
    if word(5)? != base {
        return None;
    }
    // The signing payload includes access lists and 7702 authorizations.
    // Allow 96 bytes for r/s, parity, nonce/gas and RLP length growth,
    // then use Nitro arbcompress.compressedBufferSizeFor as an upper bound.
    let size = transaction.payload_len_for_signature() as u128 + 96;
    let bytes = size + (size >> 10) * 8 + 64;
    u64::try_from(per_byte.checked_mul(bytes)?.div_ceil(base)).ok()
}

fn gas_estimation_request(
    chain_id: &ChainId,
    transaction: &TypedTransaction,
    from: &EvmAddress,
) -> (TransactionRequest, Option<u64>) {
    let mut request: TransactionRequest = transaction.clone().into();
    request.from = Some(from.into_address());
    // Monad checks explicit gas against the payer's balance before estimating.
    // Let it find an affordable estimate and enforce the original ceiling separately.
    let ceiling = if chain_id.u64() == 143 { request.gas.take() } else { None };
    (request, ceiling)
}

pub fn is_limit_base_relayer(relayer: &Relayer) -> bool {
    relayer.chain_id.u64() == 8453 && relayer.wallet_index == 0 && !relayer.is_private_key
}

pub fn is_limit_base_address(chain_id: &ChainId, address: &EvmAddress) -> bool {
    // Invalid configuration cannot expose a restricted address through a public route.
    chain_id.u64() == 8453
        && limit_base_config().map_or(true, |config| config.matches(chain_id, address))
}

#[cfg(test)]
mod gateway_selection_tests {
    use super::is_limit_base_relayer;
    use crate::provider::limit_base::PRODUCTION_WALLET;
    use crate::{
        network::ChainId,
        relayer::{Relayer, RelayerId},
        shared::common_types::EvmAddress,
    };

    #[test]
    fn selects_only_fixed_base_normal_wallet_zero() {
        let address: EvmAddress = PRODUCTION_WALLET.parse().unwrap();
        let mut relayer = Relayer {
            id: RelayerId::new(),
            name: "fixed".to_string(),
            chain_id: ChainId::new(8453),
            cloned_from_chain_id: None,
            address,
            wallet_index: 0,
            max_gas_price: None,
            paused: false,
            eip_1559_enabled: true,
            created_at: chrono::Utc::now(),
            is_private_key: false,
        };
        assert!(is_limit_base_relayer(&relayer));
        relayer.is_private_key = true;
        assert!(!is_limit_base_relayer(&relayer));
        relayer.wallet_index = -1;
        assert!(!is_limit_base_relayer(&relayer));
        relayer.is_private_key = false;
        relayer.wallet_index = 1;
        assert!(!is_limit_base_relayer(&relayer));
        relayer.wallet_index = 0;
        relayer.chain_id = ChainId::new(1);
        assert!(!is_limit_base_relayer(&relayer));
    }
}

#[derive(Clone)]
pub struct EvmProvider {
    rpc_clients: Vec<Arc<RelayerProvider>>,
    wallet_manager: Arc<dyn WalletManagerTrait>,
    gas_estimator: Arc<dyn BaseGasFeeEstimator + Send + Sync>,
    pub chain_id: ChainId,
    pub name: String,
    pub provider_urls: Vec<String>,
    /// this is in milliseconds (min 250ms)
    pub blocks_every: u64,
    pub confirmations: u64,
    /// Whether this provider type supports cloning (for clone prevention logic)
    can_clone: bool,
    isolated_limit_base: bool,
}

async fn calculate_block_time_difference(
    provider: &RelayerProvider,
) -> Result<u64, RpcError<TransportErrorKind>> {
    let latest_block_number = provider.get_block_number().await?;

    // Ensure there's no underflow if not enough blocks to check set to 250ms (max limit)
    if latest_block_number <= 13 {
        info!("Not enough blocks to calculate block time difference, setting to 250ms");
        return Ok(250);
    }

    let latest = provider
        .get_block(BlockId::Number(BlockNumberOrTag::Number(latest_block_number - 12)))
        .await?;
    let earliest = provider
        .get_block(BlockId::Number(BlockNumberOrTag::Number(latest_block_number - 13)))
        .await?;

    let latest = latest.ok_or(RpcError::Transport(TransportErrorKind::Custom(
        "Latest block none".to_string().into(),
    )))?;
    let earliest = earliest.ok_or(RpcError::Transport(TransportErrorKind::Custom(
        "Earliest block none".to_string().into(),
    )))?;

    let block_time_seconds = latest.header.timestamp - earliest.header.timestamp;
    let block_time_ms = block_time_seconds * 1000;

    let limited_block_time_ms = std::cmp::max(block_time_ms, 250);

    info!(
        "Calculated block time: {}s ({}ms), limited to {}ms",
        block_time_seconds, block_time_ms, limited_block_time_ms
    );

    Ok(limited_block_time_ms)
}

#[derive(Error, Debug)]
pub enum RetryClientError {
    #[error("http provider can't be created for {0}: {1}")]
    HttpProviderCantBeCreated(String, String),

    #[error("Could not build client: {0}")]
    CouldNotBuildClient(#[from] ReqwestError),

    #[error("Fixed Base RPC gateway configuration is unavailable")]
    GatewayConfiguration,
}

pub async fn create_retry_client(rpc_url: &str) -> Result<Arc<RelayerProvider>, RetryClientError> {
    let rpc_url = Url::parse(rpc_url).map_err(|e| {
        RetryClientError::HttpProviderCantBeCreated(rpc_url.to_string(), e.to_string())
    })?;

    let client_with_auth = Client::builder().timeout(Duration::from_secs(15)).build()?;

    let logging_layer = RpcLoggingLayer::new(rpc_url.to_string());
    let http = Http::with_client(client_with_auth, rpc_url);
    let retry_layer = RetryBackoffLayer::new(5000, 1000, 660);
    let rpc_client =
        RpcClient::builder().layer(retry_layer).layer(logging_layer).transport(http, false);
    let provider =
        ProviderBuilder::new().network::<AnyNetwork>().connect_client(rpc_client.clone());

    Ok(Arc::new(Box::new(provider)))
}

fn create_limit_base_gateway_client(url: Url) -> Result<Arc<RelayerProvider>, RetryClientError> {
    let username = std::env::var("RRELAYER_AUTH_USERNAME")
        .map_err(|_| RetryClientError::GatewayConfiguration)?;
    let password = std::env::var("RRELAYER_AUTH_PASSWORD")
        .map_err(|_| RetryClientError::GatewayConfiguration)?;
    if username.is_empty() || password.is_empty() {
        return Err(RetryClientError::GatewayConfiguration);
    }
    let auth = format!("Basic {}", BASE64.encode(format!("{username}:{password}")));
    let mut headers = HeaderMap::new();
    let mut authorization =
        HeaderValue::from_str(&auth).map_err(|_| RetryClientError::GatewayConfiguration)?;
    authorization.set_sensitive(true);
    headers.insert(AUTHORIZATION, authorization);
    let client = Client::builder()
        .default_headers(headers)
        .redirect(alloy::transports::http::reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15))
        .build()?;
    let http = Http::with_client(client, url);
    // This lane has one physical attempt per call. The gateway owns budget and
    // the queue applies its own bounded cooldown without changing ordinary RPC.
    let rpc_client = RpcClient::builder().transport(http, false);
    let provider = ProviderBuilder::new().network::<AnyNetwork>().connect_client(rpc_client);
    Ok(Arc::new(Box::new(provider)))
}

#[derive(Error, Debug)]
#[allow(clippy::enum_variant_names)]
pub enum SendTransactionError {
    #[error("Wallet error: {0}")]
    WalletError(#[from] LocalSignerError),

    #[error("Transaction builder error: {0}")]
    TransactionBuilderError(#[from] TransactionBuilderError<Ethereum>),

    #[error("Provider error: {0}")]
    RpcError(#[from] RpcError<TransportErrorKind>),

    #[error("Internal error: {0}")]
    InternalError(String),
}

#[derive(Error, Debug)]
pub enum EvmProviderNewError {
    #[error("http provider cant be created for {0}: {1}")]
    HttpProviderCantBeCreated(String, String),

    #[error("wallet manager error: {0}")]
    WalletManagerError(#[from] WalletError),

    #[error("{0}")]
    ProviderError(RpcError<TransportErrorKind>),
}

impl EvmProvider {
    pub async fn new_with_mnemonic(
        network_setup_config: &NetworkSetupConfig,
        mnemonic: &str,
        gas_estimator: Arc<dyn BaseGasFeeEstimator + Send + Sync>,
    ) -> Result<Self, EvmProviderNewError> {
        let wallet_manager = Arc::new(MnemonicWalletManager::new(mnemonic));
        Self::new_internal(network_setup_config, wallet_manager, gas_estimator, true).await
    }

    pub async fn new_with_privy(
        network_setup_config: &NetworkSetupConfig,
        app_id: String,
        app_secret: String,
        gas_estimator: Arc<dyn BaseGasFeeEstimator + Send + Sync>,
    ) -> Result<Self, EvmProviderNewError> {
        let privy_manager = PrivyWalletManager::new(app_id, app_secret).await?;
        let wallet_manager = Arc::new(privy_manager);
        Self::new_internal(network_setup_config, wallet_manager, gas_estimator, true).await
    }

    pub async fn new_with_aws_kms(
        network_setup_config: &NetworkSetupConfig,
        aws_kms_config: AwsKmsSigningProviderConfig,
        gas_estimator: Arc<dyn BaseGasFeeEstimator + Send + Sync>,
    ) -> Result<Self, EvmProviderNewError> {
        let wallet_manager = Arc::new(AwsKmsWalletManager::new(aws_kms_config));
        Self::new_internal(network_setup_config, wallet_manager, gas_estimator, true).await
    }

    pub async fn new_with_turnkey(
        network_setup_config: &NetworkSetupConfig,
        turnkey_config: TurnkeySigningProviderConfig,
        gas_estimator: Arc<dyn BaseGasFeeEstimator + Send + Sync>,
    ) -> Result<Self, EvmProviderNewError> {
        let turnkey_manager = TurnkeyWalletManager::new(turnkey_config).await?;
        let wallet_manager = Arc::new(turnkey_manager);
        Self::new_internal(network_setup_config, wallet_manager, gas_estimator, true).await
    }

    pub async fn new_with_private_keys(
        network_setup_config: &NetworkSetupConfig,
        private_keys: Vec<String>,
        gas_estimator: Arc<dyn BaseGasFeeEstimator + Send + Sync>,
    ) -> Result<Self, EvmProviderNewError> {
        let wallet_manager = Arc::new(PrivateKeyWalletManager::new(private_keys));
        Self::new_internal(network_setup_config, wallet_manager, gas_estimator, false).await
    }

    pub async fn new_with_pkcs11(
        network_setup_config: &NetworkSetupConfig,
        pkcs11_config: Pkcs11SigningProviderConfig,
        gas_estimator: Arc<dyn BaseGasFeeEstimator + Send + Sync>,
    ) -> Result<Self, EvmProviderNewError> {
        let wallet_manager = Arc::new(Pkcs11WalletManager::new(pkcs11_config)?);
        Self::new_internal(network_setup_config, wallet_manager, gas_estimator, true).await
    }

    pub async fn new_with_fireblocks(
        network_setup_config: &NetworkSetupConfig,
        fireblocks_config: FireblocksSigningProviderConfig,
        gas_estimator: Arc<dyn BaseGasFeeEstimator + Send + Sync>,
    ) -> Result<Self, EvmProviderNewError> {
        let fireblocks_manager = FireblocksWalletManager::new(fireblocks_config).await?;
        let wallet_manager = Arc::new(fireblocks_manager);
        Self::new_internal(network_setup_config, wallet_manager, gas_estimator, false).await
    }

    pub async fn new_with_composite(
        network_setup_config: &NetworkSetupConfig,
        primary_manager: Arc<dyn WalletManagerTrait>,
        private_keys: Option<Vec<String>>,
        gas_estimator: Arc<dyn BaseGasFeeEstimator + Send + Sync>,
    ) -> Result<Self, EvmProviderNewError> {
        let private_key_manager = private_keys.map(|private_keys| {
            Arc::new(PrivateKeyWalletManager::new(private_keys)) as Arc<dyn WalletManagerTrait>
        });

        let wallet_manager =
            Arc::new(CompositeWalletManager::new(primary_manager, private_key_manager));
        Self::new_internal(network_setup_config, wallet_manager, gas_estimator, true).await
    }

    async fn new_internal(
        network_setup_config: &NetworkSetupConfig,
        wallet_manager: Arc<dyn WalletManagerTrait>,
        gas_estimator: Arc<dyn BaseGasFeeEstimator + Send + Sync>,
        can_clone: bool,
    ) -> Result<Self, EvmProviderNewError> {
        let provider =
            create_retry_client(&network_setup_config.provider_urls[0]).await.map_err(|e| {
                EvmProviderNewError::HttpProviderCantBeCreated(
                    network_setup_config.provider_urls[0].clone(),
                    e.to_string(),
                )
            })?;

        let chain_id = ChainId::new(
            provider.get_chain_id().await.map_err(EvmProviderNewError::ProviderError)?,
        );

        let mut providers: Vec<Arc<RelayerProvider>> = vec![provider.clone()];
        for url in network_setup_config.provider_urls.iter().skip(1) {
            providers.push(create_retry_client(url).await.map_err(|e| {
                EvmProviderNewError::HttpProviderCantBeCreated(url.clone(), e.to_string())
            })?);
        }

        Ok(EvmProvider {
            blocks_every: calculate_block_time_difference(&provider)
                .await
                .map_err(EvmProviderNewError::ProviderError)?,
            rpc_clients: providers,
            wallet_manager,
            gas_estimator,
            chain_id,
            name: network_setup_config.name.to_string(),
            provider_urls: network_setup_config.provider_urls.to_owned(),
            confirmations: network_setup_config.confirmations.unwrap_or(12),
            can_clone,
            isolated_limit_base: false,
        })
    }

    /// The fixed normal wallet-0 lane never falls back to ordinary Base RPC.
    /// With the flag absent, callers omit its queue until the gateway is ready.
    pub fn for_relayer(&self, relayer: &Relayer) -> Result<Option<Self>, RetryClientError> {
        if self.chain_id != relayer.chain_id {
            return Err(RetryClientError::GatewayConfiguration);
        }
        if !is_limit_base_relayer(relayer) {
            return Ok(Some(self.clone()));
        }
        let config = limit_base_config().map_err(|_| RetryClientError::GatewayConfiguration)?;
        if !config.matches(&relayer.chain_id, &relayer.address) {
            return Err(RetryClientError::GatewayConfiguration);
        }
        if !config.enabled {
            return Ok(None);
        }
        let client = create_limit_base_gateway_client(config.gateway.clone())?;
        let mut isolated = self.clone();
        isolated.rpc_clients = vec![client.clone()];
        isolated.gas_estimator = Arc::new(FallbackGasFeeEstimator::new(client));
        isolated.provider_urls = vec![config.gateway.to_string()];
        isolated.blocks_every = isolated.blocks_every.max(1_000);
        isolated.isolated_limit_base = true;
        Ok(Some(isolated))
    }

    pub fn is_isolated_limit_base(&self) -> bool {
        self.isolated_limit_base
    }

    pub fn rpc_client(&self) -> Arc<RelayerProvider> {
        let mut rng = thread_rng();
        let index = rng.gen_range(0..self.rpc_clients.len());
        self.rpc_clients[index].clone()
    }

    pub async fn clone_wallet(&self, relayer: &Relayer) -> Result<EvmAddress, WalletError> {
        self.wallet_manager
            .create_wallet(relayer.wallet_index(), relayer.wallet_manager_chain_id())
            .await
    }

    pub async fn create_wallet(&self, wallet_index: u32) -> Result<EvmAddress, WalletError> {
        self.wallet_manager.create_wallet(wallet_index, self.chain_id.into()).await
    }

    pub async fn get_address(&self, wallet_index: u32) -> Result<EvmAddress, WalletError> {
        self.wallet_manager.get_address(wallet_index, self.chain_id.into()).await
    }

    pub fn can_clone(&self) -> bool {
        self.can_clone
    }

    /// Returns whether this provider supports importing existing keys
    pub fn supports_key_import(&self) -> bool {
        self.wallet_manager.supports_key_import()
    }

    /// Imports an existing key into the wallet manager.
    /// Only supported for certain wallet managers (e.g., AWS KMS).
    /// Verifies the key's address matches expected_address before making any changes.
    pub async fn import_existing_key(
        &self,
        key_id: &str,
        wallet_index: u32,
        expected_address: &EvmAddress,
    ) -> Result<ImportKeyResult, WalletError> {
        self.wallet_manager
            .import_existing_key(key_id, wallet_index, &self.chain_id, expected_address)
            .await
    }

    pub async fn get_receipt(
        &self,
        transaction_hash: &TransactionHash,
    ) -> Result<Option<AnyTransactionReceipt>, RpcError<TransportErrorKind>> {
        let receipt =
            self.rpc_client().get_transaction_receipt(transaction_hash.into_alloy_hash()).await?;

        Ok(receipt)
    }

    pub async fn get_nonce(
        &self,
        relayer: &Relayer,
    ) -> Result<TransactionNonce, WalletOrProviderError> {
        let address = self
            .wallet_manager
            .get_address(relayer.wallet_index(), relayer.wallet_manager_chain_id())
            .await
            .map_err(|e| {
                WalletOrProviderError::InternalError(format!("Failed to get address: {}", e))
            })?;

        let nonce = self
            .rpc_client()
            .get_transaction_count(address.into_address())
            .block_id(BlockId::Number(BlockNumberOrTag::Pending))
            .await
            .map_err(WalletOrProviderError::ProviderError)?;

        Ok(TransactionNonce::new(nonce))
    }

    pub async fn get_nonce_from_address(
        &self,
        address: &EvmAddress,
    ) -> Result<TransactionNonce, RpcError<TransportErrorKind>> {
        let nonce = self
            .rpc_client()
            .get_transaction_count(address.into_address())
            .block_id(BlockId::Number(BlockNumberOrTag::Pending))
            .await?;

        Ok(TransactionNonce::new(nonce))
    }

    pub async fn get_latest_nonce_from_address(
        &self,
        address: &EvmAddress,
    ) -> Result<TransactionNonce, RpcError<TransportErrorKind>> {
        let nonce = self
            .rpc_client()
            .get_transaction_count(address.into_address())
            .block_id(BlockId::Number(BlockNumberOrTag::Latest))
            .await?;
        Ok(TransactionNonce::new(nonce))
    }

    pub async fn has_transaction_hash(
        &self,
        hash: &TransactionHash,
    ) -> Result<bool, RpcError<TransportErrorKind>> {
        Ok(self.rpc_client().get_transaction_by_hash(hash.into_alloy_hash()).await?.is_some())
    }

    pub async fn send_transaction(
        &self,
        relayer: &Relayer,
        transaction: TypedTransaction,
    ) -> Result<TransactionHash, SendTransactionError> {
        let (tx_bytes, tx_hash) = self.sign_raw_transaction(relayer, transaction).await?;
        self.send_raw_signed(&tx_bytes, tx_hash).await
    }

    pub async fn sign_raw_transaction(
        &self,
        relayer: &Relayer,
        transaction: TypedTransaction,
    ) -> Result<(Vec<u8>, TransactionHash), SendTransactionError> {
        let signature = self
            .wallet_manager
            .sign_transaction(
                relayer.wallet_index(),
                &transaction,
                relayer.wallet_manager_chain_id(),
            )
            .await
            .map_err(|e| SendTransactionError::InternalError(e.to_string()))?;
        let tx_envelope = match transaction {
            TypedTransaction::Legacy(tx) => TxEnvelope::Legacy(tx.into_signed(signature)),
            TypedTransaction::Eip2930(tx) => TxEnvelope::Eip2930(tx.into_signed(signature)),
            TypedTransaction::Eip1559(tx) => TxEnvelope::Eip1559(tx.into_signed(signature)),
            TypedTransaction::Eip4844(tx) => TxEnvelope::Eip4844(tx.into_signed(signature)),
            TypedTransaction::Eip7702(tx) => TxEnvelope::Eip7702(tx.into_signed(signature)),
        };

        Ok((tx_envelope.encoded_2718(), TransactionHash::from_alloy_hash(tx_envelope.tx_hash())))
    }

    pub async fn send_raw_signed(
        &self,
        tx_bytes: &[u8],
        tx_hash: TransactionHash,
    ) -> Result<TransactionHash, SendTransactionError> {
        let provider = self.rpc_client();
        let error = match provider.send_raw_transaction(tx_bytes).await {
            Ok(pending) => return Ok(TransactionHash::from_alloy_hash(pending.tx_hash())),
            Err(error) => error,
        };

        if self.isolated_limit_base
            && matches!(
                &error,
                RpcError::Transport(TransportErrorKind::HttpError(http))
                    if matches!(http.status, 400 | 401 | 413 | 429)
            )
        {
            return Err(error.into());
        }

        // A node can reject this exact signed transaction ("nonce too low", "already known")
        // after it has already accepted it. If the node knows this hash, the send succeeded.
        // Returning the error makes the queue re-send the payload at a new nonce, putting it
        // on-chain twice.
        if let Ok(Some(_)) = provider.get_transaction_by_hash(tx_hash.into_alloy_hash()).await {
            warn!("rrelayer_send_already_known hash={} provider_error=\"{}\"", tx_hash, error);
            return Ok(tx_hash);
        }

        if self.isolated_limit_base {
            // An HTTP error cannot prove whether the gateway forwarded the raw bytes.
            // Keep the original pending; the next attempt reconciles its hash and
            // nonce before rebroadcasting these identical durable bytes.
            warn!("rrelayer_fixed_base_send_uncertain hash={}", tx_hash);
        }

        Err(error.into())
    }

    pub async fn sign_transaction(
        &self,
        relayer: &Relayer,
        transaction: &TypedTransaction,
    ) -> Result<Signature, WalletError> {
        self.wallet_manager
            .sign_transaction(
                relayer.wallet_index(),
                transaction,
                relayer.wallet_manager_chain_id(),
            )
            .await
    }

    pub async fn sign_text(&self, relayer: &Relayer, text: &str) -> Result<Signature, WalletError> {
        self.wallet_manager
            .sign_text(relayer.wallet_index(), text, relayer.wallet_manager_chain_id())
            .await
    }

    pub async fn sign_typed_data(
        &self,
        relayer: &Relayer,
        typed_data: &TypedData,
    ) -> Result<Signature, WalletError> {
        self.wallet_manager
            .sign_typed_data(relayer.wallet_index(), typed_data, relayer.wallet_manager_chain_id())
            .await
    }

    pub async fn block_gas_limit(&self) -> Result<GasLimit, RpcError<TransportErrorKind>> {
        self.block_gas_parameters().await.map(|(gas_limit, _)| gas_limit)
    }

    pub(crate) async fn block_gas_parameters(
        &self,
    ) -> Result<(GasLimit, Option<u64>), RpcError<TransportErrorKind>> {
        let block =
            self.rpc_client().get_block(BlockId::Number(BlockNumberOrTag::Latest)).await?.ok_or(
                RpcError::Transport(TransportErrorKind::Custom(
                    "Latest block unavailable for gas limit validation".to_string().into(),
                )),
            )?;
        let limit = block.header.gas_limit;
        let minimum_ethereum_fee = block
            .header
            .base_fee_per_gas
            .filter(|_| self.chain_id.u64() == 1 && limit >= 2 && block.header.gas_used <= limit)
            .map(|base_fee| {
                let next_fee = BaseFeeParams::ethereum().next_block_base_fee(
                    block.header.gas_used,
                    limit,
                    base_fee,
                );
                base_fee.max(next_fee)
            });
        Ok((GasLimit::from(limit), minimum_ethereum_fee))
    }

    pub async fn estimate_gas(
        &self,
        transaction: &TypedTransaction,
        from: &EvmAddress,
    ) -> Result<GasLimit, RpcError<TransportErrorKind>> {
        if self.chain_id.u64() == 99901 {
            return self.simulate_elysium(transaction, from, None).await;
        }

        let (request, ceiling) = gas_estimation_request(&self.chain_id, transaction, from);
        let request_with_other = WithOtherFields::new(request);

        let result = self.rpc_client().estimate_gas(request_with_other).await?;
        if ceiling.is_some_and(|limit| result > limit) {
            return Err(RpcError::Transport(TransportErrorKind::Custom(
                "Monad gas estimate exceeds the requested limit".to_string().into(),
            )));
        }

        Ok(GasLimit::new(result as u128))
    }

    /// Validate the queue's final gas budget with the fee envelope that will be signed.
    pub(crate) async fn validate_estimated_gas(
        &self,
        transaction: &TypedTransaction,
        from: &EvmAddress,
        gas: GasLimit,
    ) -> Result<(), RpcError<TransportErrorKind>> {
        if self.chain_id.u64() != 99901 {
            return Ok(());
        }
        self.simulate_elysium(transaction, from, Some(gas)).await.map(|_| ())
    }

    async fn simulate_elysium(
        &self,
        transaction: &TypedTransaction,
        from: &EvmAddress,
        final_gas: Option<GasLimit>,
    ) -> Result<GasLimit, RpcError<TransportErrorKind>> {
        let mut request: TransactionRequest = transaction.clone().into();
        request.from = Some(from.into_address());
        let invalid = |message: &str| {
            RpcError::Transport(TransportErrorKind::Custom(message.to_string().into()))
        };
        let client = self.rpc_client();
        let block = client
            .get_block(BlockId::Number(BlockNumberOrTag::Latest))
            .await?
            .ok_or_else(|| invalid("Latest Elysium block is unavailable"))?;
        let block_number = format!("0x{:x}", block.header.number);
        let gas_cap = block.header.gas_limit.min(50_000_000);
        if gas_cap == 0 || request.chain_id.is_some_and(|id| id != 99901) {
            return Err(invalid("Invalid Elysium simulation chain or gas limit"));
        }

        // Pin the poster price and simulation to the same block and provider.
        let prices: String = client
            .client()
            .request(
                "eth_call",
                (
                    serde_json::json!({
                        "to": "0x000000000000000000000000000000000000006c",
                        "data": "0x41b247a8" // ArbGasInfo.getPricesInWei()
                    }),
                    &block_number,
                ),
            )
            .await?;
        let posting = elysium_posting_gas(&prices, block.header.base_fee_per_gas, transaction)
            .ok_or_else(|| invalid("Invalid Elysium parent fee prices"))?;

        let validation_limit = final_gas.map(|gas| gas.into_inner());
        let call_gas = match validation_limit {
            Some(gas) if gas > 0 && gas <= gas_cap as u128 => gas as u64,
            Some(_) => return Err(invalid("Final Elysium gas exceeds the simulation budget")),
            None => gas_cap,
        };
        let mut block_call = serde_json::json!({});
        if validation_limit.is_some() {
            let base_fee = block
                .header
                .base_fee_per_gas
                .ok_or_else(|| invalid("Latest Elysium base fee is unavailable"))?;
            // Non-validation simulations otherwise default BASEFEE/GASPRICE to zero.
            block_call["blockOverrides"] = serde_json::json!({
                "baseFeePerGas": format!("0x{base_fee:x}")
            });
        } else {
            // Measure without reserving the full cap's fee from native principal.
            // The queue validates the real fees after choosing its final gas limit.
            request.gas_price = request.gas_price.map(|_| 0);
            request.max_fee_per_gas = request.max_fee_per_gas.map(|_| 0);
            request.max_priority_fee_per_gas = request.max_priority_fee_per_gas.map(|_| 0);
        }
        request.gas = Some(call_gas);
        block_call["calls"] = serde_json::json!([request]);
        // Future sender nonces remain queue-owned. Both passes use actual
        // native balances and authorizations without state overrides.
        let result: serde_json::Value = client
            .client()
            .request(
                "eth_simulateV1",
                (
                    serde_json::json!({
                        "blockStateCalls": [block_call],
                        "validation": false
                    }),
                    &block_number,
                ),
            )
            .await?;
        let Some([simulated_block]) = result.as_array().map(Vec::as_slice) else {
            return Err(invalid("Invalid Elysium simulation block result"));
        };
        let Some([call]) =
            simulated_block.get("calls").and_then(serde_json::Value::as_array).map(Vec::as_slice)
        else {
            return Err(invalid("Invalid Elysium simulation call result"));
        };
        if call.get("error").is_some_and(|error| !error.is_null())
            || call.get("status").and_then(serde_json::Value::as_str) != Some("0x1")
        {
            return Err(invalid(&format!("Elysium simulation failed: {}", call["error"])));
        }
        let quantity = |field: &str| {
            call.get(field)
                .and_then(serde_json::Value::as_str)
                .and_then(|hex| hex.strip_prefix("0x"))
                .filter(|hex| {
                    !hex.is_empty()
                        && (hex.len() == 1 || !hex.starts_with('0'))
                        && hex.bytes().all(|byte| byte.is_ascii_hexdigit())
                })
                .and_then(|hex| u64::from_str_radix(hex, 16).ok())
        };
        let (Some(used), Some(maximum)) = (quantity("gasUsed"), quantity("maxUsedGas")) else {
            return Err(invalid("Elysium simulator omitted successful execution gas"));
        };
        if used == 0 || maximum < used || maximum > call_gas {
            return Err(invalid("Elysium simulator returned inconsistent execution gas"));
        }
        // The zero-fee pass omits posting. The priced pass may include gas
        // for Nitro's synthetic transaction, whose encoding is not the signed
        // envelope. Leave room for both even on unbuffered no-ops. Reprice
        // the signed envelope on every validation, including cached limits.
        let required = u128::from(maximum)
            + u128::from(posting) * if validation_limit.is_some() { 1 } else { 2 };
        if required > u128::from(call_gas) {
            return Err(invalid("Elysium execution and posting exceed the gas budget"));
        }
        Ok(GasLimit::new(required))
    }

    pub async fn calculate_gas_price(&self) -> Result<GasEstimatorResult, GasEstimatorError> {
        self.gas_estimator.get_gas_prices(&self.chain_id).await
    }

    pub async fn get_balance(
        &self,
        address: &EvmAddress,
    ) -> Result<alloy::primitives::U256, RpcError<TransportErrorKind>> {
        let balance = self.rpc_client().get_balance(address.into_address()).await?;
        Ok(balance)
    }

    /// Checks if the current network supports blob transactions (EIP-4844).
    pub fn supports_blob_transactions(&self) -> bool {
        matches!(
            self.chain_id.u64(),
            1 |       // Ethereum Mainnet
           17000 |    // Holesky Testnet
           11155111 | // Sepolia Testnet
            31337 // anvil fork
        )
    }

    /// Calculates blob gas prices for Ethereum blob transactions (EIP-4844).
    pub async fn calculate_ethereum_blob_gas_price(
        &self,
    ) -> Result<BlobGasEstimatorResult, anyhow::Error> {
        let base_fee_per_blob_gas = match self.rpc_client().get_blob_base_fee().await {
            Ok(fee) => fee,
            Err(_) => return Err(anyhow::anyhow!("Chain does not support blob transactions")),
        };

        let super_fast_price = (base_fee_per_blob_gas as f64 * 1.5) as u128;
        let fast_price = (base_fee_per_blob_gas as f64 * 1.2) as u128;
        let medium_price = base_fee_per_blob_gas;
        let slow_price = (base_fee_per_blob_gas as f64 * 0.8) as u128;

        let super_fast_total = super_fast_price * BLOB_GAS_PER_BLOB;
        let fast_total = fast_price * BLOB_GAS_PER_BLOB;
        let medium_total = medium_price * BLOB_GAS_PER_BLOB;
        let slow_total = slow_price * BLOB_GAS_PER_BLOB;

        Ok(BlobGasEstimatorResult {
            super_fast: BlobGasPriceResult {
                blob_gas_price: super_fast_price,
                total_fee_for_blob: super_fast_total,
            },
            fast: BlobGasPriceResult { blob_gas_price: fast_price, total_fee_for_blob: fast_total },
            medium: BlobGasPriceResult {
                blob_gas_price: medium_price,
                total_fee_for_blob: medium_total,
            },
            slow: BlobGasPriceResult { blob_gas_price: slow_price, total_fee_for_blob: slow_total },
            base_fee_per_blob_gas,
            timestamp: chrono::Utc::now().timestamp() as u64,
        })
    }

    pub fn supports_blobs(&self) -> bool {
        self.wallet_manager.supports_blobs()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gas::CustomGasFeeEstimator;
    use crate::relayer::RelayerId;
    use alloy::consensus::{TxEip1559, TxEip7702};
    use alloy::eips::eip7702::{Authorization, SignedAuthorization};
    use alloy::primitives::{address, Bytes, TxKind, U256};
    use std::process::{Child, Command};

    struct Anvil(Child);

    impl Drop for Anvil {
        fn drop(&mut self) {
            let _ = self.0.kill();
        }
    }

    #[test]
    fn monad_gas_estimate_omits_only_the_temporary_limit() {
        let payer = address!("1111111111111111111111111111111111111111");
        let transaction = |chain_id| {
            TypedTransaction::Eip7702(TxEip7702 {
                chain_id,
                nonce: 4,
                gas_limit: 10_000_000,
                max_fee_per_gas: 122_000_000_000,
                max_priority_fee_per_gas: 2_000_000_000,
                to: payer,
                value: U256::from(7),
                input: Bytes::from_static(&[0x12, 0x34]),
                authorization_list: vec![SignedAuthorization::new_unchecked(
                    Authorization {
                        chain_id: U256::from(chain_id),
                        address: address!("2222222222222222222222222222222222222222"),
                        nonce: 1,
                    },
                    0,
                    U256::from(1),
                    U256::from(2),
                )],
                ..Default::default()
            })
        };
        let from = EvmAddress::from(payer);
        let (base, ceiling) =
            gas_estimation_request(&ChainId::new(8453), &transaction(8453), &from);
        assert_eq!(base.gas, Some(10_000_000));
        assert_eq!(ceiling, None);

        let monad = transaction(143);
        let mut expected: TransactionRequest = monad.clone().into();
        expected.from = Some(payer);
        let mut expected = serde_json::to_value(expected).unwrap();
        assert_eq!(expected.as_object_mut().unwrap().remove("gas").unwrap(), "0x989680");
        let (actual, ceiling) = gas_estimation_request(&ChainId::new(143), &monad, &from);
        assert_eq!(ceiling, Some(10_000_000));
        assert_eq!(serde_json::to_value(actual).unwrap(), expected);
    }

    // Run with: cargo test -p rrelayer_core -- --ignored
    #[tokio::test]
    #[ignore = "requires anvil on PATH"]
    async fn resending_a_mined_transaction_returns_its_hash() {
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let _anvil = Anvil(
            Command::new("anvil")
                .args(["--port", &port.to_string(), "--silent"])
                .spawn()
                .expect("anvil on PATH"),
        );
        for _ in 0..50 {
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let config: NetworkSetupConfig = serde_yaml::from_str(&format!(
            "name: anvil\nchain_id: 31337\nprovider_urls: [\"http://127.0.0.1:{port}\"]"
        ))
        .unwrap();
        let unused_gas_estimator = Arc::new(CustomGasFeeEstimator {
            endpoint: String::new(),
            supported_chains: vec![],
            auth_header: None,
        });
        let provider = EvmProvider::new_with_mnemonic(
            &config,
            "test test test test test test test test test test test junk",
            unused_gas_estimator,
        )
        .await
        .unwrap();
        let relayer = Relayer {
            id: RelayerId::new(),
            name: "anvil".to_string(),
            chain_id: ChainId::new(31337),
            cloned_from_chain_id: None,
            address: provider.get_address(0).await.unwrap(),
            wallet_index: 0,
            max_gas_price: None,
            paused: false,
            eip_1559_enabled: true,
            created_at: chrono::Utc::now(),
            is_private_key: false,
        };
        let transaction = TypedTransaction::Eip1559(TxEip1559 {
            chain_id: 31337,
            nonce: 0,
            gas_limit: 21_000,
            max_fee_per_gas: 10_000_000_000,
            max_priority_fee_per_gas: 1_000_000_000,
            to: TxKind::Call(address!("000000000000000000000000000000000000dead")),
            value: U256::from(1),
            ..Default::default()
        });

        let sent = provider.send_transaction(&relayer, transaction.clone()).await.unwrap();
        // anvil mines on receipt, so the node now answers this exact resend with "nonce too low"
        let resent = provider.send_transaction(&relayer, transaction).await.unwrap();

        assert_eq!(resent, sent);
    }
}
