use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::Mutex;

use crate::common_types::EvmAddress;
use crate::network::ChainId;
use crate::shared::{unauthorized, HttpError};
use crate::transaction::types::TransactionValue;
use crate::yaml::{ApiKey, NetworkPermissionsConfig, NetworkSetupConfig};
use crate::{
    gas::{BlobGasOracleCache, GasOracleCache},
    postgres::PostgresClient,
    provider::EvmProvider,
    rate_limiting::RateLimiter,
    shared::cache::Cache,
    transaction::queue_system::TransactionsQueues,
    webhooks::WebhookManager,
    yaml::RateLimitConfig,
    SafeProxyManager,
};
use axum::http::HeaderMap;

pub struct RelayersInternalOnly {
    values: Vec<(ChainId, EvmAddress)>,
}

impl RelayersInternalOnly {
    pub fn new(values: Vec<(ChainId, EvmAddress)>) -> Self {
        Self { values }
    }

    pub fn restricted(&self, relayer: &EvmAddress, chain_id: &ChainId) -> bool {
        self.values.iter().any(|(id, address)| id == chain_id && address == relayer)
    }
}

pub struct RelayersAllowedForRandom {
    values: HashMap<ChainId, Vec<EvmAddress>>,
}

impl RelayersAllowedForRandom {
    pub fn new(values: HashMap<ChainId, Vec<EvmAddress>>) -> Self {
        Self { values }
    }

    pub fn is_allowed(&self, relayer: &EvmAddress, chain_id: &ChainId) -> bool {
        if let Some(allowed_relayers) = self.values.get(chain_id) {
            // If the list is empty, it means all relayers are allowed (equivalent to "*")
            allowed_relayers.is_empty() || allowed_relayers.contains(relayer)
        } else {
            // If no configuration exists for this chain, the feature is disabled
            false
        }
    }
}

pub struct AppState {
    /// Database client with connection pooling
    pub db: Arc<PostgresClient>,
    /// EVM blockchain provider connections
    pub evm_providers: Arc<Vec<EvmProvider>>,
    /// Cache for gas price estimations
    pub gas_oracle_cache: Arc<Mutex<GasOracleCache>>,
    /// Cache for blob gas price estimations (EIP-4844)
    pub blob_gas_oracle_cache: Arc<Mutex<BlobGasOracleCache>>,
    /// Transaction processing queues per network
    pub transactions_queues: Arc<Mutex<TransactionsQueues>>,
    /// General purpose caching layer
    pub cache: Arc<Cache>,
    /// Webhook delivery management
    pub webhook_manager: Option<Arc<Mutex<WebhookManager>>>,
    /// Rate limiting engine
    pub user_rate_limiter: Option<Arc<RateLimiter>>,
    /// Rate limiting configuration
    pub rate_limit_config: Option<RateLimitConfig>,
    /// Mutex to prevent concurrent relayer creation deadlocks
    pub relayer_creation_mutex: Arc<Mutex<()>>,
    /// The safe proxy manager can only change on startup
    pub safe_proxy_manager: Arc<SafeProxyManager>,
    /// Any relayers which can only be called by internal logic
    pub relayer_internal_only: Arc<RelayersInternalOnly>,
    /// Relayers allowed for random selection per network
    pub relayers_allowed_for_random: Arc<RelayersAllowedForRandom>,
    /// Hold all networks permissions
    pub network_permissions: Arc<Vec<(ChainId, Vec<NetworkPermissionsConfig>)>>,
    /// The API keys mapped to be able to be used
    pub api_keys: Arc<Vec<(ChainId, Vec<ApiKey>)>>,
    /// Network configurations to check feature availability
    pub network_configs: Arc<Vec<NetworkSetupConfig>>,
    /// Networks that are configured with only private keys (per chain_id)
    pub private_key_only_networks: Arc<Vec<ChainId>>,
}

pub enum NetworkValidateAction {
    Transaction,
    SigningTypedData,
}

impl AppState {
    fn find_network_permission(
        &self,
        chain_id: &ChainId, // 入参：要查找权限配置的链 id
    ) -> Option<&Vec<NetworkPermissionsConfig>> {
        self.network_permissions.iter().find(|n| n.0 == *chain_id).map(|n| &n.1)
    }

    fn is_basic_auth_valid(&self, headers: &HeaderMap) -> bool {
        // 说明：
        // - BasicAuth 的实际校验发生在全局 middleware `authentication/basic_auth.rs::inject_basic_auth_status`
        // - middleware 会把校验结果写进 header `x-rrelayer-basic-auth-valid=true/false`
        // - 这里仅做“读取标记位”，避免在每个 handler 里重复做 base64 decode + env 对比
        headers // 入参：HTTP headers（含 middleware 注入的标记位）
            .get("x-rrelayer-basic-auth-valid")
            .and_then(|v| v.to_str().ok())
            .map(|v| v == "true")
            .unwrap_or(false)
    }

    fn find_api_keys(&self, chain_id: &ChainId) -> Option<&Vec<ApiKey>> {
        // 入参：链 id（API key 是按 chain_id 维度配置的）
        self.api_keys.iter().find(|k| k.0 == *chain_id).map(|k| &k.1)
    }

    pub fn validate_basic_auth_valid(&self, headers: &HeaderMap) -> Result<(), HttpError> {
        // 【05】强制要求 basic auth 已通过（不接受 api key）
        if self.is_basic_auth_valid(headers) {
            Ok(())
        } else {
            Err(unauthorized(None))
        }
    }

    pub fn validate_allowed_passed_basic_auth(&self, headers: &HeaderMap) -> Result<(), HttpError> {
        // 【05】“允许通过”的 basic auth 校验（用于一些入口：如果没启用 api key，则必须要求 basic auth 通过）
        // - 当 `api_keys` 配置为空：表示系统处于“仅 basic auth”模式 → 必须 basic auth 通过
        // - 当 `api_keys` 非空：表示系统允许 api key 模式 → 这里不强制 basic auth（后续会在具体接口里再做 validate_auth_basic_or_api_key）
        let api_keys_enabled = !self.api_keys.is_empty(); // 局部变量：是否启用 API key 体系
        if !api_keys_enabled && !self.is_basic_auth_valid(headers) {
            return Err(unauthorized(None));
        }

        Ok(())
    }

    pub fn validate_auth_basic_or_api_key(
        &self,
        headers: &HeaderMap, // 入参：HTTP headers（可能包含 basic auth 标记位或 api key）
        relayer_address: &EvmAddress, // 入参：要访问的 relayer 地址（API key 需要绑定到具体 relayer）
        chain_id: &ChainId, // 入参：链 id（API key 按链配置）
    ) -> Result<(), HttpError> {
        // 【05】鉴权策略：basic auth 通过即可；否则尝试 api key（且必须对应该 relayer + chain）。
        if self.is_basic_auth_valid(headers) {
            return Ok(());
        }

        let passed = self.is_api_key_valid_for_relayer(headers, relayer_address, chain_id); // 局部变量：api key 是否允许访问该 relayer
        if passed {
            Ok(())
        } else {
            Err(unauthorized(None))
        }
    }

    fn is_api_key_valid_for_relayer(
        &self,
        headers: &HeaderMap, // 入参：HTTP headers（读取 `x-rrelayer-api-key`）
        relayer_address: &EvmAddress, // 入参：要访问的 relayer 地址（api key 绑定对象）
        chain_id: &ChainId, // 入参：链 id（按链查找 api key 配置）
    ) -> bool {
        let api_key = match headers
            .get("x-rrelayer-api-key")
            .and_then(|v| v.to_str().ok())
        {
            Some(key) => key,
            None => return false,
        };

        let api_keys = match self.find_api_keys(chain_id) {
            Some(keys) => keys,
            None => return false,
        };

        for api_key_config in api_keys {
            if api_key_config.relayer == *relayer_address {
                return api_key_config.keys.contains(&api_key.to_string());
            }
        }

        false
    }

    pub fn validate_api_key_and_get_relayers(
        &self,
        headers: &HeaderMap, // 入参：HTTP headers（读取 `x-rrelayer-api-key`）
        chain_id: &ChainId, // 入参：链 id（按链查找 api key 配置）
    ) -> Option<Vec<EvmAddress>> {
        let api_key = headers // 局部变量：请求携带的 api key 文本
            .get("x-rrelayer-api-key")
            .and_then(|v| v.to_str().ok())?;

        let api_keys = self.find_api_keys(chain_id)?; // 局部变量：该链配置的所有 api key 条目

        let mut accessible_relayers = Vec::new(); // 局部变量：该 api key 可访问的 relayer 地址集合
        for api_key_config in api_keys {
            if api_key_config.keys.contains(&api_key.to_string()) {
                accessible_relayers.push(api_key_config.relayer);
            }
        }

        if accessible_relayers.is_empty() {
            None
        } else {
            Some(accessible_relayers)
        }
    }

    pub fn is_api_key_valid_across_any_chain(&self, headers: &HeaderMap) -> bool {
        // 用途：某些“非链特定”的接口只要确认“这是系统内任意一个合法 api key”即可。
        let api_key = match headers.get("x-rrelayer-api-key").and_then(|v| v.to_str().ok()) {
            Some(key) => key,
            None => return false,
        };

        for (_, api_keys) in &*self.api_keys {
            for api_key_config in api_keys {
                if api_key_config.keys.contains(&api_key.to_string()) {
                    return true;
                }
            }
        }

        false
    }

    pub fn get_api_key_access(
        &self,
        headers: &HeaderMap, // 入参：HTTP headers（读取 `x-rrelayer-api-key`）
    ) -> Option<Vec<crate::authentication::api::ApiKeyAccess>> {
        let api_key = headers // 局部变量：请求携带的 api key（字符串）
            .get("x-rrelayer-api-key")
            .and_then(|v| v.to_str().ok())?;

        let mut access_list = Vec::new(); // 局部变量：最终返回的“该 api key 可以访问哪些链/哪些 relayer”

        // Check all chains for this API key
        for (chain_id, api_keys) in &*self.api_keys {
            let mut relayers_for_chain = Vec::new(); // 局部变量：该 chain 下，api key 允许访问的 relayer 地址列表

            for api_key_config in api_keys {
                if api_key_config.keys.contains(&api_key.to_string()) {
                    relayers_for_chain.push(api_key_config.relayer);
                }
            }

            if !relayers_for_chain.is_empty() {
                access_list.push(crate::authentication::api::ApiKeyAccess {
                    chain_id: *chain_id,
                    relayers: relayers_for_chain,
                });
            }
        }

        if access_list.is_empty() {
            None
        } else {
            Some(access_list)
        }
    }

    pub fn restricted_addresses(
        &self,
        relayer: &EvmAddress, // 入参：relayer 地址（用于匹配该 relayer 的 allowlist）
        chain_id: &ChainId, // 入参：链 id（用于查找网络权限配置）
    ) -> Vec<EvmAddress> {
        // 【05】导出“该 relayer 在该链上允许的目标地址 allowlist”：
        // - 如果 permission 未配置或未命中 relayer，则返回空 Vec（表示“没有可用 allowlist 信息”）
        // - 返回的是 allowlist 的合并结果（同一个 relayer 可能在配置里出现多条规则）
        let mut addresses = vec![]; // 局部变量：累计 allowlist 结果
        let network_permission = self.find_network_permission(chain_id); // 局部变量：该链的权限配置列表
        if let Some(network_permissions) = network_permission {
            for network_permission in network_permissions {
                if network_permission.relayers.contains(relayer) {
                    addresses.extend_from_slice(&network_permission.allowlist); // 字段含义：把该规则里的 allowlist 合并到结果
                }
            }
        }

        addresses
    }

    pub fn restricted_personal_signing(
        &self,
        relayer: &EvmAddress, // 入参：relayer 地址（用于匹配该 relayer 的签名权限规则）
        chain_id: &ChainId, // 入参：链 id（用于查找网络权限配置）
    ) -> Result<(), HttpError> {
        // 【05】personal_sign 的策略闸门：
        // - 如果某 relayer 的配置里 `disable_personal_sign=true`，则拒绝 personal signing
        // - 注意：这里限制的是“任意文本签名”（personal_sign），而不是“发交易签名”
        let network_permission = self.find_network_permission(chain_id); // 局部变量：该链的权限配置列表
        if let Some(network_permissions) = network_permission {
            for network_permission in network_permissions {
                if network_permission.relayers.contains(relayer)
                    && network_permission.disable_personal_sign.unwrap_or_default()
                {
                    return Err(unauthorized(Some(
                        "Relayer have disabled personal signing".to_string(),
                    )));
                }
            }
        }

        Ok(())
    }

    pub fn network_permission_validate(
        &self,
        relayer: &EvmAddress, // 入参：发送方 relayer 地址（用于匹配配置里哪个 relayer 被约束）
        chain_id: &ChainId, // 入参：链 id（用于找到该网络对应的 permission 配置）
        to: &EvmAddress, // 入参：目标地址（用于 allowlist 校验）
        value: &TransactionValue, // 入参：转账金额（用于是否允许 native transfer 的策略）
        action: NetworkValidateAction, // 入参：本次校验发生在“发交易”还是“签 typed data”等动作
    ) -> Result<(), HttpError> {
        // 教程导读序号对照：
        // 【05】入口层 permit（权限/准入控制）
        //
        // 你可以把这个函数理解成“发送前的策略闸门”：
        // - relayer 是否允许发交易 / 签 typed data
        // - 是否只能打给 allowlist 里的目标地址
        // - 是否禁止 native token 转账（value != 0）
        //
        // 注意：这里是“权限判断”，不是“链上 permit(EIP-2612)”。
        // 你在 `重构设计.md` 里提到的 permit 更多是“业务允许/策略校验”，对应的就是这一层。
        let network_permissions = self.find_network_permission(chain_id);
        if let Some(network_permissions) = network_permissions {
            for network_permission in network_permissions {
                if network_permission.relayers.contains(relayer) {
                    match action {
                        NetworkValidateAction::Transaction => {
                            if network_permission.disable_transactions.unwrap_or_default() {
                                return Err(unauthorized(Some(
                                    "Relayer have disabled transactions".to_string(),
                                )));
                            }
                        }
                        NetworkValidateAction::SigningTypedData => {
                            if network_permission.disable_typed_data_sign.unwrap_or_default() {
                                return Err(unauthorized(Some(
                                    "Relayer have disabled typed data signing".to_string(),
                                )));
                            }
                        }
                    }

                    if !network_permission.allowlist.is_empty()
                        && !network_permission.allowlist.contains(to)
                    {
                        return Err(unauthorized(Some(
                            format!("relayer is not allowed to send transactions to {}", to)
                                .to_string(),
                        )));
                    }

                    if !value.is_zero()
                        && network_permission.disable_native_transfer.unwrap_or_default()
                    {
                        return Err(unauthorized(Some(
                            "native transfer is disabled for this relayer".to_string(),
                        )));
                    }
                }
            }
        }

        Ok(())
    }
}
