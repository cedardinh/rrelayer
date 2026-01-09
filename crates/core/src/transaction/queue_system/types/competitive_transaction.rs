use crate::transaction::types::{Transaction, TransactionHash, TransactionId}; // 引入“交易/交易hash/交易id”三类核心类型

// 教程导读序号对照：
// 【07】同 nonce 竞争（cancel / replace / winner-loser 结算）
//
// 背景：在以太坊里，**同一个 from 地址的 nonce 是唯一序列号**。
// - 两笔交易如果 `from` 相同且 `nonce` 相同，那么它们会在 mempool/矿工处“竞争”，最终只有一笔能被打包。
// - rrelayer 用这种机制实现：
//   - cancel：发一笔“给自己转 0 + 更高 gas”的 noop 交易，来挤掉原交易
//   - replace：发一笔“同 nonce + 更高 gas + 新 calldata/value”的交易，来替换原交易
//
// 这里的 `CompetitiveTransaction` 是**内存队列**里对“竞争对”的抽象：
// - `original`：最初那笔交易
// - `competitive`：可选的一笔竞争交易（cancel 或 replace）
//
// 重要限制：
// - 当前实现只支持“original + 1 个 competitor”的二元竞争。
//   如果需要支持多次 replace（链上常见），需要把 `competitive` 扩展成 Vec 并维护 winner 选择策略。

#[derive(Clone, Debug)]
pub enum CompetitionType {
    /// Cancel：竞争交易胜出后，原交易应被标记为 CANCELLED（逻辑上被“取消”）
    Cancel, // cancel competitor 的 payload 通常是 noop（给自己转0），但 gas 更高
    /// Replace：竞争交易胜出后，原交易应被标记为 REPLACED（逻辑上被“替换”）
    Replace, // replace competitor 会带新的 to/data/value 等内容
}

/// Represents a transaction in the inmempool queue that may have a competing transaction
/// (either a cancel or replace transaction) with the same nonce.
#[derive(Clone, Debug)]
pub struct CompetitiveTransaction {
    /// original：最初广播/追踪的那笔交易
    pub original: Transaction, // 在没有竞争者时，它就是 active transaction
    /// competitive：可选的竞争交易（同 nonce），以及它的竞争类型（Cancel/Replace）
    pub competitive: Option<(Transaction, CompetitionType)>, // None 表示没有竞争发生
}

#[derive(Clone, Debug)]
pub enum CompetitionResult {
    /// original 胜出：receipt 对应 original_hash；若存在 competitor，则它应该最终标记为 DROPPED
    OriginalWon {
        original_hash: TransactionHash,           // 胜者 hash（来自 receipt）
        competitor_id: Option<TransactionId>,     // 败者 id（可能不存在竞争者）
    },
    /// competitor 胜出：receipt 对应 competitor_hash；original 应被标记为 CANCELLED 或 REPLACED
    CompetitorWon {
        competitor_hash: TransactionHash,         // 胜者 hash（来自 receipt）
        original_id: TransactionId,               // 败者 id（原交易）
    },
    /// 没有竞争：只有 original 存在（或者 mined_hash 与任何一方都不匹配）
    NoCompetition { original_hash: TransactionHash }, // 这里用 original_hash 占位输出，便于日志对齐
}

impl CompetitiveTransaction {
    /// Create a new competitive transaction with just the original
    pub fn new(original: Transaction) -> Self {
        // 创建时只持有 original，表示“目前还没有竞争者”
        Self { original, competitive: None } // competitive 初始化为 None
    }

    /// Add a competitive transaction (cancel or replace)
    pub fn add_competitor(&mut self, competitor: Transaction, competition_type: CompetitionType) {
        // 【07.1】把 competitor 挂到 original 上：从现在开始
        // - receipt 轮询会优先追踪 competitor（见 `get_active_transaction()`）
        // - 一旦任意一笔出 receipt，就会在 `move_inmempool_to_mining()` 里做 winner/loser 结算（【07.4】）。
        self.competitive = Some((competitor, competition_type)); // 记录竞争交易及其类型
    }

    /// Check if this has a competing transaction
    pub fn has_competitor(&self) -> bool {
        self.competitive.is_some() // Some 表示存在竞争者
    }

    /// Get the active transaction that should receive gas bumps
    /// This is the competitor if it exists (because that's what we want to win),
    /// otherwise the original transaction
    pub fn get_active_transaction(&self) -> &Transaction {
        // 【07.2】为什么 active=competitor？
        // - 竞争的目标是“让 competitor 胜出”，因此 gas bump（提高费用）应该加在 competitor 上，
        //   否则会无意中把 original 推上链，达不到 cancel/replace 的目的。
        match &self.competitive { // 根据是否存在竞争者选择 active
            Some((competitor, _)) => competitor, // 有竞争者：追 competitor，让它更容易胜出
            None => &self.original,              // 无竞争者：追 original
        } // 返回的是引用，不会复制 Transaction
    }

    /// Get mutable reference to the active transaction that should receive gas bumps
    pub fn get_active_transaction_mut(&mut self) -> &mut Transaction {
        match &mut self.competitive { // 可变引用版本：用于更新 active 的 gas/hash/sent_at 等字段
            Some((competitor, _)) => competitor, // 更新 competitor（例如 gas bump 后的 hash 与 gas 参数）
            None => &mut self.original,          // 更新 original
        }
    }

    /// Get the competition type if there is a competitor
    pub fn get_competition_type(&self) -> Option<&CompetitionType> {
        self.competitive.as_ref().map(|(_, comp_type)| comp_type) // 把 Option<(tx,type)> 映射成 Option<&type>
    }

    /// Get the nonce (both transactions should have the same nonce)
    pub fn nonce(&self) -> u64 {
        self.original.nonce.into() // 直接读 original 的 nonce（按约束 competitor nonce 应与其相同）
    }

    /// Check which transaction (if any) matches the given hash
    pub fn check_mined_hash(&self, mined_hash: &TransactionHash) -> CompetitionResult {
        // 【07.3】当我们拿到一个 mined_hash（来自 receipt），需要判断它属于哪一方：
        // - 如果命中 original.hash → OriginalWon
        // - 如果命中 competitor.hash → CompetitorWon
        // - 否则 → NoCompetition（理论上不该发生，代表 receipt 与本队列不一致）
        if self.original.known_transaction_hash.as_ref() == Some(mined_hash) { // receipt.hash 命中 original.hash
            // Original transaction won
            CompetitionResult::OriginalWon {
                original_hash: *mined_hash, // 记录胜者 hash
                competitor_id: self.competitive.as_ref().map(|(tx, _)| tx.id), // 如果有竞争者，带上它的 id
            }
        } else if let Some((ref competitor, _)) = &self.competitive { // original 没命中，则检查是否存在竞争者
            if competitor.known_transaction_hash.as_ref() == Some(mined_hash) { // receipt.hash 命中 competitor.hash
                // Competitor won
                CompetitionResult::CompetitorWon {
                    competitor_hash: *mined_hash, // 记录胜者 hash
                    original_id: self.original.id, // 败者是 original
                }
            } else {
                // Hash doesn't match either - this shouldn't happen
                CompetitionResult::NoCompetition { original_hash: *mined_hash } // 这里沿用 mined_hash 方便日志定位问题
            }
        } else {
            // No competitor, original mined normally
            CompetitionResult::NoCompetition { original_hash: *mined_hash } // 无竞争者时，外部会把它当作“只有 original 的正常上链”
        }
    }

    /// Get transaction by ID
    pub fn get_transaction_by_id(&self, id: &TransactionId) -> Option<&Transaction> {
        if self.original.id == *id { // 先尝试命中 original
            Some(&self.original) // 返回 original 引用
        } else if let Some((ref competitor, _)) = &self.competitive { // 再尝试命中 competitor
            if competitor.id == *id { // competitor id 匹配
                Some(competitor) // 返回 competitor 引用
            } else {
                None // competitor 存在但 id 不匹配
            }
        } else {
            None // 没有 competitor 且 original 不匹配
        }
    }

    /// Get mutable reference to transaction by ID
    pub fn get_transaction_by_id_mut(&mut self, id: &TransactionId) -> Option<&mut Transaction> {
        if self.original.id == *id { // 可变版本：先命中 original
            Some(&mut self.original) // 返回 original 的可变引用，允许修改其字段
        } else if let Some((ref mut competitor, _)) = &mut self.competitive { // 再命中 competitor
            if competitor.id == *id { // competitor id 匹配
                Some(competitor) // 返回 competitor 的可变引用
            } else {
                None // competitor 存在但 id 不匹配
            }
        } else {
            None // 没有 competitor 且 original 不匹配
        }
    }
}
