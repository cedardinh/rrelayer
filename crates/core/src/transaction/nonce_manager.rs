use tokio::sync::Mutex; // 异步互斥锁用于在同一进程内保护 nonce 的并发访问

use crate::transaction::types::TransactionNonce; // nonce 的强类型封装避免把普通整数误当 nonce 使用

// 教程导读序号对照：
// 【04】Nonce 管理（本地 nonce 缓存、原子递增、与链上 nonce 对齐）
//
// 你可以把 `NonceManager` 理解成“每个 relayer(发交易的地址) 的 nonce 发号器”：
// - 它只在**当前进程内**保证并发安全（通过 tokio 的 `Mutex`），并不具备跨进程/多实例的互斥能力。
// - 多实例部署时，如果多个实例同时给同一个地址发号，仍然会出现 nonce 冲突（需要额外的租约/锁机制）。
//
// 相关更大流程的代码入口在：
// - `crates/core/src/transaction/queue_system/transactions_queues.rs` 的 `add_transaction()` / `process_single_pending()`
// - `crates/core/src/provider/evm_provider.rs` 的 `get_nonce()`（从链上读取 Pending nonce）
pub struct NonceManager {
    nonce: Mutex<TransactionNonce>, // 受 Mutex 保护的“当前可用 nonce”，保证同进程并发下不会重复分配
}

impl NonceManager {
    // 【04.1】初始化：通常在服务启动时，用链上 Pending nonce 作为初始值。
    pub fn new(current_nonce: TransactionNonce) -> Self {
        // 用链上 pending nonce 初始化，避免“重启后从 0 开始”导致大量 nonce too low
        NonceManager { nonce: Mutex::new(current_nonce) } // 将 current_nonce 放入 Mutex，后续通过 lock() 串行化读写
    }

    // 【04.2】原子“取号 + 自增”：
    // - 返回当前 nonce（分配给下一笔要发送/入队的交易）
    // - 同时把内部 nonce +1（为下一次分配做准备）
    //
    // 注意：这里的“原子”是指“同一进程内并发安全”，并非分布式原子。
    pub async fn get_and_increment(&self) -> TransactionNonce {
        let mut nonce_guard = self.nonce.lock().await; // 获取互斥锁，进入临界区（同一时刻只有一个任务能修改 nonce）
        let current_nonce = *nonce_guard; // 读取当前 nonce（这是本次要分配给交易使用的 nonce）
        *nonce_guard = current_nonce + 1; // 将内部 nonce 自增，保证下一次调用拿到不同的 nonce
        current_nonce // 返回分配出去的 nonce
    }

    // 【04.3】与链上 nonce 对齐（只做“向前对齐”，不会回退）：
    // - 如果链上 pending nonce > 本地 nonce：说明本地落后了（可能因为重启、RPC 视角变化、或其他进程发送）
    //   此时把本地 nonce 直接提升到链上值。
    // - 如果链上 pending nonce <= 本地 nonce：说明本地并未落后，不做任何修改。
    //
    // 这也是遇到 “nonce too low / already used / already known” 这类错误时的典型恢复策略：
    // 先读链上 pending nonce，再 sync，再重新分配 nonce。
    pub async fn sync_with_onchain_nonce(&self, onchain_nonce: TransactionNonce) {
        let mut nonce_guard = self.nonce.lock().await; // 获取互斥锁，避免并发下同时 sync 与 get_and_increment 互相覆盖
        if onchain_nonce.into_inner() > nonce_guard.into_inner() {
            // 只有当链上 pending nonce 更大时才更新（向前对齐）
            *nonce_guard = onchain_nonce; // 把本地 nonce 提升到链上值，避免继续用过期 nonce 发送导致 nonce too low
        } // 否则保持原值（绝不回退），避免 nonce 重复导致更严重的竞争/替换混乱
    }

    // 【04.4】读取当前本地 nonce（不自增），用于诊断/日志/对比链上 nonce。
    pub async fn get_current_nonce(&self) -> TransactionNonce {
        let nonce_guard = self.nonce.lock().await; // 获取互斥锁，确保读到的是一致值（不会读到“正在被修改一半”的状态）
        *nonce_guard // 返回当前内部 nonce（注意：不会自增，不会影响后续分配）
    }
}
