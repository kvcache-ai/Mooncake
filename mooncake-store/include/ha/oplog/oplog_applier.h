#pragma once

#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

#include "ha/oplog/oplog_types.h"
#include "metadata_store.h"

namespace mooncake {

/**
 * @brief 将日志同步重放到热备元数据容器及本地 segment 注册表。
 *
 * 上游批量 reader 在稳态复制、快照后缀恢复和升主追赶时逐条调用；本类不读取 KV，
 * 不调度线程、不持久化日志。全局 expected_sequence_id_ 控制重复与跳号，没有
 * 独立的 per-key 排序队列。下游状态供快照捕获及新主服务恢复使用。
 *
 * Apply、Recover 和基线加载由调用方串行执行；序号原子化仅便于并发监控读取，
 * 不保证多个线程并发应用日志的安全性。metadata_store 的生命周期由外部管理。
 */
class OpLogApplier {
   public:
    /**
     * @brief 绑定非空的外部 store，初始化期望序号为 1；非法参数触发致命日志。
     * @param metadata_store 日志应用目标，本类不持有其所有权。
     * @param cluster_id 用于格式校验的集群标识，本类不据此构造后端路径。
     */
    explicit OpLogApplier(MetadataStore* metadata_store,
                          const std::string& cluster_id = std::string());

    // 只销毁本地注册表等自有成员，不释放外部 metadata_store。
    ~OpLogApplier() = default;

    /**
     * @brief 校验大小、checksum 和全局顺序后分发单条日志，并推进期望序号。
     * @param entry 上游已解码的日志记录。
     * @return 接受新日志或跳过已应用日志时为 true；校验、跳号、不支持类型或
     * 权重应用失败时为 false。
     * 对象与 segment 处理器的部分错误只记日志，不通过返回值向上传递。
     */
    bool ApplyOpLogEntry(const OpLogEntry& entry);

    /**
     * @brief 按输入顺序逐条尝试，失败后仍继续，无排序、缓冲或批次回滚。
     * @param entries 待处理日志列表。
     * @return 单条入口返回 true 的次数，包括已应用序号的重复记录。
     */
    size_t ApplyOpLogEntries(const std::vector<OpLogEntry>& entries);

    /**
     * @brief 原子读取下一条期望日志序号，不表示 store 的统一时刻快照。
     * @return 下一条期望值，正常情况下减一即为已应用边界。
     */
    uint64_t GetExpectedSequenceId() const;

    /**
     * @brief 仅重设序号游标，不恢复对象、权重或 segments，不更新应用指标。
     * @param last_applied_sequence_id 调用方已恢复且验证匹配的基线序号。
     */
    void Recover(uint64_t last_applied_sequence_id);

    // 提供只读注册表引用，供快照捕获和升主移交收集 segment 元信息。
    const StandbySegmentRegistry& GetSegmentRegistry() const;
    // 以下三个处理器只解码并更新注册表；统一校验和序号推进由单条入口负责。
    // 按 endpoint 插入/覆盖挂载信息，解码失败只记录日志。
    void ApplySegmentMount(const OpLogEntry& entry);
    // 按 endpoint 删除登记，不主动扫描并删除对象副本。
    void ApplySegmentUnmount(const OpLogEntry& entry);
    // 按 endpoint 覆盖完整登记，不存在时也会插入。
    void ApplySegmentUpdate(const OpLogEntry& entry);

    /**
     * @brief 串行恢复基线时清空注册表再逐条装载 segments，不修改日志序号。
     */
    void LoadSegmentRegistry(const std::vector<StandbySegmentInfo>& segments);

   private:
    /**
     * @brief 解码对象元数据并覆盖 tenant/key；空或坏 payload 回退为空元数据。
     * 本处理器返回 void，写入失败只记日志，不阻止入口推进序号。
     */
    void ApplyPutEnd(const OpLogEntry& entry);

    /**
     * @brief 撤销写入，当前删除整个 tenant/key，不实现单副本撤销。
     */
    void ApplyPutRevoke(const OpLogEntry& entry);

    /**
     * @brief 移除对象元数据，不删除实际数据；key 不存在只告警。
     */
    void ApplyRemove(const OpLogEntry& entry);

    // 校验权重代次、不可变引用及操作关联，一并发布元数据/操作；墓碑禁止重建。
    bool ApplyWeightMetadataUpsert(const OpLogEntry& entry);
    // 精确匹配元数据代次后删除并留墓碑，支持匹配墓碑的重复删除。
    bool ApplyWeightMetadataDelete(const OpLogEntry& entry);
    // 重放权重使用租约的创建/续期，约束引用代次和到期时间的单调性。
    bool ApplyWeightLeaseUpsert(const OpLogEntry& entry);
    // 匹配租约身份与绑定代次后删除并留墓碑。
    bool ApplyWeightLeaseDelete(const OpLogEntry& entry);

    MetadataStore* metadata_store_;  // 外部拥有，通常是 StandbyMetadataStore。

    std::string cluster_id_;

    // 单个应用线程推进，监控可原子读取；不承担并发 Apply 的互斥职责。
    std::atomic<uint64_t> expected_sequence_id_{1};

    // 与对象表独立保存，快照/升主需显式收集，Recover() 不会重建此注册表。
    StandbySegmentRegistry segment_registry_;
};

}  // namespace mooncake
