# Mooncake Store Master 核心流程代码解读

**启用 HA 和 OpLog 时，一次远端内存 Put 有三个确认点。存储节点收到字节，活动 Master 公布副本，备机从已持久化的日志恢复这条目录记录。** 三者之间都可能发生故障。本文顺着这些状态变化读代码，也追踪反方向上的删除、迁移、回收与故障接管。

版本为本地 C++ Store 工作树 `ywh-read`，基线 `4704c67f13ff`，包含当前工作树已有修改。以下用 A 表示写入 Client，B 表示提供存储的 Client，C 表示读取 Client，三个角色可以部署在不同主机或同一进程中。图中的 Master 内部组件也各占一列，列间箭头既可能是 RPC，也可能是进程内调用，消息名与源码入口标明了边界。独立 Rust Store 的路由协议见配套架构文档。[整体架构与元数据组织](control-plane.zh-CN.md)

活动 Master 在进程内按租户和 key 管理对象、按副本记录地址与状态，普通 Put/Get 直接访问它。配置 etcd 或 Redis 的部署还可能有两组独立的访问者：Master 与备机用协调视图和日志批次做故障恢复；经典 TE 用段名和握手地址定位传输资源。即使两者使用同一个 etcd 实例，读业务 key、读 OpLog、解析 RDMA 注册区仍由不同组件发起。[对象目录读入口](src/master_service.cpp#L4735) · [HA 批次键](src/ha/oplog/oplog_batch_types.cpp) · [TE 段键](../mooncake-transfer-engine/src/transfer_metadata.cpp#L435)

| 从哪里开始读 | 沿途要回答的问题 |
| --- | --- |
| [启动与资源登记](#启动与资源登记) | 哪个进程接控制请求？B 的一段内存如何变成可分配容量？ |
| [对象请求与可见性](#对象请求与可见性) | A 取得写地址后何时能读？写失败、重试、覆盖和删除如何与旧地址相处？ |
| [节点与副本的后台管理](#节点与副本的后台管理) | 谁发现失联、执行迁移、回收内存、把冷热副本搬到另一个介质？ |
| [策略与可选功能](#策略与可选功能) | 配额、热点增副本、NoF、DFS、权重和事件会给同一个 Master 增加什么工作？ |
| [领导权与目录恢复](#领导权与目录恢复) | 怎样隔离旧主、复制目录、恢复一个 key，并确认它的地址能安全使用？ |
| [对照源码与分析单机边界](#对照源码与分析单机边界) | 哪些操作共用进程、锁、目录或写入序列？应该如何区分目录成本与数据传输成本？ |

## 启动与资源登记

### 启动、就绪与 RPC 分发

从 `master.cpp::main` 开始。关闭 HA 时，入口直接创建 `WrappedMasterService` 和管理 HTTP 服务，将业务服务推进到可服务状态，再注册 RPC 并启动监听。打开 HA 时，由 `MasterServiceSupervisor` 接管这段生命周期，获得领导权、完成恢复之后启动业务监听。etcd 在监听后才公布地址，Redis 和 Kubernetes 的地址可以更早被观察到。管理端口可达与业务 Leader 就绪是两个观测点，`/health` 的 `service_ready` 字段专门区分了它们。[启动分支](src/master.cpp#L1677) · [健康响应](src/master_admin_service.cpp#L503)

```mermaid
sequenceDiagram
    participant P as master 进程
    participant S as MasterService
    participant R as RPC 服务
    participant W as 业务 worker
    participant A as Store Client
    P->>S: 构造服务，单机模式进入 Ready 和 Serving
    P->>R: 注册处理器并启动监听
    A->>R: PutStart 或 GetReplicaList
    R->>W: 投递业务方法
    W->>S: 解析租户后访问目录
    S-->>A: 经 RPC 返回结果
    A->>R: Ping 或 ServiceReady
    R->>S: 直接调用注册的处理器
```

下面是单机入口的实际语句，节选自工作树，行间略去无关初始化。

```cpp
wrapped_master_service->MarkReadyForServing();
wrapped_master_service->ActivateServing();
// … 创建 worker_pool …
mooncake::RegisterRpcService(server, *wrapped_master_service, &worker_pool);
```

`RegisterRpcService` 的分组说明了线程的职责。普通 Put、Get 在配置了 worker 池时由该池执行，耗时处理可以让出接收连接的 I/O 线程。`Ping` 与 `ServiceReady` 直接注册，管理用副本查询和 `RegisterPrefetchTask` 也有单独注册的处理器。队列隔离改善的是接收和调度，worker 访问的对象目录仍属于同一活动 Master。[启动顺序](src/master.cpp#L1734) · [RPC 分组](src/rpc_service.cpp#L2069) · [worker 投递](include/rpc_worker_pool.h#L40)

### 挂载内存段，把节点上的地址范围交给 Master 分配

存储节点 B 有一块缓冲区。挂载先解决“远端能访问这块内存”，再解决“Master 可以把其中哪些地址分给对象”。前一步由 B 的 TE 执行，后一步由 B 的 Store Client 调用 Master 的 `MountSegment` RPC。客户端为每次新挂载生成段 UUID，把基址、大小、协议、放置用的 `host_id`、传输用的 `te_endpoint` 放入请求。在经典集中式 TE 中端点通常是节点名，在 `P2PHANDSHAKE` 中是可直接握手的地址。[客户端挂载](src/client_service.cpp#L4022)

```mermaid
sequenceDiagram
    participant B as 节点 B 的 Store Client
    participant T as 节点 B 的 TE
    participant M as MasterService
    participant S as SegmentManager
    B->>T: registerLocalMemory(base, size)
    T-->>B: 注册结果
    B->>M: MountSegment(segment, client_id)
    M->>S: 检查 owner 与段身份，创建 allocator
    S->>S: 注册段、allocator、host 与 client 索引
    M-->>B: 挂载结果
    opt 收到成功结果
        B->>B: 保存段 UUID 及描述，供后续重挂载
    end
```

普通内存路径在 Master 里为这个地址区间创建 allocator，并用 `SegmentAllocatorRegistration` 将分配器、段有效期和 client 存活记录关联。以后每次分配会在获得 buffer 前后检查段和 owner，防止把刚下线节点上的地址返回给新写入者。若收到同一 UUID 的挂载重试，Master 核对 owner、地址、大小、协议等身份信息；若 TE 已注册而 Mount RPC 报错，当前客户端分支会直接返回，只有收到成功确认才写入本地 `mounted_segments_`。定位部分成功时要分别查这两处登记。[段身份检查与分配器创建](src/segment.cpp#L188) · [分配时的二次校验](src/segment_allocator_registration.cpp#L23) · [客户端确认点](src/client_service.cpp#L4075)

B 在收到挂载成功回复后才保存这两项。下次需要重挂载时，B 正是从这份本地登记重建请求。[源码](src/client_service.cpp#L4083)

```cpp
segment_id = segment.id;
mounted_segments_[segment_id] = segment;
```

### 一次内存放置，如何从段池选出对象地址

假设 B 挂载了 1 GiB，A 要求写一个 64 KiB 的内存副本。挂载时登记的是一个大地址区间；写入时 Master 要把它切成可独立释放的小分配，再返回该子区间的描述符。业务 key 用来查目录，写入方的 `host_id` 用来影响放置，`transport_endpoint_` 则让 A 的 TE 找到 B。[段索引](include/segment.h#L419) · [内存描述符](include/allocator.h#L145)

```mermaid
sequenceDiagram
    participant A as 写入 Client
    participant M as Master 写处理
    participant S as 段管理器
    participant F as 段分配器
    A->>M: PutStart 指定长度与副本数
    M->>M: 在 key 写 guard 下申请增长额度
    M->>S: 枚举可服务段，合并首选段和同主机候选
    S-->>M: 本次策略使用的注册索引快照
    M->>F: 根据策略尝试分配子区间
    F-->>M: 绑定段生命周期的 buffer 或失败
    M->>M: 分配成功后调用 InsertMetadata
    M-->>A: 端点、地址、长度和协议
```

写处理中的实际代码先调用 `accessor.Grow(SaturatingMultiply(value_length, config.replica_num))`，失败会立即返回。内存候选选择复制的是名称、注册与 owner 索引，退出段管理器读保护后才调用 `allocation_strategy_->Allocate(...)`。底层各注册仍引用真实 allocator；分配前后都要检查资格，因为 B 可以在快照产生后下线。普通单副本分配不成功，不会走成功的 `InsertMetadata` 分支。[准入、分配、插入的顺序](src/master_service.cpp#L5216) · [候选与策略调用](src/master_service.cpp#L4967) · [索引快照](include/allocation_strategy.h#L142) · [分配前后检查](src/segment_allocator_registration.cpp#L23)

放置入口的执行顺序如下。预留额度返回错误时，本次请求还没有进入段分配。[源码](src/master_service.cpp#L5216)

```cpp
auto grown =
    accessor.Grow(SaturatingMultiply(value_length, config.replica_num));
if (!grown) {
    return tl::make_unexpected(grown.error());
}

// 分配写入的 replica
auto allocation_result = AllocateReplicas(
    key, value_length, config, writer_host_id, dfs_allocation_failed);
```

## 对象请求与可见性

沿着 A 写入、C 读取同一个对象的顺序，先看描述符何时发出、何时可读，再看覆盖和删除怎样处理仍在使用旧地址的读者。普通读、存在性探测与管理查询都有自己的租约语义。

### Put 如何预留地址、写入字节并发布副本

假设 A 为一个新 key 请求一份远端内存副本，B 已挂载内存。写入跨越两个业务 RPC，中间留出数据传输时间。Master 不会跨越这段网络 I/O 一直持有 key 写锁。第一段 RPC 在目录里留下 `PROCESSING` 副本，既占住地址，也让其他请求识别正在进行的写入。[Master 接受写入](src/master_service.cpp#L5417) · [建立对象与处理标志](src/master_service.cpp#L5186)

```mermaid
sequenceDiagram
    participant A as 写入 Client A
    participant M as 活动 Master
    participant B as 存储节点 B
    A->>M: PutStart，传入 key、长度、放置要求
    M->>M: 持 key 写锁，准入、分配并发布 PROCESSING
    M-->>A: 返回端点、地址和长度
    A->>B: TE 向预留范围写对象字节
    B-->>A: 数据传输完成
    A->>M: PutEnd，指定本次成功的副本类型
    M->>M: 重新持 key 写锁，核对写入方并更新副本状态
    M-->>A: 成功，后续查询可筛出可用的完成副本
```

`PutStart` 先在共享锁下取得仍应保留资源的客户端集合，释放客户端表锁后，才持 key 写锁清理过期状态、检查新写入资格。启用租户配额时，内存增长按对象长度乘请求的 MEMORY 副本数预先计量。具体地址由选中段的 allocator 分配。下面是内存路径的简化伪代码，两次加锁属于两个独立请求。[准入与分配](src/master_service.cpp#L5216) · [客户端执行传输](src/client_service.cpp#L2153) · [提交校验](src/master_service.cpp#L5484)

```text
PutStart(K)  持 K 写锁 → 分配地址 → 登记 PROCESSING → 返回描述符
TransferWrite(B, 描述符, 数据)
PutEnd(K)    持 K 写锁 → 校验 client_id 和目标副本 → 标记 COMPLETE
```

B 已收到字节、A 尚未发 End 时，新读仍可能得到 `REPLICA_IS_NOT_READY`。启用 OpLog 后，普通 `PutEnd` 先更新主节点状态，再尝试把变更排入日志；入队失败会记告警，仍可返回成功。此时可见性与日志持久化是两个可分别观察的事件。[查询过滤](src/master_service.cpp#L4764) · [PutEnd 的日志与返回值](src/master_service.cpp#L5653)

跟到 PutEnd 末尾可以看到日志失败的具体处理。该分支记录告警后继续向函数末尾执行，调用方取得的成功以活动 Master 上的提交为准。[源码](src/master_service.cpp#L5651)

```cpp
if (enable_oplog_ && ordered_oplog_writer_) {
    std::string payload = SerializeMetadataForOpLog(metadata);
    auto result = AppendOpLogVisibleBeforeDurable(
        OpType::PUT_END, object_id.tenant_id.value(), key, payload);
    if (!result) {
        LOG(WARNING) << "PutEnd: OpLog queue failed for key=" << key
                     << ", err=" << static_cast<int>(result.error());
    }
}
```

### Put 的重复请求、主动撤销与超时清理

遇到同一租户的同名 key，Master 在 key 写锁下检查已有副本和前次写入时间。对已有完成副本或仍在写入宽限期内的对象，`PutStart` 可返回 `OBJECT_ALREADY_EXISTS`；若有可读副本还会延长租约。普通 Client 对该错误通常直接返回成功，因此第二个调用者收到成功时，原 writer 也可能仍在传输。重复 Put 的成功不能证明第二份内容被写入。[重复写判断](src/master_service.cpp#L5437) · [客户端处理与磁盘修复特例](src/client_service.cpp#L2100)

```mermaid
sequenceDiagram
    participant A as 写入 Client
    participant M as 活动 Master
    participant W as Master 回收线程
    A->>M: PutStart
    alt 已有完成副本或前一次写仍在宽限期
        M-->>A: OBJECT_ALREADY_EXISTS
    else 已获得本次分配
        M-->>A: PROCESSING 描述符
        alt A 检测到传输失败且仍可联系 Master
            A->>M: PutRevoke，传入失败的目标类型
            M->>M: 校验写入者和处理状态，撤销对应副本
        else A 退出，未发送 End 或 Revoke
            W->>M: 从该租户的 in-flight 索引取 key
            M->>M: 重取 key 锁并核对时间，清理过期写
        end
    end
```

纯内存模式请求多份副本时，至少分得一份就可能通过分配检查；随后，所有**实际分到的副本**都必须传输成功。例如请求三份、只分到两份，这两份都写成功仍可完成本次 Put。弹性双副本限定为恰好一份 MEMORY、一份 NoF、零份 DFS，允许成功侧 End、失败侧 Revoke。撤销校验 owner、写入是否仍在进行、目标类型是否仍是处理中。若 A 已退出，Master 重查当前对象，仅丢弃过期的处理中副本；保留完成副本。未完成地址在特定清理路径会延迟释放，防止迟到的写落入已重新分配的空间。[实际分配数量的判定](src/client_service.cpp#L335) · [提交决策](src/client_service.cpp#L378) · [撤销检查](src/master_service.cpp#L5798) · [超时扫描](src/master_service.cpp#L9768) · [延迟释放](src/master_service.cpp#L5457)

下面的源码摘录给出了 End 丢回复后的一个重试边界。此分支已检查写入方身份，并确认对象当前没有进行中的主写；仅当本次指定的目标副本存在且都完成时返回成功。[End 重试分支](src/master_service.cpp#L5522)

```cpp
if (has_target_replica && all_target_replicas_complete) {
    return {};
}
```

### Get 如何取得可读副本与租约并完成远端读

普通 Client 读一个业务 key 时先调用 `Query`。Master 在 key 读锁下取副本列表，按完成状态、资源可用性和恢复端点是否待重挂载筛选，生成描述符时再次检查可用性。查无对象或副本全为 `REMOVED` 可返回 `OBJECT_NOT_FOUND`，有记录却没有就绪副本可返回 `REPLICA_IS_NOT_READY`。拿到可用列表后，Master 在对象内部同步租约更新；同组对象可以共享截止时间。[读处理器](src/master_service.cpp#L4735) · [可读判定](src/master_service.cpp#L4654) · [租约更新](include/object_metadata.h#L315)

```mermaid
sequenceDiagram
    participant C as 读取 Client C
    participant M as 活动 Master
    participant B as 副本所在节点 B
    C->>C: 记录单调时钟起点
    C->>M: GetReplicaList，传入租户和 key
    M->>M: 持 key 读锁，生成可读描述符并延长租约
    M-->>C: 副本列表、TTL、校验和
    C->>B: 选择内存副本，通过 TE 读指定范围
    B-->>C: 对象字节
    C->>C: 检查传输结果、校验和及租约是否已过期
```

客户端使用**发起 RPC 前**的本地单调时钟加 TTL 作截止时间。查询排队、回包与后续传输都消耗这段窗口。即使网络已读出字节，普通 Get 最终发现租约已过期，也会返回 `LEASE_EXPIRED`。这避免调用方把超过保护窗口的读结果当作有效数据。管理查询 `QueryReadOnly` 不授业务租约，客户端把它的截止时间置为查询起点。以下为 Get 末段的简化伪代码。[查询计时与管理查询](src/client_service.cpp#L1390) · [读与校验](src/client_service.cpp#L1585) · [过期返回](src/client_service.cpp#L1651)

```text
deadline = query_start + lease_ttl
读取选定副本，检查传输结果和对象校验和
若本地时钟已达 deadline，返回 LEASE_EXPIRED
```

目录遍历针对每一个副本单独构造描述符。这里只有在检查通过时才把它放入响应，所以对象记录里的副本数与返回给 C 的数量可能不同。[源码](src/master_service.cpp#L4667)

```cpp
Replica::Descriptor descriptor;
if (TryGetReadableReplicaDescriptor(replica, descriptor)) {
    descriptors.push_back(std::move(descriptor));
}
```

### 从副本描述符到 TE 的远端读写

这一段是 Master 与数据面的交接。C 已拿到 B 的已完成副本，Master 的工作是提供足以定位那 64 KiB 的信息。经典 TE 随后自行解析包含它的已注册范围并建立传输。以 RDMA 为例，Master 保存并返回对象地址，注册内存的设备、范围与 rkey 等信息由 TE 发布和解析。[客户端交接](src/transfer_task.cpp#L1196) · [TE 段元数据](../mooncake-transfer-engine/src/transfer_metadata.cpp#L611)

```mermaid
sequenceDiagram
    participant C as 读取 Client
    participant M as Master
    participant T as C 的 TE
    participant K as 传输元数据服务
    participant B as B 的 TE 或已注册内存
    C->>M: 查询业务 key
    M-->>C: 副本的传输端点与子区间地址
    C->>T: openSegment 解析端点
    opt 需要加载远端段描述
        alt 集中模式
            T->>K: 按段名取设备和注册范围
            K-->>T: 远端段描述
        else P2PHANDSHAKE
            T->>B: 向对端交换元数据
            B-->>T: 远端段描述
        end
    end
    T->>B: 按选定协议和地址执行读
    B-->>C: 完成该次数据访问
```

对远端内存路径，客户端组装每个 slice 时执行下面两行。变量名 `target_offset` 在这里承载副本的远端地址再加上对象内偏移，不能把它当成从零开始的业务 key 序号。

```cpp
request.target_offset = handle.buffer_address_ + offset;
request.length = slice.size;
```

集中式部署由 TE 的 `storage_plugin_->getWithStatus` 访问 HTTP、Redis 或 etcd 等已启用的插件，P2P 分支用 `exchangeMetadata`。缓存命中的读不必每次查询传输后端。因而“Master 能返回副本”和“TE 能首次打开远端段”可以分别成功或失败。HA 的 `master_view` 与 OpLog 批次属于另一套键空间。[打开远端段](../mooncake-transfer-engine/src/transfer_engine_impl.cpp#L732) · [两种解析路径](../mooncake-transfer-engine/src/transfer_metadata.cpp#L1367) · [组装请求](src/transfer_task.cpp#L1224)

### 存在性查询与候选探测何时更新租约

`ExistKey` 和 `ProbeKey` 共用同一条对象查找路径。两者问的都是“此刻是否至少有一个可读副本”，目录里只剩未完成副本也会返回 false。不同之处在于 `ExistKey` 命中后续读租约，单 key 的 `ProbeKey` 保持现有租约。一个调度器可以先探测一批候选，再决定保护哪些对象。频繁扫描时，选哪个接口会影响该批数据将来能否被淘汰。[存在性判定与租约参数](src/master_service.cpp#L2972)

```mermaid
sequenceDiagram
    participant C as Store Client
    participant M as 活动 Master
    participant N as 租户对象目录
    C->>M: ExistKey 或 ProbeKey
    M->>N: 检查是否有可读副本
    opt ExistKey 且命中
        M->>N: GrantReadLease
    end
    M-->>C: true 或 false
    C->>M: BatchProbeKey(keys, LastHitOnly, candidate_size)
    M->>N: 第一轮逐 key 探测，不续租
    M->>N: 从末组向前找全命中候选，逐 key 复查并续租
    M-->>C: 按输入顺序返回每一项的结果
```

**等价伪代码**：`readable = any_readable_replica(key); if readable and grant_lease: extend_read_lease(key)`。批量探测默认策略 `None` 只走第一轮。选择 `LastHitOnly` 时，`candidate_size` 必须为正且整除非空输入长度；例如每两个 key 组成一个候选，优先保护最靠后且两个 key 都确认可读的一组。复查逐 key 加锁，若候选中一项在两轮之间消失，已续租项可能保留部分租约，随后继续尝试前一候选。返回值仍是每个 key 的可读性。批量存在性查询 `BatchExistKey` 则给每个命中项续租。[策略定义](include/types.h#L25) · [选择、复查与逐项结果](src/master_service.cpp#L3012)

### 观察副本、枚举目录与发现节点地址

需要了解分层位置时，管理界面和 SSD 预取器走 `GetReplicaListForAdmin` 或批量版本。返回值包含当时可读的描述符、校验和与默认租约时长；该分支没有执行 `GrantReadLease`，也不会走普通读的命中统计和提升请求。预取器据此识别磁盘副本持有者，一个观察动作不会被普通读路径计成热度样本。当前 HTTP 的 `HandleBatchQueryKeys` 调用 `BatchGetReplicaListForAdmin(keys, "default")`；带租户参数的 RPC 会按多租户配置解析有效范围，关闭多租户时归入默认租户。[只读 RPC](src/master_client.cpp#L748) · [只读返回](src/master_service.cpp#L4868) · [预取候选发现](src/ssd_prefetcher.cpp#L237) · [管理端批查](src/master_admin_service.cpp#L1179) · [RPC 有效租户](src/rpc_service.cpp#L440)

```mermaid
sequenceDiagram
    participant C as 调用方
    participant M as 活动 Master
    participant N as 一个租户的对象目录
    participant S as 段索引
    alt 只读副本查询
        C->>M: BatchGetReplicaListForAdmin(keys, tenant)
        M->>N: 按 key 取可读描述符
    else 按正则匹配
        C->>M: GetReplicaListByRegex(pattern)
        M->>N: 遍历目录，对匹配且可读的对象续租
    else 发现存储节点地址
        C->>M: BatchQueryIp(client_ids)
        M->>S: 查各 client 的已挂载段，从 TE 端点提取 host
    end
    M-->>C: 返回各入口对应结果
```

`GetAllKeys` 遍历一个 namespace，列出有可读副本的 key；`GetReplicaListByRegex` 在同一范围扫描并用 ECMAScript 的 `std::regex_search` 匹配，编译失败返回 `INVALID_PARAMS`。后者对实际返回的每个对象调用 `metadata.GrantReadLease(...)`，宽泛表达式既占用扫描时间也会批量延长淘汰期限。`BatchQueryIp` 回答另一类问题：它对已挂载段的 `te_endpoint` 去端口、按 host 去重；它不获取单个 buffer 的 RDMA 注册信息。[可读 key 枚举](src/master_service.cpp#L3092) · [正则扫描及续租](src/master_service.cpp#L4690) · [从段发现 host](src/master_service.cpp#L4392)

### 对象组如何共享读租约、如何参与淘汰

同一租户下，A、B 两个不同的 key 可以指定相同的 `group_id=G`。A、B 各自在自己的 key 槽位中保存副本和进行中状态；该租户的 `ObjectRoute` 另有一份 `GroupIndex`，按 G 记录成员 key 集合和一份共享的 `Lease`。每次发布对象，Master 在持有该 key 锁时将其加入组，并使它指向组的 Lease；撤下对象时移除成员，最后一个成员退出时销毁该组。以后同名 G 的首个成员会创建新租约。[组索引](include/metadata/group_index.h#L42) · [发布和撤下](include/metadata/object_route.h#L804)

```mermaid
sequenceDiagram
    participant C as 客户端
    participant M as 活动 Master
    participant G as 租户 T 的组 G
    participant E as 淘汰线程
    C->>M: 分别写入 A、B，均指定组 G
    M->>G: AddMember(G,A) 与 AddMember(G,B)
    G-->>M: 两个对象持有同一个 Lease
    C->>M: GetReplicaList(A)，取得可读副本
    M->>G: 通过 A 的 Lease 延长组截止时间
    E->>E: 按组条目取出候选，逐 key 持锁复核
    alt 共享租约仍有效
        E->>E: 保留该组当前受保护的成员
    else 租约已过期
        E->>E: 回收符合条件的成员，跳过硬 pin 等受保护成员
    end
```

以下摘自 `ObjectRoute::PublishLocked` 中非空组名分支。普通读取 A 只需通过 A 已缓存的租约指针更新截止时间，B 随后观察到相同的截止时间，无需遍历成员。Lease 用原子操作将截止时间延长到旧值与 `now + ttl` 的较大者。[绑定共享租约](include/metadata/object_route.h#L817) · [读路径](include/object_metadata.h#L318) · [更新截止时间](include/lease.h#L20)

```cpp
auto lease = groups_.AddMember(metadata.group_id, slot.key());
assert(lease != nullptr);
SpinLocker locker(&metadata.lock);
metadata.lease_ = std::move(lease);
```

默认租约淘汰索引把同组的已入索引成员列在同一个候选项中。淘汰线程取到这批成员后逐 key 取写锁，重新检查是否仍在原位置、租约是否过期及副本是否可回收。一个明确的例子是 A 为普通对象、B 被硬 pin：共享租约过期后可以淘汰 A，同时保留 B。这也解释了两个不同的性能现象：读一个热点成员会延长整组保护时间，同组淘汰的实际回收量却取决于每个成员自己的状态。[索引输出组成员](include/metadata/lease_eviction_index.h#L250) · [处理组候选](src/eviction/evictor.cpp#L68) · [逐项复核](src/eviction/evictor.cpp#L134) · [混合 pin 的验证用例](tests/master_service_group_test.cpp#L266)

### Upsert 如何替换同名 key 的内容并保护旧地址

设 C 已拿到旧副本描述符。A 的 Upsert 即使获得 Master 的 key 写锁，也无法使 C 手中已经发出的远端读立即结束。Master 先检查是否有复制、提升等冲突作业以及副本引用，再决定能否原地写、是否需要换一块内存，或者暂时拒绝覆盖。[冲突检查](src/master_service.cpp#L6050) · [引用与租约条件](src/master_service.cpp#L6148)

```mermaid
sequenceDiagram
    participant A as 写入 Client A
    participant M as 活动 Master
    participant B as 存储节点
    A->>M: UpsertStart，提交新对象长度
    alt key 尚未发布
        M->>M: 新建记录并分配副本
    else 同长度、无活跃租约，满足原地更新条件
        M->>M: 保留地址，将原完成副本转为 PROCESSING
    else 活跃读租约，原副本均在内存且允许替换
        M->>M: 先分配新地址，成功后替换记录并延迟释放旧地址
    else 活跃读租约且含非内存副本
        M-->>A: OBJECT_HAS_LEASE
    end
    opt Start 成功
        M-->>A: 本次写入描述符
        A->>B: 向返回的地址写入
        A->>M: UpsertEnd，传输失败走 UpsertRevoke
    end
```

原地路径会把完成副本改成 `PROCESSING`，直到 End 之前，新 Query 可能报未就绪。纯内存的带租约替换先尝试分配，若分配失败会保留旧对象；成功后延迟释放旧地址，延迟时长至少覆盖默认读 TTL 和写入释放保护期中较长者。长度变化、DFS bucket 等还有独立的重分配和校验分支。下面的源码摘录是原地路径的状态转换，End 与 Revoke 复用 Put 的收尾逻辑。[原地分支](src/master_service.cpp#L6212) · [重分配与释放期限](src/master_service.cpp#L6278) · [Upsert 收尾](src/master_service.cpp#L6362)

```cpp
eligible_replica_ids.insert(replica.id());
replica.mark_processing();
```

### Remove 如何撤下可见副本并回收资源

单 key 删除在同一个 key 写锁内检查删除条件。对象仍有活动读租约时返回 `OBJECT_HAS_LEASE`，未完成副本可导致 `REPLICA_IS_NOT_READY`，进行中的复制任务可导致 `OBJECT_HAS_REPLICATION_TASK`。普通对象的 `force` 仅绕过读租约检查。这样新的删除不能悄悄拿走并发写或迁移任务仍在操作的地址。[Remove 入口](src/master_service.cpp#L7395) · [删除条件](src/master_service.cpp#L7461)

```mermaid
sequenceDiagram
    participant C as Store Client
    participant M as 活动 Master
    participant W as 有序日志写入器
    C->>M: Remove，传入 key 和 force
    M->>M: 取 key 写锁，校验租约、副本和复制任务
    alt 不满足删除条件
        M-->>C: 返回对应错误
    else 普通配置
        M->>M: 从在线目录移除对象
        M-->>C: 删除成功
    else 启用 HA 与 OpLog
        M->>W: 预留日志位置，将 REMOVE 与回调入队
        M->>M: 入队成功后将目标副本标为 REMOVED
        M-->>C: 可返回成功
        W->>M: 日志持久后触发回调
        M->>M: 重取 key 锁，按副本 ID 和标记完成清理
    end
```

HA 路径先收集要删除的 replica ID，只有成功入队才改变可见性。标记完成且 key 解锁后，普通新查询即可发现该 key 没有可读副本。持久化回调只清理本次记录的副本，保护同名 key 后来发布的新副本。响应和回调的先后取决于线程调度；RPC 的成功条件是已入队并已标记，客户端不等待持久化。以下是删除分支的简化伪代码。[入队与标记](src/master_service.cpp#L7431) · [按 ID 收尾](src/master_service.cpp#L1905)

```text
若 REMOVE 入队失败，返回错误并保留原状态
标记目标副本 REMOVED，完成本次 RPC
日志持久回调：重查 key，仅清理本次删除的副本 ID
```

### 批量前台请求如何逐项执行与返回

批量接口摊薄一次 RPC 的固定开销，仍按 key 管理竞争、可见性和结果。比如 `BatchGetReplicaList` 初始化一组与输入等长的结果，在一把 Master 整体状态共享锁下逐 key 取读 guard，各项分别运行普通读取与续租。其他业务写也能持整体共享锁，两个 key 的查询之间可以穿插其他更新，因此应用无法据此获得跨 key 的同一时点快照。[批量查询循环](src/master_service.cpp#L4882) · [客户端结果与租约](src/client_service.cpp#L1423)

```mermaid
sequenceDiagram
    participant C as Store Client
    participant M as 活动 Master
    C->>M: BatchPutStart，传入 K1、K2
    M->>M: 逐 key 校验并尝试分配
    M-->>C: 按输入位置返回 K1 的描述符、K2 的错误
    C->>C: 仅对得到新分配的项执行相应传输
    C->>M: 按结果与副本类型分组 BatchPutEnd 或 BatchPutRevoke
    C->>M: BatchGetReplicaList，查询 K1、K2
    M-->>C: 各自的描述符、租约或错误
    C->>M: BatchRemove，删除 K1、K2
    M-->>C: 逐 key 返回成功、租约冲突或其他错误
```

批量写的包装层校验参数后逐 key 调用 `PutStart`。一个 key 的失败不会回滚之前已分配的其他 key；Client 按各项传输结果分组结算。批量删除先取得一份可保留资源的客户端集合和本批时间，再逐 key 获取写锁，检查失效句柄、删除资格，按输入位置返回结果。HA 模式下通过检查的项各自进入带回调的删除路径。下面的简化伪代码展示的是结果粒度。[批量写准入](src/rpc_service.cpp#L576) · [客户端批量收尾](src/client_service.cpp#L3362) · [批量删除](src/master_service.cpp#L7662)

```text
for i, key in keys:
    在 key 对应的 guard 下处理它
    results[i] = 该 key 的结果
return results
```

### 全量清理旧接口与本地磁盘物理重置

`PollRemoveAll(client_id)` 保留在 Master 的 RPC 列表里，读取的是某个已登记本地 SSD 客户端邮箱里的单个布尔位。邮箱的实际操作为 `std::exchange(pending_remove_all_, false)`，因此读取会消耗该标志；查不到客户端登记会得到 `SEGMENT_NOT_FOUND`。即使兼容调用方收到 true，也只证明它消费到了通知，Master 没有通过这个 RPC 确认本地文件删除完成。[旧 RPC](src/master_service.cpp#L8390) · [布尔位读取消费](src/local_ssd/manager.cpp#L107) · [按 client 找邮箱](src/local_ssd/manager.cpp#L347)

```mermaid
sequenceDiagram
    participant C as 调用方
    participant M as Master
    participant S as LocalSsdManager
    participant F as FileStorage
    alt 普通租户对象清理
        C->>M: RemoveAll(tenant, force)
        M->>M: 逐对象检查并删除可清理目录项
        M-->>C: 受理的对象数
    else 旧客户端显式轮询
        C->>M: PollRemoveAll(client_id)
        M->>S: ConsumeRemoveAll
        S-->>M: 返回标志并复位
        M-->>C: 旧邮箱的本次结果
    else 显式物理重置
        C->>F: FileStorage.RemoveAll()
        F->>F: storage_backend.RemoveAll()
    end
```

这三种操作的作用范围不同。当前普通 `RemoveAll` 在对象级执行检查，租户版本只遍历目标 namespace；当前 FileStorage 周期心跳处理卸载、提升与本地盘水位，常规路径并不轮询旧邮箱。显式 `FileStorage::RemoveAll()` 会调用底层存储的物理重置，影响共享该磁盘后端的各租户。因此不能从一次租户级 `RemoveAll` 的返回计数推断 SSD 已被整盘擦除，也不能把旧邮箱画在每次业务批量删除的执行路径上。[租户级 RemoveAll](src/master_service.cpp#L7632) · [当前心跳与物理重置](src/file_storage.cpp#L979)

`RemoveByRegex` 先编译 ECMAScript 正则，用 `regex_search` 选取匹配子串的 key；`RemoveAll` 复用同一个租户扫描器并省去匹配谓词。扫描第一遍保留带对象身份的候选引用，第二遍逐项取写 guard，复核该引用和删除条件。期间被并发替换的新对象不会被旧候选误删。受管权重组或有保护条件的对象可以跳过，返回值累计实际接受删除的数量。需要发租户清空事件时，还会检查扫描期间的 epoch，避免对刚有新写入的租户误发通知。[正则入口](src/master_service.cpp#L7546) · [两遍扫描与引用](src/master_service.cpp#L7505) · [清空事件](src/master_service.cpp#L7632)

## 节点与副本的后台管理

下面的流程大多由心跳、队列或后台扫描推进。读图时可以跟踪两种身份：任务由 task ID 标识，具体要修改或释放的资源由 client、段或 replica ID 标识。

### 心跳、失联与下线清理

Master 为每个已登记 client 保存一个存活记录。超过 `client_active_ttl_sec` 后，监控线程把它从 `ACTIVE` 改为 `SUSPECTED`，从进入该状态的时刻再计算 `client_suspicion_ttl_sec`。在怀疑期，Master 暂停向它派发新任务，普通内存副本也因 owner 暂停服务而退出可读列表，已有资源仍保留。一次被接受的 Ping 可以使它恢复。未恢复的节点随后进入 `OFFLINE`，这一份存活记录进入终态。[状态机](include/client_liveness.h#L145) · [副本可读条件](src/master_service.cpp#L4675) · [两种任务准入检查](src/master_service.cpp#L10877)

```mermaid
sequenceDiagram
    participant B as 存储客户端
    participant M as 活动 Master
    participant W as 下线清理线程
    B->>M: Ping(client_id)
    M-->>B: view_version 与 OK 或 NEED_REMOUNT
    M->>M: 第一段 TTL 到期，标记 SUSPECTED
    alt 怀疑期内再次观察到客户端
        B->>M: Ping
        M->>M: 恢复 ACTIVE
    else 第二段 TTL 到期
        M->>M: 标记 OFFLINE，安排撤出所拥有的段
        M->>W: 提交 ClientOffboardingJob
        W->>M: 清理归属于该记录的副本并完成卸载
    end
```

`Ping` 同时判断当前 Master 是否已认可该 client 的资源登记，返回 `NEED_REMOUNT` 时，Client 异步上报当前内存段。进入 OFFLINE 后，清理线程按 owner 移除已完成的内存/本地盘副本，检查是否还有关联的 `PROCESSING` 副本，注销本地 SSD 并提交段卸载。有未决工作或失败时会重试。因此“查询已经跳过该节点”与“目录和容量统计已经清理完”可能发生在不同时间。大量节点同时失联时，遍历 namespace 寻找关联副本也会消耗活动 Master 的 CPU。[Ping 判定](src/master_service.cpp#L8196) · [下线工作](src/master_service.cpp#L2646) · [重试](src/client_offboarding.cpp#L127) · [异步重挂载](src/client_service.cpp#L5680)

读 Ping 的返回表达式可以看到，Master 同时检查本次心跳是否被接受，以及 client 是否已经进入已确认集合。[源码](src/master_service.cpp#L8213)

```cpp
const ClientStatus client_status =
    observation_accepted && ok_client_.contains(client_id)
        ? ClientStatus::OK
        : ClientStatus::NEED_REMOUNT;
return PingResponse(view_version_, client_status);
```

### 主动卸载与优雅卸载

普通内存段有两种退出时机。立即卸载的 `PrepareUnmountSegment` 先从候选分配器和 host 索引移除该段，再使已发往这个段的 buffer 句柄失效。Master 随后直接清理失效句柄，或在开启相应模式时安排异步清理，最后提交段卸载并更新计量。即使对象目录里还有旧副本条目，此后的查询也会通过句柄有效性检查过滤它。因此“在 map 中找到记录”和“仍能把这条记录返回给读者”是两个判断。[立即卸载](src/master_service.cpp#L2821) · [撤销分配与 buffer 有效性](src/segment.cpp#L456)

```mermaid
sequenceDiagram
    participant C as 存储客户端
    participant M as Master
    participant T as 本地 TE
    alt 优雅卸载
        C->>M: GracefulUnmountSegment(id, grace_period_ms)
        M->>M: 核对归属，停止新分配，安排截止时间
        M-->>C: 已受理优雅卸载
        M->>M: 截止后执行普通卸载
        C->>M: 查询段状态，确认已经移除
    else 立即卸载
        C->>M: UnmountSegment(id)
        M->>M: 使句柄失效，安排清理，提交卸载
        M-->>C: 返回卸载结果
    end
    C->>T: unregisterLocalMemory(base)
```

优雅卸载的第一阶段只关闭新分配，保留原 buffer 的有效期，其他存活条件仍满足时，已有副本在宽限期内可以继续服务。首次 RPC 成功表示已安排截止时间。客户端确认段已移除后撤销 TE 注册。宽限期给已有访问留出完成机会；自动把对象迁移到别处需另走复制、迁移或 drain 流程。[优雅卸载调度](src/master_service.cpp#L2884) · [区别于立即失效的操作](src/segment.cpp#L509) · [客户端释放注册](src/client_service.cpp#L4153)

优雅卸载的第一阶段摘除放置索引并改段状态，已有描述符能否继续读取还取决于其资源有效性。[源码](src/segment.cpp#L516)

```cpp
registration->SetAllocatable(false);
RemoveHostSegment(segment_manager_->segments_by_host_, segment);
// Set the segment status to GRACEFULLY_UNMOUNTING
mounted_segment.status = SegmentStatus::GRACEFULLY_UNMOUNTING;
```

### 复制与迁移，从排队到副本提交

通用任务有两个不同的完成点。通过 `CreateCopyTask` 或 `CreateMoveTask` 得到 ID，只表示 Master 已经把工作分派给源节点。Master 的任务表按 ID 记状态，并按 client 维护待执行队列和执行中集合。存储客户端独立轮询 `FetchTasks`，本地工作线程才会执行 Copy/Move。调用方也能直接调用 Client 的 Copy/Move，此时从下面的 Start 步骤进入。[任务创建](src/master_service.cpp#L10627) · [任务出队](src/task_manager.cpp#L56) · [客户端轮询与执行](src/client_service.cpp#L5434)

```mermaid
sequenceDiagram
    participant A as 发起方
    participant M as Master
    participant B as 源节点客户端
    participant D as 目标节点内存
    A->>M: CreateCopyTask 或 CreateMoveTask
    M-->>A: task_id
    B->>M: FetchTasks
    M-->>B: 任务及源段、目标段
    B->>M: CopyStart 或 MoveStart
    M-->>B: 源描述符与待写目标描述符
    B->>D: 按 slice 对需要写入的目标执行 TransferWrite
    alt 成功
        B->>M: CopyEnd 或 MoveEnd
    else 失败
        B->>M: CopyRevoke 或 MoveRevoke
    end
    B->>M: MarkTaskToComplete 上报最终结果
```

Start 阶段在对象记录上保留源副本引用并记下本次任务的目标 ID，使源在搬运期间受保护。当前客户端执行路径要求源副本在本机内存，可直接将该 buffer 切成 slices。Copy 成功后保留源；Move 成功后使目标接替源，普通路径延后释放源的空间，启用 HA 与 OpLog 的路径还通过持久化回调处理源回收。传输失败会尝试撤销本次目标。客户端只对 `NO_AVAILABLE_HANDLE` 在任务允许次数内重试。排查时要分别看租户/key 的副本状态和 task ID 的状态，任务完成回报本身也可能失败。[复制 Start](src/master_service.cpp#L6599) · [执行与撤销](src/client_service.cpp#L4548) · [迁移提交](src/master_service.cpp#L7263) · [任务结果回报](src/client_service.cpp#L5533)

副本提交以后，执行者另用任务 ID 给调度器结单。丢失这一回复时，需要按 task ID 与业务 key 分别查证。[源码](src/client_service.cpp#L5534)

```cpp
TaskCompleteRequest complete_request;
complete_request.id = assignment.id;
complete_request.status = TaskStatus::SUCCESS;
complete_request.message = "Task completed successfully";
auto complete_result =
    master_client_.MarkTaskToComplete(complete_request);
```

### 整段排空与迁移作业

当 B 要退出但仍承载对象时，可以通过管理接口提交 drain job。单次 Move 处理一个对象副本，drain job 则跨租户枚举源段上的副本、分批创建 Move 任务，最后再扫描目录判定源段是否真正为空。一个作业可以跨越多个调度轮次。[管理入口](src/master_admin_service.cpp#L901) · [创建作业](src/master_service.cpp#L10961)

```mermaid
sequenceDiagram
    participant A as 管理客户端
    participant M as 作业调度线程
    participant D as 段和对象目录
    participant B as 迁移执行客户端
    A->>M: CreateDrainJob
    M->>D: 将源段置为 DRAINING，登记作业
    M-->>A: 返回 job ID
    loop 作业还有待迁移副本
        M->>D: 找源段上的 key，再逐 key 复核并选目标
        M->>M: 按可用并发名额 CreateMoveTask
        B->>M: 领取、执行 Move，汇报结果
    end
    M->>D: 再扫描源段是否仍被引用
    M-->>A: QueryDrainJob 可查成功、阻塞或失败进度
```

创建阶段修改任一源段失败，会把已修改的段恢复为 `OK`。调度阶段先取候选 key，再重新查对象；活跃租约、硬固定、未完成副本或在途复制都可能暂时阻塞某个单元。目标选择跳过已有同一对象副本的段和不可分配段，在候选中比较利用率。代码的关键调用是 `CreateMoveTask(plan.key, plan.tenant_id, plan.source_segment, plan.target_segment)`。因此并发上限限制的是同时进行的迁移，查找整个源段相关对象的目录遍历仍会消耗 Master CPU。没有在途任务后，调度器再次扫描，确认源段无残余引用才标 `DRAINED`。取消也受约束，已经有活动子任务时不会立即取消。[候选与目标](src/master_service.cpp#L11080) · [扫描与派单](src/master_service.cpp#L11165) · [完成复核](src/master_service.cpp#L11323) · [取消条件](src/master_service.cpp#L11036)

### 内存池回收与租户配额

Master 管的是两种不同的预算。段 allocator 记录存储池里还有哪些地址可用。启用多租户时，租户账户约束一个租户可以占用的内存副本字节。新写入路径先执行 `Grow(value_length × replica_num)`，预扣通过才尝试分配实际副本；写锁释放时再按照实际结果结算。租户达到上限会返回 `TENANT_QUOTA_EXCEEDED`，即使全局池里还有剩余空间。[新写入准入](src/master_service.cpp#L5217) · [租户预扣](src/tenant/quota_policy.cpp#L180)

```mermaid
sequenceDiagram
    participant C as 写入客户端
    participant M as Master 写入处理
    participant Q as 租户配额
    participant E as Master 淘汰线程
    C->>M: PutStart
    opt 开启多租户策略
        M->>Q: 尝试预扣本次内存副本字节
        Q-->>M: 准入或 TENANT_QUOTA_EXCEEDED
    end
    M->>M: 准入后从段分配器申请空间
    E->>E: 检查池水位或分配失败信号
    E->>Q: 维护各租户自己的水位
    E->>E: 查淘汰索引，持 key 写锁复核并执行回收
```

回收在后台进行。池用量超过全局高水位或分配失败请求回收时，Master 触发池级淘汰；租户自己的水位检查单独执行，即使全局尚有空间也能触发。淘汰器按索引取候选后，在 key 锁内重新验证当前对象。硬 pin 或有效读租约阻止淘汰，可回收的普通内存副本还要求可读且引用计数为零。移走内存副本后，若对象仍有有效的冷副本，其目录可以保留。单台 Master 的进程 RSS 与这里的受管池水位需要分开采样。[后台触发](src/master_service.cpp#L9669) · [租户级回收](src/tenant/quota_policy.cpp#L299) · [复核候选](src/eviction/evictor.cpp#L135) · [内存副本条件](src/master_service.cpp#L4685)

对象通过租约等条件检查后，单个内存副本还要满足下面的回收条件。在途任务保留的引用会阻止它通过最后一项。[源码](src/master_service.cpp#L4685)

```cpp
bool MasterService::IsEvictableMemoryReplica(const Replica& replica) const {
    return replica.is_memory_replica() && IsReplicaReadable(replica) &&
           replica.get_refcnt() == 0;
}
```

### 遗留写入的回收与地址复用

写入者可能在收到 `PutStart` 后失联。此时 Master 已经给出可写地址，无法从“没有收到 `PutEnd`”判断客户端或传输设备是否仍会写这个地址。实现区分 `put_start_discard_timeout_sec` 和更长的 `put_start_release_timeout_sec`，启动时会校验后者大于前者。对于只有未完成副本的旧 Put，后来同 key 的 Put 在 discard 窗口内会遇到已存在；超过 discard 窗口后可以替换旧记录，把旧句柄放进延迟回收列表。[超时配置约束](src/master_service.cpp#L619) · [同 key 再次写入](src/master_service.cpp#L5437)

```mermaid
sequenceDiagram
    participant A as 原写入者
    participant M as Master
    participant B as 后来的写入者
    participant E as 回收线程
    A->>M: PutStart
    M-->>A: PROCESSING 副本的地址
    alt 超过 discard 阈值后同 key 再写且旧副本均未完成
        B->>M: PutStart
        M->>M: 撤下旧记录，将旧句柄留至 release 截止
        M-->>B: 新写入的分配结果
    else 后续没有写请求
        E->>M: 取 Namespace 的 InFlightKeys
        M->>M: 过 release 阈值后处理遗留 PROCESSING 副本
    end
    E->>M: 释放已到期的延迟回收条目
```

后台扫描从 namespace 的进行中 key 集合开始，再逐个取得当前对象的写锁，防止根据过期工作清单直接修改已完成或被替换的对象。它按 release 阈值处理已放弃的写，只选本次仍为 `PROCESSING` 的副本，保留已有 `COMPLETE` 副本；涉及已有完整副本且开启 OpLog 时，部分清理要等持久化回调。逻辑上替换 key、停止向读者暴露旧状态、允许 allocator 复用旧地址，具备不同的发生条件。[按当前对象清理](src/master_service.cpp#L9768) · [释放过期句柄](src/master_service.cpp#L10009)

扫描取得清单后，任务可能已经结束。因此循环在写 guard 下重新检查进行中标记，再碰副本。[源码](src/master_service.cpp#L9780)

```cpp
const auto keys = ns.InFlightKeys();

for (const auto& key : keys) {
    MetadataAccessorRW accessor(this, ObjectIdentity{tenant_id, key},
                                MetadataAccessorRW::AsIs{});
    if (!accessor.InProcessing()) {
        continue;
    }
```

### 从内存卸载到本地 SSD

开启 SSD 卸载时，磁盘持有者先通过 `MountLocalDiskSegment` 登记能力。Master 可以在写入完成时安排卸载，也可以按配置在淘汰时安排，保存 source replica ID、任务信息和相应引用。磁盘节点运行的 `FileStorage` 使用独立的 `OffloadObjectHeartbeat` 领取工作。这条通道承载存储层的决策，客户端存活仍由 Store 的 `Ping` 刷新。[磁盘节点初始化](src/file_storage.cpp#L166) · [写入后的卸载](src/master_service.cpp#L5627) · [淘汰时的卸载](src/eviction/offloading_reclaimer.cpp#L34) · [FileStorage 心跳](src/file_storage.cpp#L858)

```mermaid
sequenceDiagram
    participant M as Master
    participant F as 磁盘节点 FileStorage
    participant D as 本地 SSD 后端
    F->>M: MountLocalDiskSegment
    M->>M: 为对象挂上卸载任务并保留源引用
    F->>M: OffloadObjectHeartbeat
    M-->>F: 待卸载对象及归属租户
    F->>D: 准备对象数据并执行 BatchOffload
    F->>M: NotifyOffloadSuccess 批量上报逐项结果
    M->>M: 对成功项发布磁盘副本，处理任务与源引用
```

写盘由磁盘后端完成。Master 收到结果后才为成功项登记 `LOCAL_DISK` 副本，记录持有者、大小、访问端点与状态。失败项通过同一回报入口释放相应任务/源引用，跳过磁盘副本登记。在开启卸载的模式下，Master 在更新对象时复核本地磁盘段是否仍挂载，防止下线节点的迟到回报重新发布旧副本。若磁盘段登记随 Master 重启而消失，SSD 客户端支持重挂载后扫描存储索引，再向 Master 补报本地确实存在的对象。[执行写盘](src/file_storage.cpp#L675) · [逐项处理结果](src/master_service.cpp#L8461) · [磁盘重登记](src/file_storage.cpp#L924) · [扫描并补报](src/file_storage.cpp#L1544)

这里调用的是磁盘持有者自己的存储后端。桶完成回调报告已写入对象，另一个回调负责上报被磁盘后端淘汰的旧 key。[源码](src/file_storage.cpp#L675)

```cpp
auto offload_res = storage_backend_->BatchOffload(
    host_batch_object, bucket_complete_handler,
    [this](const std::vector<std::string>& evicted_keys) {
        return NotifyEvictedDiskReplicas(evicted_keys);
    });
```

SSD 总容量有独立的上报入口。初始化时，磁盘节点在挂载成功后按配置调用 `ReportSsdCapacity`，重新登记时也可补报。Client 初始化则通过 `GetStorageConfig` 取得 Master 提供的存储配置。这两类调用改变或读取节点级信息，逐对象位置信息来自各副本的发布与回收。[首次容量上报](src/file_storage.cpp#L178) · [重挂后的上报](src/file_storage.cpp#L931) · [读取存储配置](src/client_service.cpp#L1217)

### SSD 命中提升与主动预取

一个对象可能只有本地盘副本。开启 `promotion_on_hit` 时，查目录仍返回当时可读的副本；Master 在释放本次查询的 key 锁后，根据访问热度和准入条件决定是否排队提升。磁盘持有者以 `PromotionObjectHeartbeat` 取任务。主动预取从另一入口进入，执行端以 `RegisterPrefetchTask` 先登记该 key，再直接驱动加载。两者最终共用相同的目标分配、传输和提交路径。[读后的动作](src/master_service.cpp#L4838) · [提升准入](src/master_service.cpp#L9052) · [预取入口](src/ssd_prefetcher.cpp#L99)

```mermaid
sequenceDiagram
    participant C as 读客户端
    participant M as Master
    participant F as SSD 持有者
    participant D as 目标内存
    alt 命中驱动的提升
        C->>M: GetReplicaList
        M->>M: 满足热度和准入条件时排队
        F->>M: PromotionObjectHeartbeat 取任务
    else 主动预取
        F->>M: RegisterPrefetchTask
    end
    F->>M: PromotionAllocStart
    M-->>F: 本次 PROCESSING 内存副本描述符
    F->>F: 从本地盘读取到 staging buffer
    F->>D: PromotionWrite
    F->>M: NotifyPromotionSuccess 或 NotifyPromotionFailure
```

Master 把新分配的副本 ID 记入该对象的 promotion task。磁盘持有者 `BatchLoad` 后通过 TE 写入目标内存，成功通知精确提交该 ID。即使同一个 key 同时有其他进行中的内存操作，也不会错把另一份副本标成完成。分配或传输失败会尝试撤销任务；主动预取遇到 DRAM 压力时停止后续 key 并进入冷却。业务侧因而可能先读到磁盘副本，再在后续查询中看到可读内存副本。[目标身份](src/master_service.cpp#L9416) · [加载、传输与确认](src/file_storage.cpp#L1143) · [预取退避](src/ssd_prefetcher.cpp#L121)

Master 在返回新描述符前保存分配 ID，并从此时重新计算传输阶段的超时。晚到的成功或失败通知据此定位暂存副本。[源码](src/master_service.cpp#L9442)

```cpp
promotion_task->alloc_id = new_id;
promotion_task->start_time = std::chrono::system_clock::now();
return PromotionAllocStartResponse{std::move(desc)};
```

### 写入者显式清理指定段上的副本

`batch_replica_clear(keys, segment_name)` 是由调用方显式发起的 Store API。RealClient 在 RPC 中附上自己的 client ID。Master 在解析有效租户后，对每个 key 分别获取写访问权，校验 `metadata.client_id == client_id`，并检查对象读租约已过期。这里对照的是对象记录的写入方身份；一台机器拥有底层存储段，并不足以清理其他写入者的对象。[API 调用](src/real_client.cpp#L9231) · [身份与租约检查](src/master_service.cpp#L4443)

```mermaid
sequenceDiagram
    participant C as 写入者客户端
    participant M as Master
    participant N as 对象目录
    C->>M: BatchReplicaClear(keys, my_client_id, segment_name)
    loop 逐 key
        M->>N: 检查对象写入方和读租约
        alt 段名为空且所有副本完成
            M->>N: 清理整个对象
        else 指定段且存在已完成的匹配副本
            M->>N: 清理该段上的匹配副本
        else 条件不满足
            M->>M: 跳过当前 key
        end
    end
    M-->>C: 返回实际受理清理的 key 列表
```

**匹配规则的伪代码**：`match = replica.complete && segment_name in replica.segment_names`。若给出段名，其他段上的副本可继续存在；若所有有效副本都已清空，普通路径随之删除对象目录项。未找到、租约仍活跃、写入方不匹配等情况会跳过，批次可部分成功。启用 HA 和 OpLog 时，Master 对目标 ID 标记移除，根据剩余副本选择 `PUT_END` 或 `REMOVE` 记录，并在持久化回调中完成清理。返回列表不能用于推断最后一个回调的完成时刻。[空段名分支](src/master_service.cpp#L4491) · [按段选择与日志](src/master_service.cpp#L4543) · [清理结果](src/master_service.cpp#L4621)

### 磁盘读失败后的条件校正

对 `LOCAL_DISK`，读取方可能持有一个已经过时的描述符。本版本的读失败修复路径把 key、查询当时解析出的租户以及副本 ID 发给磁盘持有者进行核验。持有者可以确认文件存在、确认文件缺失，或报告无法判断。只有能证明对应范围的文件缺失时，它才以自己的 client ID 调用 `EvictDiskReplicaIfCurrent`。重读端可以重新查目录，从而看见已经替换该副本的新位置。[读取方验证请求](src/real_client.cpp#L3974) · [持有者核对租户范围](src/real_client.cpp#L9429)

```mermaid
sequenceDiagram
    participant C as 读取客户端
    participant F as 磁盘持有者
    participant M as Master
    C->>F: verify_disk_replica(key, scope, replica_id)
    F->>F: 查本地文件，核对租户范围
    alt 确认底层文件缺失
        F->>M: EvictDiskReplicaIfCurrent(key, LOCAL_DISK, expected_id)
        M->>M: 持 key 写锁，先核对类型、owner 和预期 ID
        M-->>F: 条件满足则 true，已换副本则 false
    end
    F-->>C: 返回核验结果，供重试或重查
```

**条件判断的伪代码**：`if no_current_match(type, owner, expected_id): return false`。实现对 LOCAL_DISK 先要求指定 ID 仍属于报告方该类型的副本，再执行按 owner 和类型的移除；对 KVCS 模式的 DFS，实际移除谓词还限定精确 ID。KVCS 客户端读取返回 `OBJECT_NOT_FOUND` 且查询结果带有已解析租户时，可以直接发 DFS 条件清理。SSD 自己按水位淘汰已知文件走另一条路径：`FileStorage` 将淘汰的 key 按租户分组，调用 `BatchEvictDiskReplica(..., LOCAL_DISK)` 上报。故障校正与容量淘汰的证据来源、调用方和前置条件各不相同。[条件检查与移除谓词](src/master_service.cpp#L6454) · [KVCS 缺失校正](src/client_service.cpp#L5295) · [主动淘汰上报](src/file_storage.cpp#L775)

## 策略与可选功能

同一份对象目录还服务租户策略、冷热层级和模型权重。各节分别说明所需配置、请求入口，以及 Master 作出决定之后由谁执行。

### 租户配额变更与写入准入

同一租户有两份性质不同的信息：管理员设置的配额策略可以保存在文件或 etcd，已用字节由 Master 随对象变化在内存中记账。以调大租户 T 的配额后写一个新 key 为例，策略写入、有效配额重新计算和本次对象预留是三个步骤。[管理入口](src/master_admin_service.cpp#L1275) · [策略存取](src/tenant/quota_policy_store.cpp#L413)

```mermaid
sequenceDiagram
    participant A as 管理客户端
    participant M as 配额管理器
    participant P as 文件或 etcd
    participant S as Master 对象目录
    A->>M: 更新 T 的配额
    M->>P: Save 集群策略
    P-->>M: 保存成功
    M->>M: 根据当前可分配容量重算有效配额
    S->>M: Grow 检查 T 并预留本次字节
    alt 在预算内
        S->>S: 分配并发布对象，释放写 guard
        S->>M: OnWriteRelease 按实际内存副本结算
    else 超过预算
        M-->>S: TENANT_QUOTA_EXCEEDED
    end
```

`UpsertPolicy` 持策略锁构建候选策略，先执行实际语句 `auto save_result = policy_store_->Save(policy);`，保存成功才 `ApplyPolicies(policy);`。后者用当前可分配容量计算有效配额。删除租户策略还有额外的并发约束：先检查账户能否停用，再查该租户是否仍有对象；检查或持久化失败会恢复旧策略。[变更顺序](src/tenant/quota_manager.cpp#L56) · [删除失败恢复](src/tenant/quota_manager.cpp#L103) · [有效配额计算](src/tenant/quota_manager.cpp#L161)

进入写路径后，`OnGrow` 调用 `account.BeginWrite()` 和 `account.TryCharge(bytes)`。写 guard 释放时再以实际留下的内存副本结算，预留过多可以退还。于是“集群还有空闲空间”和“租户还能写入”是两个不同的判断。普通配额不足会拒绝本次写，后续后台回收或配额调整才可能改变重试结果。[预留和拒绝](src/tenant/quota_policy.cpp#L180) · [释放 guard 后结算](src/tenant/quota_policy.cpp#L223)

### 软固定的提交、管理更新与到期清理

soft pin 表示希望对象在一段时间内被优先保留。一次读取得的 read lease 则保护已经交给读者的描述符。Master 分开维护两个期限。硬固定和未到期的读租约是内存回收的前置检查，软固定还受淘汰策略及是否允许回收软固定对象的配置影响。[对象保护状态](include/object_metadata.h#L149) · [回收前置条件](src/eviction/evictor.cpp#L158) · [配置](conf/master.yaml#L10)

```mermaid
sequenceDiagram
    participant A as 写入或管理客户端
    participant M as MasterService
    participant K as 对象和期限索引
    A->>M: PutStart 附 soft pin 请求
    M->>K: 验证 TTL，将动作挂在本次写入上
    A->>M: PutEnd 提交首份副本
    M->>K: 提交待处理动作并同步期限索引
    A->>M: 管理 API 更新现有 key 的 soft pin
    M->>K: 逐 key 更新期限
    M->>K: 清理到期条目时复核当前状态
```

写请求带有 `PRESERVE`、`ENABLE` 或 `DISABLE`。只有 `ENABLE` 接受 TTL，超过上限返回参数错误。源码在首次产生完成副本的分支调用 `metadata.CommitPendingSoftPin(std::chrono::system_clock::now())`。这样在 `PutStart` 到字节传输完成之间，待提交的 pin 动作也有明确归属。管理接口则可逐 key 调整现有对象。期限索引给后台线程提供到期候选，线程重新定位对象、复核现有截止时间，避免把排队期间已经续期的 pin 清掉。[请求解析](src/master_service.cpp#L2365) · [写入确认](src/master_service.cpp#L5599) · [批量更新](src/master_service.cpp#L2397) · [到期清理](src/master_service.cpp#L2475)

### 热点读触发动态内存副本

普通读先返回可读副本信息并续租。启用动态复制时，符合条件的成功读还会在释放 key 读 guard 后记录热度。这样耗时的选段与复制不必在原查询的 key 读锁内完成。示例配置关闭动态复制，`observe` 记录本会提交的提案，`enforce` 才会将达到门槛的 key 送入后台队列。[查询与后续动作](src/master_service.cpp#L4759) · [模式与入队](src/dynamic_replication_controller.cpp#L154) · [默认配置](conf/master.yaml#L33)

```mermaid
sequenceDiagram
    participant C as 读取方
    participant M as 活动 Master
    participant D as 热点复制控制器
    participant B as 源副本拥有者
    C->>M: GetReplicaList
    M->>D: 释放 key 读 guard 后记录访问
    M-->>C: 可读副本与租约
    D->>M: enforce 模式下提交热点 key
    M->>M: 重新查对象，检查热度、版本、冷却与在途任务
    M->>M: 选目标并登记带 lease 的复制任务
    B->>M: FetchTasks 后调用 DynamicReplicaCopyStart
    M->>M: 验证源 owner、lease、版本与目标
    B->>M: 完成传输后 End，失败时 Revoke
```

这里的“增副本”有两层门槛。提案处理时，Master 在对象写 guard 下重新核对是否已有在途任务、是否处于冷却期、当前版本与可读源是否满足条件；随后将复制任务交给源副本拥有者。执行时又调用 `dynamic_replication_.ValidateCopyStartLocked(...)`，并核对 `source_client != client_id`，不匹配就拒绝。前一次观测只表明“当时值得复制”，不能授权客户端稍后复制一个已变化的版本。普通客户端读取无需等待此次复制结束。[提案复核与发任务](src/master_service.cpp#L8913) · [绑定源拥有者](src/master_service.cpp#L9009) · [执行前复核](src/master_service.cpp#L10600)

### NoF 段的挂载、探测与摘除

NVMe-oF 存储资源可以由独立的 `NoFRegisterClient` 登记。它把传输地址、服务端口、NQN、传输类型和 namespace ID 编入 `te_endpoint`，连同 UUID、基址与容量组成 `NoFSegment`。Master 为可用范围注册 NoF allocator，普通写入仅在配置要求 NoF 副本时才从这里分配。一个处于正常状态的同端点即使以新 UUID 再次登记，也可作为重复挂载返回成功。该确认表示资源已登记；探测和业务 I/O 在后续分别执行。未编译 `USE_NOF` 时，挂载 RPC 返回 `UNAVAILABLE_IN_CURRENT_MODE`。[注册端](src/ssd_register_client.cpp#L27) · [挂载确认](src/master_service.cpp#L1129) · [去重与 allocator](src/segment.cpp#L835) · [写时分配](src/master_service.cpp#L5019)

```mermaid
sequenceDiagram
    participant R as NoF 注册客户端
    participant M as Master 与 NoF 段管理器
    participant P as Master 探测线程
    participant T as NVMe-oF 目标
    R->>M: MountNoFSegment，提交端点和可分配范围
    M-->>R: 登记成功或已挂载
    P->>T: 对该端点发 ProbeSegment，带单次超时
    alt 目标响应
        T-->>P: 成功
        P->>P: 更新最近成功时间，清零连续失败计数
    else 探测失败且离上次成功已超过容忍窗口
        P->>M: PrepareUnmountSegment
        M->>M: 清失效句柄，再 CommitUnmountSegment
    end
    opt 人工发起卸载
        R->>M: 按端点查询，再按 owner 和 segment ID 卸载
    end
```

区分三个时间量有助于解释为什么探测失败一次后仍可能看见该段。单次超时限制一次探测的等待时间；探测间隔控制下次检查；摘除依据的是**距最近一次成功的实时时长**。即使参数叫 failures threshold，代码用的是下面的时间比较。若段已经不存在或正处在不允许卸载的状态，自动摘除分支会跳过此次操作。[默认探测实现](src/master_service.cpp#L141) · [失败窗口](src/master_service.cpp#L10569) · [摘除与清理](src/master_service.cpp#L10382) · [主动卸载](src/ssd_register_client.cpp#L90)

```text
容忍时长 = 探测间隔 × nof_heartbeat_failures_threshold
本次探测失败且 now - 最近成功时间 >= 容忍时长 → 尝试摘除
```

### DFS 副本的放置、文件 I/O 与空间回收

请求带 `dfs_replica_num` 时，普通文件型 DFS 由 Master 端 allocator 分配范围，描述符写明文件路径、偏移、对象长度、对齐长度等。Client 拿到描述符后经 `dfs_storage_backend_->BatchWrite` 写数据；有需要时先把输入暂存到主机内存。普通 Get 选中 DFS 副本后，Client 调用 `BatchRead`。文件型后端按描述符位置执行 I/O。KVCS 有独立分支：Master 构造对象大小及 `shard_idx = -1` 的描述符，客户端走对象存储接口。排查 KVCS 时应按业务 key 追踪数据。[Master 的两种分配](src/master_service.cpp#L5099) · [Client 写](src/client_service.cpp#L3072) · [Client 读](src/client_service.cpp#L5246) · [后端实际分派](src/storage/distributed/distributed_storage_backend.cpp#L648)

```mermaid
sequenceDiagram
    participant C as Store Client
    participant M as 活动 Master
    participant S as 文件或对象存储后端
    C->>M: PutStart，要求 DFS 副本
    M-->>C: 返回 PROCESSING 副本的 DFS 描述符
    C->>S: BatchWrite，提交 key、描述符和数据
    alt 写入成功且整笔写满足提交条件
        C->>M: PutEnd
        M->>M: bucket 模式先 MarkCommitted，再发布副本
        C->>M: 后续 GetReplicaList
        M-->>C: 可读的 DFS 描述符
        C->>S: BatchRead
    else 分配已成功但实际写入失败
        C->>M: 按写入结果撤销未完成的分配
    end
```

逻辑释放一个对象的 DFS 描述符与文件空间真正可重用，取决于 allocator 模式。普通清理逐副本调用 `Free(key, desc)`。immutable bucket 可以整体淘汰；需要保留到指定期限时延迟删文件，物理删除失败时容量仍保留，以便运行时重试。bucket 若在写入时因容量耗尽而需强制回收，先释放 key 锁，再在串行恢复区内重试，仍缺空间才尝试回收后再申请。KVCS 另走容量水位逻辑，当前开启 OpLog 时会跳过其水位淘汰。[普通释放](src/master_service.cpp#L7808) · [bucket 回收及删除失败](src/master_service.cpp#L7943) · [分配失败重试](src/master_service.cpp#L5367) · [KVCS 水位处理](src/master_service.cpp#L8015)

下面用伪代码表示 bucket 写入收尾的错误分支。后端写成功后，Master 仍需完成这一步才能把本次目标副本公布给读者。[bucket 提交点](src/master_service.cpp#L5565)

```text
若 bucket allocator 无法 MarkCommitted(key, descriptor)：
    PutEnd 返回 FILE_WRITE_FAIL
```

### 权重版本导入与整组发布

一个模型版本可能由很多 payload key 加一个 manifest 组成。上层以租户、命名空间、资源、revision 和 weight generation 识别版本。单个对象先按普通 Put 写完，整版还需独立提交，避免调用方把只导入一部分的权重当作完整版本。[版本标识](include/weight_management.h#L76) · [RPC 入口](src/master_service.cpp#L1673)

```mermaid
sequenceDiagram
    participant A as 权重导入方
    participant W as WeightStoreManager
    participant M as 对象目录
    participant L as 可选 OpLog
    A->>W: BeginWeightImport
    W->>W: 推导规范 group ID，记录 IMPORTING
    A->>M: 按该 group 写 payload 与 manifest
    A->>W: CommitWeightImport
    W->>M: SnapshotWeightGroup 并验证成员可读性
    W->>W: 核对 key 集合摘要、数量与逻辑字节数
    opt 启用且支持权重日志
        W->>L: 写权重元数据，等待持久回调
        L-->>W: 允许发布该次变更
    end
    W-->>A: 返回提交结果
```

提交函数先调用 `auto validation = ValidateWeightGroupForCommit(request);`。这段校验要求组中有 `payload_count + 1` 个成员，manifest 类型为 `METADATA`，其他成员为可读的 `WEIGHT`，还重算 payload key 集合的 SHA-256 并核对总长度。这个摘要校验的对象是 **key 集合**。对新变更，未开启 OpLog 可直接发布；开启权重 OpLog 的持久化路径在回调里发布，调用线程用条件变量等结果。这点和普通对象 PutEnd 先可见再异步写日志的语义不同。导入无法继续时还有 `AbortWeightImport` 分支。[开始与提交](src/weight_store_manager.cpp#L162) · [清单校验](src/weight_store_manager.cpp#L268) · [持久化与发布](src/weight_store_manager.cpp#L321) · [等待回调](src/weight_store_manager.cpp#L24)

### 权重版本租约、冷热驻留与删除

权重版本就绪后，使用方可以获取、续租或释放版本级 lease。运维方还可要求整组转热或转冷。`StartWeightResidencyOperation` 返回的是操作记录；当前驻留状态由 Master 根据成员已有的真实副本核对。因此“请求已接受”和“所有成员都达到驻留目标”也有不同的确认点。[版本租约](src/weight_store_manager.cpp#L370) · [接受驻留操作](src/weight_store_manager.cpp#L497)

```mermaid
sequenceDiagram
    participant A as 版本使用方或管理员
    participant W as 权重管理器
    participant R as 后台核对线程
    participant M as 对象与副本目录
    A->>W: Acquire、Renew 或 Release 版本租约
    A->>W: StartWeightResidencyOperation
    W-->>A: 操作 ID 与当前状态
    R->>M: 分批触发成员升温或移除热副本
    R->>M: 再次检查组成员及实际驻留介质
    R->>W: 记录进度，达标后结束操作
    A->>W: QueryWeightOperation 或 DeleteWeightRevision
    W->>M: 满足删除条件时清理组成员
```

这里值得读的是核对条件 `complete && observed_residency == operation->target_residency`，满足它才执行 `PrepareFinishOperation`。降到冷层的请求会预先检查成员是否可读、是否已有冷副本；清理热副本不能丢掉成员的最后可读来源。删除先处理可删除性、过期租约或可取消的操作，发布 `DELETING`，再清理成员；后续核对确认组消失才结束删除。因此，操作进度、对象读租约、版本租约各自回答不同问题。[准备租约](src/weight_metadata_store.cpp#L423) · [驻留核对](src/weight_store_manager.cpp#L613) · [完成条件](src/weight_store_manager.cpp#L715) · [版本删除](src/weight_store_manager.cpp#L786)

### KV 事件的发布、订阅缺口与退订

启用 KV 事件并配置好绑定地址和后端标识后，Master 可把对象在各介质上的可用性通知给外部订阅者。普通 `PutEnd` 会调用 `PublishKvStored`；一次提交按该对象当前介质发布 `BlockStored`。副本变化可用前后介质集合的差异生成 `BlockStored`、`BlockRemoved`；另有租户级 `AllBlocksCleared`。后台线程取队列中的事件组批，以 ZeroMQ PUB 发出空主题、批序号、MessagePack 载荷三帧。Store 写请求不会等待订阅端确认。[Master 提交调用](src/master_service.cpp#L5651) · [按介质生成事件](src/kv_event/kv_event_publisher.cpp#L222) · [三帧及发送计数](src/kv_event/kv_event_publisher.cpp#L473)

```mermaid
sequenceDiagram
    participant M as 活动 Master
    participant P as KvEventPublisher
    participant C as Conductor 订阅客户端
    participant I as Conductor 索引
    M->>P: 将对象的介质变化排队
    P-->>C: PUB 批次，带序号和事件载荷
    alt 连续收到可处理的批次
        C->>I: 分派并更新该来源的索引
    else 已有上一批，又检测到向前跳号
        C->>C: Mooncake 来源无法回放，标记 stale
        C->>I: 尝试撤回该来源的索引贡献
    else 接收端显式退订
        C->>C: 停止接纳回调，停止订阅线程
        C->>I: 清理该端点的索引状态
    end
```

有界发送队列溢出时丢最老的待发事件，同时主动跳过一个传输序号。每个事件有自己的 `event_id`，订阅端用于检测缺口的是**外层批序号**。从第一批开始接收时没有前序基准；收到后续批次才可能检测到向前跳号。Conductor 的回放支持限定于 vLLM/SGLang 来源。Mooncake 来源出现可检测缺口后会标记 stale，后续消息被丢弃，handler 尝试撤回该来源的索引，不能据此认定历史事件已补回。明确退订在 Conductor 中先把 handler 设为不可用，再于管理锁外停止订阅线程、清理端点索引。退订仅处理订阅与索引，不调用 Store 的对象删除接口。[溢出与跳号](src/kv_event/kv_event_publisher.cpp#L296) · [回放适用范围](../mooncake-conductor/src/zmq/zmq_client.cpp#L195) · [缺口处理](../mooncake-conductor/src/zmq/zmq_client.cpp#L294) · [撤回索引](../mooncake-conductor/src/kvevent/event_handler.cpp#L344) · [退订顺序](../mooncake-conductor/src/kvevent/event_manager.cpp#L931)

```text
发送端队列已满 → 丢弃最早待发事件，传输序号额外递增
接收端已见过上一批且 seq > last_live_seq + 1 → 检测到缺口
```

## 领导权与目录恢复

两阶段发布以 etcd 为例。三种后端的选主差异、备机最终追赶和故障确认语义，见 [Master 选主与高可用源码详解](master-ha-deep-dive.zh-CN.md)。下文先跟随一个 Master 从候选变成可发现的活动节点，再沿一条目录变更观察它如何进入后端、在备机重放，以及原地址何时重新可读。

### 选主、就绪发布与失主退出

以 etcd 为协调器。候选 Master 成功创建带租约的 `master_view` 时取得领导权。起初键值是带 owner token 的预热标记，其他候选者不能抢占同一个键，通过 HA 发现的 Client 此时也取不到业务地址。候选者在追赶前开始续约，避免长时间恢复耗尽租期。启用 OpLog 时，它还要认领新的生产者任期，阻止旧主任期的日志事务继续提交。[预热视图](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L197) · [续约与认领任期](src/ha/leadership/master_service_supervisor.cpp#L625)

```mermaid
sequenceDiagram
    participant S as 候选 Master
    participant E as etcd
    participant C as HA Store Client
    S->>E: 创建带租约的预热标记，启动续约
    opt 启用 OpLog
        S->>E: 认领 producer_view
        S->>S: 追赶已持久化日志并恢复目录
    end
    S->>S: 注册 RPC 和失主回调，启动监听
    S->>E: 条件更新 master_view，保留租约
    C->>E: 读取或监听就绪视图
    C->>S: 连接视图中的业务地址
    opt 收到失主通知
        S->>S: 停止监听，排空工作线程，停止日志写入器
    end
```

就绪发布的条件可概括为下面的伪代码。只有仍持有预热标记的节点才能公布地址。若发布失败，Supervisor 会关闭刚启动的监听。任期内收到失主通知时，也会先把服务标为不可用并停止监听，随后排空工作线程、停止写入器并清理本届任期。只开 HA 而关闭 OpLog 时，备用控制器可以参与接管，旧主内存里的对象目录没有这条复制路径。通过领导权发现配置启动的客户端会另开监测线程观察视图变化，连上新地址后恢复发送业务请求。排查切主耗时时，应分别记录候选人取得租约、公布就绪地址和客户端连上新主三个时间点。[就绪事务](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L293) · [失主回调](src/ha/leadership/master_service_supervisor.cpp#L884) · [退出顺序](src/ha/leadership/master_service_supervisor.cpp#L1023) · [备用控制器选择](src/ha/standby_controller.cpp#L468) · [客户端视图监测](src/client_service.cpp#L867)

```text
if master_view == warming(my_owner_token):
    replace master_view with my_rpc_address, retaining the lease
```

### OpLog 生产与备机回放

启用 HA 与 OpLog 后，并发的业务线程可以提交对象和段的变更。每条变更有操作类型、对象标识和恢复所需的元数据。写入器在锁内分配连续的 sequence ID 并入队，由一个后台写线程取出一段连续记录形成批次。因此，业务线程拿到的序号、后端确认的连续前缀、备节点已应用的序号是三种不同进度。[条目格式](include/ha/oplog/oplog_types.h#L85) · [分配序号与入队](src/ha/oplog/ordered_oplog_writer.cpp#L297) · [组批](src/ha/oplog/ordered_oplog_writer.cpp#L515)

```mermaid
sequenceDiagram
    participant M as Master 业务线程
    participant W as 有序日志写入器
    participant K as etcd 或 Redis
    participant B as 热备节点
    M->>W: 预留位置并提交变更
    W-->>M: 分配 sequence ID
    W->>K: 条件事务写入批次并推进 durable_prefix
    K-->>W: 事务结果
    B->>K: 读裁剪下界、持久前缀及其覆盖的批次
    B->>B: 检查批号和序号，逐条应用
```

主节点写后端的事务可用下面的伪代码表示。同一事务同时写批次和前缀，保证读者看见的新前缀对应一批已写入的记录。备机按自己的游标拉取后续批次，跳过已应用条目，遇到缺口不能直接推进。若游标落在裁剪下界之前，需要从满足下界的基线重建。主节点若在某条变更只入队时故障，备机即使追平后端也可能缺少该条变更。普通内存写返回成功的语义应据此解读。批记录的内容是目录变更，例如一个对象有哪些已提交的副本，不包含这些副本的字节。即使备机已经应用最新序号，读取对象仍依赖对应的存储节点和传输路径。[后端事务](src/ha/oplog/oplog_batch_storage.cpp#L377) · [读取下界](src/ha/oplog/oplog_batch_standby_reader.cpp#L52) · [序号检查](src/ha/oplog/oplog_batch_standby_reader.cpp#L176) · [普通提交的确认点](src/master_service.cpp#L5653) · [持久化的对象字段](src/master_service.cpp#L11795)

```text
compare producer_view == my_view and durable_prefix == prior_prefix
put batches[next_id] = encoded_batch
put durable_prefix = (next_id, batch.last_seq)
```

### 备机快照制作、日志裁剪与加载

当前批日志快照要求同时开启 etcd HA、OpLog 和 OpLog 快照。备机取得独立的维护租约后，以已应用的批次边界捕获状态，向文件系统或 S3 写入段信息、分块对象目录和清单，再向 etcd 发布可供恢复的快照指针。本轮写制品途中失败，已经发布的指针仍指向上一份基线。使用文件系统时，接管主机需要能读到这些制品。快照中对象按块组织，清单描述段文件、对象块及其校验信息。恢复时可以据此校验单个制品，并以快照记录的最后序号衔接其后的日志。这里保存的是备机目录的完整基线。[启用条件](include/ha/snapshot/batch_oplog/config.h#L12) · [捕获与写制品](src/ha/snapshot/batch_oplog/batch_oplog_snapshot_coordinator.cpp#L417) · [条件发布](src/ha/snapshot/batch_oplog/batch_oplog_snapshot_publisher.cpp#L119) · [校验清单与数据块](src/ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.cpp#L211)

```mermaid
sequenceDiagram
    participant B as 制作快照的备机
    participant E as etcd
    participant F as 文件系统或 S3
    participant R as 恢复节点
    B->>E: 取得维护租约
    B->>F: 按已应用批次写快照制品
    B->>E: 发布 latest 并维护 fallback
    opt 具备两个可用的恢复点
        B->>F: 验证 latest 和 fallback 的制品
        B->>E: 条件推进裁剪下界，再删除旧批次
    end
    R->>E: 读取下界及快照指针
    R->>F: 加载满足下界的快照并校验
    R->>E: 从快照之后的批次续放
```

裁剪器以有效 `fallback` 包含的最后批次为候选下界，在验证两份快照后先持久化下界再删旧批次；在两步之间故障最多暂时留下多余历史。恢复方优先尝试 `latest`，制品校验失败可换用满足下界的 `fallback`；基础设施读取错误会返回给上层。没有合格快照时，只有仍允许从零回放且历史连续，才能靠全量日志恢复。选择逻辑可概括为下面的伪代码。[裁剪顺序](src/ha/snapshot/batch_oplog/batch_oplog_pruning_coordinator.cpp#L156) · [基线选择与失败处理](src/ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.cpp#L421)

```text
eligible(snapshot) = snapshot.last_batch >= minimum_required_batch
try latest, then fallback, checking eligibility and artifact integrity
allow full replay only if minimum_required_batch == 0
```

### 目录恢复与内存段重挂载

设日志中保存了节点 B 上 `block-42` 的内存地址及长度。新 Master 可以据此恢复副本记录，但还需要 B 确认仍持有对应地址范围，并让实际分配器把那部分空间记为已占用。恢复阶段会为尚未挂载的内存端点加上等候重挂载标记。即使元数据中副本状态为 `COMPLETE`，查询也会过滤掉这个端点；若同一对象另有可读副本，读请求仍可使用它。如果目录条目还在但全部副本暂时不可读，客户端会收到副本未就绪的错误。这个现象与业务 key 在恢复目录中缺失不同，现场观察时要同时核对错误码和段的重挂载进度。[恢复期句柄与端点](src/master_service.cpp#L3916) · [读可用性条件](src/master_service.cpp#L4654) · [查询错误分支](src/master_service.cpp#L4764)

```mermaid
sequenceDiagram
    participant M as 新 Master
    participant B as B 的 Store Client
    participant T as B 的经典 TE
    M->>M: 恢复对象和段，标记未重挂载的内存端点
    B->>M: Ping
    M-->>B: NEED_REMOUNT
    B->>M: ReMountSegment，提交实际持有的段
    M->>M: 校验范围，导入占用并更换句柄，解除待挂载标记
    M-->>B: 返回重挂载结果
    opt 经典 TE 元数据接口可用
        B->>T: 更新本机段描述并重新发布握手地址
    end
```

对有待修复占用的段，Master 在 `master_state_mutex_` 独占区间内遍历目录，按端点、基址和长度核对副本，再把占用导入实际 allocator，替换对应句柄。成功后清除端点标记，并为受影响对象授予新读租约。即使本次 `ReMountSegment` 返回错误，客户端也会尝试重新发布可用的经典 TE 描述。段描述与握手地址有各自的重试状态。因此，就绪地址已公布、Master 能返回某个内存副本、对端 TE 已能打开该段，可能出现在三个不同的时刻。[段校验与锁](src/master_service.cpp#L1204) · [占用导入](src/master_service.cpp#L1313) · [解除标记与续租](src/master_service.cpp#L1488) · [TE 重发与重试](src/client_service.cpp#L5616)

```cpp
// MasterService::IsReplicaReadable
return replica.is_completed() && replica.is_available() &&
       !IsAwaitingRemount(replica);
```

## 对照源码与分析单机边界

### 同一个 key 的六个观测时刻

以下以使用 etcd HA 并启用 OpLog、单内存副本的一次新写为例。第 3 和第 4 项在不同线程执行，网络回复抵达客户端和日志实际持久化谁先发生，取决于调度。

| 观测到了什么 | 此刻能据此断定什么 | 仍需看哪个后续动作 |
| --- | --- | --- |
| A 收到成功的 PutStart | 活动 Master 已为该 key 预留范围，A 有了目标描述符 | A 的 TE 仍须写入 B |
| A 的 TE 报写完成 | 本次数据操作完成 | Master 仍须处理 PutEnd，其他 Client 才能查询这份已完成副本 |
| 活动 Master 完成普通 PutEnd | 目标副本已进入完成状态，健康且资源有效时可对业务可见 | 查看 OpLog 的持久前缀，确认恢复方是否有此变更 |
| 后端已推进 durable_prefix | 该前缀内的日志批次已经提交 | 观察备机已应用序号，确认该备机追赶进度 |
| 新主发布就绪视图 | 客户端可发现并连接这一任期的主节点 | 对恢复出的内存副本，还要检查所属端点是否已实际挂载及可服务 |
| C 成功完成普通 Get | C 按有效查询结果完成读取，并通过适用的校验与租约检查 | 后续新的查询按届时的目录和节点状态重新判断 |

这些边界分别来自 Store Client、活动 Master、日志后端、备机和 TE。排查“写成功后短时间读不到”时，把不同组件的时间戳排成这张表比单看一个“success”更有意义。[普通写的返回条件](src/master_service.cpp#L5653) · [事务提交](src/ha/oplog/oplog_batch_storage.cpp#L395) · [读端最后的检查](src/client_service.cpp#L1651)

### 单机压力落在哪些代码上

| 想检验的假设 | 改变一个变量，固定其余条件 | 看对应流程与指标 |
| --- | --- | --- |
| 写入随集群资源规模变慢 | 保持 key 数、并发和池总字节相近，分别增加 Client 数和段注册数 | PutStart 取得可保留 Client 的集合、复制分配器索引。看 PutStart 的 CPU、P99 及分配失败率。[存活表扫描](src/master_service.cpp#L1552) · [候选段](src/master_service.cpp#L4967) |
| 读查询成为热点 | 分别改变每个 key 的副本数与访问集中度，另设多 key 同组场景 | 单 key 要逐副本构造返回描述符，普通读还会续租。看查询 RPC/s、完成 key/s、P99 与返回字节。[返回描述符](src/master_service.cpp#L4660) · [组租约](include/metadata/group_index.h#L22) |
| 元数据目录装不进一台 Master | 固定副本数、key 长及租户数，递增稳态常驻 key 数，然后单独改变一个维度 | 计算 `ΔRSS / Δkey` 或 `ΔPSS / Δkey`。同时记录 `master_key_count`。内存池指标 `master_total_capacity_bytes` 与 `master_allocated_bytes` 度量受管数据池。[指标定义](src/master_metric_manager.cpp#L29) |
| 后台作业抬高前台尾延迟 | 保持读写负载，分别引入 drain、批量下线、故障后重挂载 | drain 查找所有相关对象，恢复已占用范围的 remount 可能独占整体状态锁。分别比较稳态 P99 和恢复期间 P99。[drain 扫描](src/master_service.cpp#L11165) · [重挂载](src/master_service.cpp#L1204) |
| 复制吞吐或恢复速度偏低 | 比较相同业务负载下关闭/开启 OpLog 的结果，让备机从空目录或快照起步 | 将 ACK、durable_prefix、备机已应用序号、就绪时间和首个成功读分开记录。测前台控制 RPC 可用 `master_bench`，其写路径省略了实际 TE 搬运。[压测的 Put/Get](benchmarks/master_bench.cpp#L190) · [备机应用进度](src/ha/oplog/oplog_applier.cpp#L133) |

### 实现入口与可对读的测试

| 读到哪类流程 | 实现总入口 | 用例展示的边界 |
| --- | --- | --- |
| 普通与批量对象操作 | [客户端 RPC 与包装层](src/rpc_service.cpp#L2069) | [同 key 并发写与删除遇到在途写](tests/master_service_concurrent_scenario_test.cpp#L61) |
| 段与客户端生命周期 | [节点监控与清理调度](src/master_service.cpp#L10227) | [客户端存活状态](tests/client_liveness_test.cpp) |
| 复制、迁移与后台管理 | [通用任务表](src/task_manager.cpp#L56) · [创建 drain job](src/master_service.cpp#L10961) | [CopyStart 和 Move 的前置条件](tests/master_service_replication_scenario_test.cpp#L17) |
| 存储层与预取 | [DFS 放置](src/master_service.cpp#L5100) · [SSD 预取登记](src/master_service.cpp#L9213) | [DFS 场景](tests/master_service_dfs_scenario_test.cpp) · [预取冲突](tests/prefetch_task_master_test.cpp) |
| 组、配额与权重管理 | [命名空间写后维护](include/metadata/namespace.h#L123) · [权重导入提交](src/weight_store_manager.cpp#L189) | [组和租户隔离](tests/master_service_group_scenario_test.cpp#L38) · [缺失 manifest 时拒绝提交](tests/master_service_weight_management_test.cpp#L106) |
| HA 与重建 | [晋升与就绪发布](src/ha/leadership/master_service_supervisor.cpp#L649) | [恢复阶段限制](tests/master_service_restore_lifecycle_test.cpp#L98) · [日志已裁剪须重新建立基线](tests/ha/oplog/oplog_batch_standby_reader_test.cpp#L156) |

流程覆盖按业务状态变化划分。同一语义的单条、批量、按名字或 ID 的只读接口归入同一流程。查找某个具体 RPC 名称可从 `RegisterRpcService` 反查包装函数，运维 HTTP 从 `MasterAdminServer::RegisterHandler` 反查，定时工作从 `MasterService` 启动的各个 worker 反查。上述上限分析来自代码路径，本报告没有给出部署实测的容量或吞吐数字。[业务 RPC 清单](src/rpc_service.cpp#L2069) · [管理 HTTP 路由](src/master_admin_service.cpp#L1432) · [后台线程入口](src/master_service.cpp#L750)
