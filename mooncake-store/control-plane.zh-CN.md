# Mooncake Store 控制面架构与交互机制详细解读

本文对应 C++ `mooncake_master` 和 Store Client，按本地 `ywh-read` 工作树核对，基线提交为 `4704c67f13ff`。源码链接指向同一工作树，包含已有的本地修改。贯穿全文的例子是**客户端 A 在存储节点 B 写入一个 KV cache block，随后客户端 C 读取它**。文中的“活动 Master”指当前对这个 Store 集群提供业务 RPC 的进程。

**一次普通远端读，有两次不同的定位。** C 先问活动 Master「租户 T 的 key K 在哪里」，得到可读副本的端点、地址和长度。C 的 Transfer Engine（TE）再解决「怎样访问这个端点的这段地址」，通过本地缓存、传输元数据服务或对端握手取得传输参数。最后由 C 直接读 B 的内存。增加存储节点可以扩大数据池，但这两次定位中的第一次仍集中在服务当前集群的活动 Master。[Master 查询](src/master_service.cpp#L4735) · [客户端构造传输请求](src/transfer_task.cpp#L1196) · [经典 TE 解析段](../mooncake-transfer-engine/src/transfer_metadata.cpp#L1366)

逐条对照函数、时序图和异常分支，可继续阅读 [Master 核心流程代码解读](master-core-flows.zh-CN.md) 或 [离线图文版](master-core-flows.zh-CN.html)。

## 总体架构

![C++ Mooncake Store 活动 Master 内部、客户端传输与可选 HA 的交互架构](../image/mooncake-store-master-control-plane.svg)

图中有三条可以独立观察的路径。**对象控制路径**从 Store Client 到 Master，决定对象是否存在、可写到哪里、此刻能读哪份副本。**传输路径**从 Client 的 TE 到存储节点，按已取得的地址执行 I/O。**恢复路径**从活动 Master 经日志后端到备机，让另一台机器有机会重建前述控制状态。对象字节落在 B 的内存是传输完成，Master 公布可读副本是控制状态变更，备机能重建该副本取决于恢复路径的进度。[客户端写流程](src/client_service.cpp#L2100) · [Master 发布可读副本](src/master_service.cpp#L5484) · [备机应用日志](src/ha/oplog/oplog_batch_standby_reader.cpp#L176)

| 要回答的问题 | 直接交互的组件 | 返回或维护的结果 |
| --- | --- | --- |
| 现在向哪台 Master 发 RPC？ | Store Client 直连配置的地址，或在 HA 模式下从选主协调器取得 Leader 的地址并探测业务端口 | 直连使用配置的 RPC 地址。HA 发现另取得当前 Leader 的视图版本 |
| 这个 key 能读哪个副本？新副本分配在哪里？ | Store Client 的 `MasterClient` → 活动 Master 的 RPC 服务 → `MasterService` | 对象目录、可读副本描述符、写入分配结果和读租约 |
| 怎样访问节点 B 的内存？ | 节点 B 的 TE 发布本端信息，调用方的 TE 解析远端描述，建链时与对端 TE 交互 | 注册地址范围、协议与设备参数、对端握手地址 |
| 对象字节在哪里流动？ | 调用方的传输路径 ↔ 副本所在节点的内存。其他存储层有各自的 I/O 路径 | 对象内容。Master 接收控制请求和结果 |
| 活动 Master 故障后，用什么重建目录？ | 启用 OpLog 时，主节点写日志，备节点读取并回放。启用快照时还可加载基线 | 已持久化的对象与段变更，以及可回放到的位置 |

前三行所用地址可以不同。Store Client 的 Master 入口控制「找谁查询对象」，TE 的 `metadata_server` 控制「去哪里解析传输端点」，Master 的 `ha_backend_connstring` 控制「用哪个服务做 HA」。配置文件即使写有 `etcd_endpoints`，当 `enable_ha=false` 时，Master 也会提示该地址不用于 HA。[连接 Master](src/client_service.cpp#L763) · [初始化 TE](src/real_client.cpp#L1115) · [HA 配置与校验](src/master.cpp#L1494)

**实现边界。** 同仓库另有 `mooncake-store-rs`。其默认 `EmbeddedWrh` 模式按 key 选择一组路由节点，由最高优先级节点负责该 key 的条件更新。它另有 `MetadataOnly` 模式，可将对象路由直接放入元数据 backend。若看到“Redis/etcd 保存对象路由”的描述，应先核对运行的是哪套 Store、哪种路由模式，再套用上面的容量与吞吐分析。[Store-RS 架构与路由模式](../docs/source/design/store/store-rs/architecture.md#default-mode-embeddedwrh)

阅读时可以按问题进入下文。

| 想追的问题 | 对应章节 |
| --- | --- |
| 一台 Master 内有哪些执行单元，哪些锁与索引把它们连起来？ | [核心组件](#核心组件) |
| 一个地址从可分配到可读，再到不可读、可回收，分别由谁推进？ | [核心流程](#核心流程) |
| Store Client、TE、磁盘客户端、etcd/Redis 分别提供什么接口？ | [跨组件交互](#跨组件交互) |
| 增加 key、段、客户端或备机，分别会增加谁的工作量？ | [单机性能与容量](#单机性能与容量) |

## 核心组件

### 服务入口与执行线程

`mooncake_master` 的入口读取配置并选择运行模式。单机模式直接构造 `coro_rpc_server`、`WrappedMasterService` 和管理 HTTP 服务，令服务从构造态进入 Ready、Serving，再注册业务处理器。HA 模式把同样的业务服务交给 `MasterServiceSupervisor` 管理。Supervisor 在获得领导权后为**本届任期**创建业务服务，失去领导权时停止监听并排空工作线程。两种模式下，决定对象放置和可读性的核心都是 `MasterService`。[单机与 HA 启动分支](src/master.cpp#L1677) · [单机服务启动](src/master.cpp#L1718) · [HA 任期内的服务与退出顺序](src/ha/leadership/master_service_supervisor.cpp#L743)

| 组件 | 接到请求后实际做什么 | 这个边界为什么重要 |
| --- | --- | --- |
| `Client`、`MasterClient` | 前者编排查询、传输与提交，后者发出带租户、client ID 等参数的 RPC | Master 返回的是描述符。网络数据传输发生在 Client 拿到它之后。[写入编排](src/client_service.cpp#L2100) · [RPC 参数](src/master_client.cpp#L781) |
| `WrappedMasterService`、`RpcWorkerPool` | 包装层解析租户、检查批参数、记录请求指标，再调用业务方法。正常服务将 Get、Put 等处理器投递到 worker 池，`Ping` 与 `ServiceReady` 直接注册 | 耗时业务处理不会一直占着连接的 I/O 线程。I/O 线程和 worker 是两组资源，业务数据结构及其锁仍由这些 worker 共享。[RPC 注册](src/rpc_service.cpp#L2069) · [线程切换](include/rpc_worker_pool.h#L40) · [worker 数配置](src/master.cpp#L866) |
| `MasterService` | 在内存中完成对象查找、分配、状态迁移、租约与策略检查，并维护后台线程 | 前台读写、淘汰、节点下线最终都可能访问同一条 key 或同一段。工作线程数量本身不能解释 P99。[服务持有的目录](include/master_service.h#L1234) · [后台工作启动](src/master_service.cpp#L750) |
| `MasterAdminServer` | 通过 HTTP 暴露管理状态和指标。`/health` 分开给出 `role`、`ha_state`、`service_ready`，管理操作按当前活动服务取委托 | HTTP 端口有响应只表明管理面可访问。判断是否可以接业务请求，应看 `service_ready` 及就绪的 Leader 视图。[健康响应](src/master_admin_service.cpp#L503) · [管理端点注册](src/master_admin_service.cpp#L1447) |

### 对象目录与副本模型

对象以 **(tenant_id, user_key)** 定位。多租户关闭时，普通读写 RPC 会把请求归到默认租户；开启后，不同租户的同名 key 进入各自的 Namespace。以有效租户 `T` 的 `block-42` 为例，在 Master 进程内可以沿下列结构找到它。[RPC 租户解析](src/rpc_service.cpp#L31) · [读请求分发](src/rpc_service.cpp#L354) · [租户表](include/metadata/namespace_table.h#L46) · [Master 持有的表](include/master_service.h#L1234)

```text
MasterService.namespaces_
  └─ NamespaceTable[T]
      └─ Namespace.objects                         ObjectRoute
          └─ stripes[hash("block-42") % 1024]
              └─ map["block-42"]                   KeySlot，带读写锁
                  └─ Record
                      ├─ generation                标识本次发布，供进程内重新定位
                      ├─ ObjectMetadata            写入方、组、租约、pin 等
                      │   └─ ObjectPart            当前每个对象一个 part
                      │       └─ 长度、校验和、replicas[]
                      └─ ObjectState               进行中的写入、卸载或提升等
```

1024 是**每个 Namespace 内**的哈希分区数，每个分区有自己的 map 和锁，每个 key 的槽位另有锁。不同 key 的访问可以并行。同一对象被替换后，后台任务可以用 `key + generation` 识别原先引用的那次发布。恢复时会重新分配 generation。[KeySlot 与 Record](include/metadata/object_route.h#L121) · [分区数](include/metadata/object_route.h#L383) · [哈希定位](include/metadata/object_route.h#L478) · [对象内容结构](include/object_part.h#L22)

| Master 维护的内容 | 组织方式与代表字段 | 哪个操作依赖它 |
| --- | --- | --- |
| 对象、内容与副本 | 每个对象保存写入方 client ID、组/会话、数据类型、读租约、软/硬 pin 等。每个 part 有长度、校验和与副本列表。副本有 ID、类型、状态和类型对应的句柄。内存句柄含 `transport_endpoint_`、`buffer_address_`、`size_`、`protocol_` | `PutEnd` 将对应副本标成完成，`GetReplicaList` 筛出可读副本。磁盘、DFS、NoF 等副本有各自的描述格式。[对象](include/object_metadata.h#L102) · [副本](include/replica.h) · [内存句柄](include/allocator.h#L145) |
| 段、归属与分配状态 | `SegmentManager` 维护 segment ID → 已挂载段、client ID → 段集合、段名 → owner/ID，以及按 host 查候选段的索引。各段的 allocator 跟踪可分配空间。NoF 有独立段管理器 | `MountSegment` 增加可供使用的资源，`PutStart` 选择位置并预留空间，卸载或下线会改变候选集合。[段定义](include/types.h#L505) · [段索引](include/segment.h#L419) · [分配策略](include/master_service.h#L2091) |
| 客户端存活与后台任务 | 按 client ID 维护存活记录，区分 Active、Suspected、Offline。Master 跟踪待处理工作，客户端通过单独的 `FetchTasks` 取任务 | 心跳、故障下线、下线节点的资源清理，以及客户端执行副本相关工作。[存活状态](include/client_liveness.h#L11) · [下线清理](src/master_service.cpp#L2596) · [客户端取任务](src/client_service.cpp#L5436) |
| 组、淘汰与临时状态 | Namespace 维护组关系、淘汰索引和有进行中工作的 key。组成员可共享同一读租约。对象记录仍在处理的写入及后台工作 | 续租、到期回收、卸载/提升、扫描超时操作。多个 key 若共享组租约，访问其中一个也会影响组的租约期限。[Namespace](include/metadata/namespace.h#L36) · [对象工作状态](include/metadata/object_state.h#L18) · [读租约](include/object_metadata.h#L150) |
| 按功能启用的状态 | 多租户的配额策略及运行时用量、权重版本与其专用租约等，由各自的管理器维护 | 租户写入准入、权重生命周期。配额策略可以来自外部，Master 在运行时执行准入与计量。[配额管理](src/tenant/quota_manager.cpp) · [权重元数据](include/weight_management.h) |

### 对象目录的并发边界

在 `PutStart` 中可以看到三种不同范围的锁。先以共享方式访问客户端表和 Master 整体状态，取得可保留资源的客户端集合，然后释放客户端表锁。随后按租户定位路由分区，用分区锁取得或创建稳定的 `KeySlot`，再由该槽的写锁保护旧记录清理与新记录创建。同一 key 的另一个 writer 不能插入这两步之间。普通读持同一槽的读锁，而大范围恢复、重挂载可持 `master_state_mutex_` 的独占锁。因此需要分别考察同 key 争用和恢复期间对普通请求的影响。[PutStart 的加锁次序](src/master_service.cpp#L5417) · [定位槽并持锁](include/metadata/object_route.h#L761) · [重挂载独占访问](src/master_service.cpp#L1204)

`KeySlot` 的生命周期还能长于其中一次对象发布。后台线程先取得一组候选 key，稍后再回来处理时，原对象可能已被删除、同名 key 也可能已重新发布。`ObjectRef` 的 generation 可用于复核这次发布；按具体副本异步收尾的路径还可用 replica ID 复核。释放对象写 guard 时，Namespace 同步进行中工作索引、淘汰索引与租户策略的记账。这样后台过期写清理可以先从 in-flight 索引取候选，再逐 key 加锁确认。[发布与撤销](include/metadata/object_route.h#L327) · [按 generation 复核](include/metadata/object_route.h#L784) · [写 guard 释放](include/metadata/namespace.h#L123) · [过期写清理](src/master_service.cpp#L9768)

### 段管理、放置策略与分配器

以 B 提供的一段内存为例，`SegmentManager` 保存“这是哪个 Client 挂载的哪段范围”，`AllocationStrategy` 决定“本次副本尝试放到哪里”，段对应的 allocator 从该范围切出一段地址，生成由副本持有的 `AllocatedBuffer`。因此，挂载会增加池容量，写入预留会消耗池容量，两次操作产生的是不同层级的状态。默认配置的 `memory_allocator` 为 `offset`，放置策略另有 `random`、`free_ratio_first`、`local_first` 等选择。[段挂载与分配器注册](src/segment.cpp#L264) · [放置策略入口](src/master.cpp#L409) · [已分配缓冲区描述](include/allocator.h#L145)

一次内存分配先构造候选。Master 处理请求显式指定的首选段，再按写入方的 `host_id` 加入同主机候选并去重；随后在段管理器读保护下获取可服务段信息、复制本次使用的分配器索引，退出该保护范围后才执行策略分配。快照复制的是索引与注册对象的引用，底层空闲区仍由真实 allocator 管理。注册对象在分配前后检查是否可服务，并将句柄绑定到该段的生命周期，覆盖“拍完快照时段可用，实际分配时段已下线”的竞争窗口。[候选与快照](src/master_service.cpp#L4950) · [索引快照内容](include/allocation_strategy.h#L142) · [分配与失效检查](src/segment_allocator_registration.cpp#L23)

### 租约、配额和回收

| 生命周期约束 | 谁持有或更新 | 具体作用 |
| --- | --- | --- |
| 对象读租约 | 普通查询成功时 Master 延长租约，Client 保存查询结果的本地截止时间；同组成员可以共享一个 Lease | 查询返回到远端读完成之间，后台常规淘汰必须尊重活跃租约。示例配置 `default_kv_lease_ttl=10000`，单位毫秒。[共享组租约](include/metadata/group_index.h#L22) · [授租](include/object_metadata.h#L315) · [示例配置](conf/master.yaml#L10) |
| 客户端存活与段生命周期 | Master 观察心跳、跟踪资源拥有者是否可继续服务。段注册另有允许分配、已失效等状态 | 对象租约仍有效时，节点也可能失联。已提交的副本仍要通过存活与段有效性检查才能返回。[存活 guard](include/client_liveness.h#L72) · [可读性判定](src/master_service.cpp#L4643) |
| 硬 pin、软 pin、内部引用 | 对象保存 pin 状态；内部复制等工作可占用副本引用 | 回收器先跳过硬 pin 和活跃读租约，再按策略考虑软 pin 等条件。可回收的内存副本还须可读且引用计数为零。[回收前置条件](src/eviction/evictor.cpp#L158) · [副本级条件](src/master_service.cpp#L4685) |
| 租户配额 | 租户策略在对象变更前做增长准入，在写 guard 释放时更新记账 | 即使池里还有空间，特定租户也可能收到 `TENANT_QUOTA_EXCEEDED`。当前写路径返回拒绝，由后台按租户水位回收，重试时再判断。[增长准入](src/tenant/quota_policy.cpp#L180) · [记账](src/tenant/quota_policy.cpp#L223) · [按租户水位回收的配置](conf/master.yaml#L19) |

内存回收线程既处理池使用水位与分配压力，也处理已过期的写操作。示例 YAML 将 `eviction_high_watermark_ratio` 设为 1.0，关闭按占用比例提前淘汰，分配失败触发的回收仍然有效。回收可以只移除对象的一份内存副本，其他可读副本还可继续服务。分析 key 数和内存池用量时，不能假定每次回收都会删除整个 key。[配置说明](conf/master.yaml#L14) · [回收循环](src/master_service.cpp#L9669) · [按对象选择处理方式](src/eviction/evictor.cpp#L116)

## 核心流程

### 挂载 B 的同一块内存

启动时，A、B、C 可以用普通地址直连 Master。采用 HA 发现时，Client 先读领导权视图、连接其中的 RPC 地址并核对服务版本，然后启动 Leader 监测线程。B 作为提供资源的一方还要做下面的两次登记。只需读写对象的调用方和向池中贡献容量的节点，在这一步承担的角色不同。[选择直连或 HA](src/client_service.cpp#L763) · [监听视图变化](src/client_service.cpp#L868)

1. B 的 Store Client 对本地 buffer 调用 `transfer_engine_->registerLocalMemory(...)`。TE 按所用协议注册这段内存，使对端可以解析或获取注册描述。
2. 注册成功后，Client 构造 Store 的 `Segment`，写入 UUID、段名、基址、大小、协议、`host_id`、`te_endpoint`，再调用 `master_client_.MountSegment(segment)`。这个 RPC 成功后，Master 才有相应的可分配段。
3. `host_id` 用于放置决策，`te_endpoint` 用于传输定位。这里的集中式 TE 路径使用 `local_hostname_` 作端点标识，`P2PHANDSHAKE` 使用可拨通的 TE IP 和端口。同一 TE 可以在自己的段描述中发布多个已注册 buffer，Store 的段 UUID 和 TE 的段名不保证一一对应。[挂载的两次调用](src/client_service.cpp#L4050) · [Segment 字段](include/types.h#L505) · [TE 段发布](../mooncake-transfer-engine/src/transfer_metadata.cpp#L611)

这两次登记没有共同的事务。当前 Client 在 `MountSegment` RPC 返回错误时直接返回，成功后才把该段记入本机的 `mounted_segments_`。因此“在 TE 后端看到了 B 的段”能证明 TE 已发布信息，不能单独证明 Master 已确认它可供分配。服务端判断重复挂载时还会核对 owner、ID、名称、基址、大小、端点及协议；对端已执行但调用方未收到回复，也是需要考虑的一种状态。[客户端确认点](src/client_service.cpp#L4075) · [Master 对重复挂载的判定](src/segment.cpp#L188)

### A 写入，C 随后读取

假设 `T/block-42` 长度为 64 KiB，申请一个远端内存副本，Master 把它放在节点 B。下表描述一次新写入成功、C 未复用旧查询结果的路径。

| 顺序 | 调用 | 对状态的影响 |
| --- | --- | --- |
| 1 | A → Master，`PutStart(key, lengths, config)` | Master 根据租户、对象状态、放置要求及段剩余空间分配地址范围，建立 `PROCESSING` 副本，把描述符返回给 A。此时只有位置预留。[写入入口](src/master_service.cpp#L5394) · [构造处理中副本](src/master_service.cpp#L5097) |
| 2 | A 的传输路径 → B，`TransferWrite` | A 用描述符打开 B 的端点，按返回的地址及 slice 偏移发起写入。64 KiB 内容从 A 到 B。[Client 写副本](src/client_service.cpp#L2153) · [构造传输请求](src/transfer_task.cpp#L1196) |
| 3 | A → Master，`PutEnd`，传输失败走 `PutRevoke` | 成功路径将本次写入对应的副本标记为 `COMPLETE`，发布可读元数据。失败路径撤销相应的未完成分配。多类副本时，客户端按传输结果处理各类型。[客户端收尾](src/client_service.cpp#L2206) · [完成写入](src/master_service.cpp#L5484) · [撤销](src/master_service.cpp#L5798) |
| 4 | C → Master，`Query` 调用 `GetReplicaList` | Master 按租户和 key 查表，过滤可读副本，成功时延长读租约，返回副本列表、租约时长和校验和。查无对象可返回 `OBJECT_NOT_FOUND`，只有未就绪副本时可返回 `REPLICA_IS_NOT_READY`。[客户端查询](src/client_service.cpp#L1390) · [读与续租](src/master_service.cpp#L4759) |
| 5 | C 的传输路径 ← B，`TransferRead` | C 选择一个可读副本，TE 解析端点，用 `buffer_address_ + offset`、slice 长度和段 handle 发起读。对象字节从 B 到 C。[客户端选副本](src/client_service.cpp#L1585) · [地址与长度](src/transfer_task.cpp#L1224) |

因此，即使 C 的 TE 已缓存 B 的注册信息，普通按 key 的查询仍要取得对象位置和租约。反过来，已持有可复用查询结果的专用接口可以省去该次对象查询。批量接口能把多个 key 放进一个 RPC，本地副本还可能走直接拷贝。估算负载时要说明走的是哪个入口。[复用查询结果](src/real_client.cpp#L6594) · [批量查副本](src/master_service.cpp#L4882) · [本地拷贝分支](src/transfer_task.cpp#L1196)

跟读一次 RPC，可从 `MasterClient::PutStart` 跳到服务端同名的 `WrappedMasterService::PutStart`，再进入 `MasterService::PutStart`。前者发 RPC，中间层处理请求上下文和指标，最后一层执行分配并修改对象目录。读路径的三个对应入口都叫 `GetReplicaList`。[客户端发起](src/master_client.cpp#L781) · [服务端接入](src/rpc_service.cpp#L471) · [Master 执行](src/master_service.cpp#L5394)

下面把 C 的两次查询插入同一次写入，观察可见性边界。假设 B 始终可用，图中的第二次查询发生在 Master 完成 `PutEnd` 之后。

```mermaid
sequenceDiagram
    participant A as 写入方 A
    participant M as 活动 Master
    participant B as 节点 B 的内存段
    participant C as 读取方 C
    A->>M: PutStart
    M-->>A: 返回 B 的副本描述符（PROCESSING）
    A->>B: TE 写入 64 KiB，完成
    C->>M: GetReplicaList
    M-->>C: REPLICA_IS_NOT_READY
    A->>M: PutEnd
    M-->>A: 对应副本已标成 COMPLETE
    C->>M: 再次 GetReplicaList
    M-->>C: B 的端点、地址、长度和读租约时长
    C->>B: TE 使用描述符发起读
    B-->>C: 返回对象字节
```

**重复写、失败写、批量写有不同语义。** 对已有完成副本，或仍处于前一次写宽限期内的 key，`PutStart` 可以返回 `OBJECT_ALREADY_EXISTS`；若已有可读副本还会续租。普通 Client 的这条 Put 路径把该错误视为成功，所以第二次 Put 成功不能用来判断新内容已经覆盖旧内容。若 A 在 Start 后退出，后台从进行中工作索引找过期写并重新加锁检查。被丢弃的分配可以延迟释放，给可能仍在进行的远端写留出保护期。[重复 Put 的两端行为](src/master_service.cpp#L5437) · [Client 处理](src/client_service.cpp#L2100) · [后台清理与延迟释放](src/master_service.cpp#L9768)

`PutEnd` 也要处理“已提交但回复丢失”的情况。Master 首先核对提交者与记录中的写入方 client ID。如果当前已经没有对应的主写操作，只有确实存在本次 End 指向的副本、且这些副本都已完成，才把重复 End 视为成功。这样重发请求可以确认一次已经完成的写，同时避免把后台正在提升的副本顺手标为完成。[写入方检查](src/master_service.cpp#L5497) · [End 重试判定](src/master_service.cpp#L5522)

普通单副本和可靠多副本路径要求目标分配满足请求、所有相关传输成功，才执行 `PutEnd(ALL)`，否则撤销。一个明确的例外是恰好请求一份 MEMORY、一份 NoF 且无 DFS 的弹性双副本模式，两者中只有一类写成时可提交成功的一类、撤销另一类。批量调用按 key 返回结果。`BatchPutStart` 在单次 RPC 内逐 key 调用 `PutStart`，一批中可以同时有成功和失败。[模式选择](include/replica.h#L313) · [提交或撤销的决策](src/client_service.cpp#L378) · [批量执行](src/rpc_service.cpp#L576)

### 查询成功之后还有哪些检查

1. Master 先区分“无目录条目”和“有条目但没有可读副本”。对单个副本，`IsReplicaReadable` 检查状态为 `COMPLETE`、资源可用、端点未处于等待重挂载集合。外层的 `TryGetReadableReplicaDescriptor` 还要成功生成描述符，才将它放进查询结果。所有副本均已标记删除时可返回 `OBJECT_NOT_FOUND`，仍有处理中或暂不可用的副本时可返回 `REPLICA_IS_NOT_READY`。[副本可读条件](src/master_service.cpp#L4654) · [错误分支](src/master_service.cpp#L4759)
2. 普通 `Query` 在发出 RPC **前**记下本地单调时钟，收到响应后用该时刻加上服务端授予的 TTL 算本地截止时间，网络和排队已经消耗其中一部分。管理查询有单独的只读路径，查看对象时不会顺带延长业务读租约。批量、缓存或管理查询的行为应分别看入口。[普通与管理查询](src/client_service.cpp#L1390) · [管理侧读取](src/master_service.cpp#L4848)
3. Client 结合目的缓冲区选择可读副本，按类型走内存传输或文件路径。普通 Get 在传输后仍检查租约；如果此时已过期会返回 `LEASE_EXPIRED`。所以“RDMA 已完成”与“应用收到 Get 成功”之间还隔着 Client 的有效性检查。[选择与传输](src/client_service.cpp#L1585) · [传输后的租约检查](src/client_service.cpp#L1651)

### 覆盖写与删除如何处理发出去的旧地址

普通 Put 的去重语义很适合可复用的 KV cache key。需要更换同名对象的内容时，应沿 `UpsertStart` 看地址的生命周期。设 C 已经拿到 B 上的旧地址。即使 Master 此刻能锁住 key，C 的 TE 依然可能在远端使用旧地址；这解释了以下分支为何需要不同的分配行为。[Upsert 入口与三种分支](src/master_service.cpp#L5944)

| 同名 key 的状态 | Master 对地址和可见性的处理 |
| --- | --- |
| key 尚不存在 | 创建新记录，分配新副本，以 `PROCESSING` 开始一次写入。 |
| 已存在、长度相同、无活跃读租约，且满足复用条件 | 可复用现有分配，把相关副本从 `COMPLETE` 转回 `PROCESSING`。此时新读可以收到未就绪，待 `UpsertEnd` 后才读到新内容。[复用分支](src/master_service.cpp#L6199) |
| 已有活跃读租约，现有副本均为内存且满足替换条件 | 先尝试分配新地址。若分配失败，原目录与原地址仍可供读。若成功，旧分配进入延迟释放集合，保护时间至少覆盖读 TTL 和写入释放宽限期中较长者。这样切换目录后，已经取得旧描述符的 C 仍有时间完成读。[替换与旧地址保护](src/master_service.cpp#L6278) |
| 存在活跃读租约且含非内存副本，或副本正被其他作业引用 | 对应分支可返回 `OBJECT_HAS_LEASE` 或 `OBJECT_REPLICA_BUSY`。长度变化、DFS 拓扑变化等还涉及重新分配或额外校验。[引用与拓扑校验](src/master_service.cpp#L6148) · [租约分支](src/master_service.cpp#L6199) |

单 key 的显式 `Remove` 先检查读租约、所有副本是否已完成、是否仍有复制任务。`force` 只跳过读租约检查。对开启 OpLog 的普通已提交对象，删除在 key 锁内先预留日志位置、收集本次删除的 replica ID，成功将 REMOVE 入队后才标记为 `REMOVED`。从这里起新的查询不再得到这些副本。日志持久化之后，回调重新取得 key 锁，按副本 ID 和删除标记完成回收。同名 key 即使已重建，旧回调也不会删除新的副本。普通 PutEnd 和 Remove 都可以在日志持久化前返回。差别在于 PutEnd 先更新内存，入队失败仍可能返回成功；这里的 Remove 只有成功入队才隐藏副本，并把物理回收推迟到持久化之后。[删除条件与入队顺序](src/master_service.cpp#L7431) · [持久化后的按 ID 回收](src/master_service.cpp#L1905)

### 存储节点失联与下线

| Master 对 B 的观察 | 对前台和后台的影响 |
| --- | --- |
| `ACTIVE` | B 可以承接新服务和任务。Master 的 serving guard 仅在此状态下授予。[存活 guard](include/client_liveness.h#L72) |
| 超过 active TTL，变为 `SUSPECTED` | B 暂停承接新服务，但资源仍保留。成功的存活观察可使其恢复。已发任务的收尾报告可通过 retaining guard，避免短暂抖动立即演变成资源清退。[状态迁移](include/client_liveness.h#L145) · [分派与收尾](src/master_service.cpp#L10877) |
| 又经过 suspicion TTL，变为 `OFFLINE` | 对这条存活记录是终态。监控线程安排异步下线，worker 处理失效副本和残留写、清除相关注册并提交卸载；有未完成工作时会等待或重试。[监控](src/master_service.cpp#L10237) · [下线 worker](src/master_service.cpp#L2596) |

正常卸载也有先后次序。段可以先停止接受新的分配，让已有句柄暂时保留；进入实际卸载准备阶段后，分配注册被撤出，相关句柄失效，随后再清副本和提交段索引变更。这个顺序让其他 writer 即便早先拿过候选段快照，在真正分配时也能发现变化。[准备卸载与撤出注册](src/segment.cpp#L438) · [优雅停止分配](src/segment.cpp#L509) · [Master 编排卸载](src/master_service.cpp#L2821)

### 主节点退出与目录恢复

选举事务、后端差异、旧主任期隔离与故障恢复的逐段代码，见 [Master 选主与高可用源码详解](master-ha-deep-dive.zh-CN.md)。

仓库随附的 `conf/master.yaml` 将 `enable_ha`、`enable_oplog`、`enable_oplog_snapshot` 和 `enable_http_metadata_server` 均设为 `false`。下面分别说明每一步配置增加的能力；具体部署仍要看启动参数。[示例配置](conf/master.yaml#L46) · [启动校验](src/master.cpp#L1504)

| 配置 | 主节点故障后发生什么 |
| --- | --- |
| 单 Master | 在线目录随 Master 进程退出。即使 B 进程中的内存字节仍在，客户端也失去了按 key 查找这些字节的目录。重新挂载只能重新登记资源范围。 |
| 开 HA，关 OpLog | 其他 Master 可以接管，客户端可重新发现就绪 Leader。此配置使用 `NoopStandbyController`，选主本身不会复制旧的对象目录。[备节点选择](src/ha/standby_controller.cpp#L469) |
| HA + OpLog | 活动 Master 将支持的变更排入有序写入器，批次与连续持久化位置在一个后端事务内推进。备节点回放已持久的前缀，晋升时追赶并恢复服务状态。当前校验允许的日志后端为 etcd 或 Redis。[批记录事务](src/ha/oplog/oplog_batch_storage.cpp#L377) · [晋升追赶](src/hot_standby_service.cpp#L531) |
| HA + OpLog + OpLog 快照 | 备节点可从快照基线和后续日志恢复。当前实现要求 **etcd HA**，制品存储选文件系统或 S3。快照减少要重放的历史量，接管后仍需在活动 Master 建立在线目录。[快照校验](include/ha/snapshot/batch_oplog/config.h#L12) · [加载基线](src/hot_standby_service.cpp#L171) |

**写成功、日志已持久、备机已应用，是三个时刻。** 普通内存写的 `PutEnd` 先更新主节点状态，再调用 `AppendOpLogVisibleBeforeDurable`。入队失败时该分支记录告警，仍可向客户端返回成功。因此，在 B 仍持有数据、A 已收到成功、而最新批次尚未持久化的窗口内，主节点故障后，备节点可能恢复不出这个 key 的最新状态。写入事务检查生产者视图和上一持久化位置，以防旧主继续推进日志。[PutEnd 确认语义](src/master_service.cpp#L5653) · [批次事务条件](src/ha/oplog/oplog_batch_storage.cpp#L377)

启用日志时，切主的顺序是竞争领导权、隔离旧日志写入方、追赶持久化前缀、以一轮租约预热、把备节点状态交给新的 `MasterService`、启动业务监听。etcd 随后才发布就绪地址；Redis 在竞争成功时已记录地址。对使用 HA 发现的 Client 而言，选出 Leader 和能向它发业务 RPC 之间还隔着恢复阶段。评估可用性时，两者需要分别计时。[隔离旧写入方](src/ha/leadership/master_service_supervisor.cpp#L419) · [恢复目录](src/ha/leadership/master_service_supervisor.cpp#L800) · [发布就绪视图](src/ha/leadership/master_service_supervisor.cpp#L974)

日志也只保留恢复所需的字段。普通对象提交记录包括租户、key、写入方、长度、副本描述符、组/会话、类型、硬 pin、校验和与放置亲和标识；普通读租约的截止时间、软 pin 截止时间和进程内锁不会随这条记录序列化。晋升方恢复目录时，还要处理尚待重新挂载的内存端点。存储节点在心跳获知需要重挂载后调用 `ReMountSegment`，必要时重新发布本机 TE 元数据。**目录恢复、存储节点可达、对象字节仍在，是读成功的三个独立条件。** [持久化字段](src/master_service.cpp#L11795) · [恢复端点](src/master_service.cpp#L3938) · [客户端重挂载](src/client_service.cpp#L5616)

切主时有两个独立的所有权检查。以 etcd 为例，候选方先创建一个绑定租约的预热标记，Client 读视图时看不到可服务地址。等恢复结束且 RPC 已监听，新的 Leader 须在仍拥有该标记的条件下发布地址。这保护的是**谁能被发现为当前主节点**。另一个检查发生在写日志的事务中，事务比较生产者任期与预期的旧 `durable_prefix`，同时写入整个批次并推进前缀。即使旧主还有延迟到达的写入，它也不能越过新任期继续推进日志。[就绪视图的发布条件](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L197) · [日志事务的比较条件](src/ha/oplog/oplog_batch_storage.cpp#L377)

快照解决的是历史越来越长的问题。持有维护租约的备机先写制品，再发布可作为基线的指针，之后才按安全边界裁剪旧日志。恢复方尝试 `latest` 和可用的 `fallback`，以快照包含的最后批次和序号开始回放。读取器校验批号与序号是否连续，跳过已经应用的条目；如果游标落在裁剪下界之前，需要重新建立基线。只有仍有从零开始的完整历史时，才能靠全量日志恢复。源码中晋升时移交给新 `MasterService` 的内存状态，和写在文件系统/S3 中的快照制品，属于不同阶段。[制品发布](src/ha/snapshot/batch_oplog/batch_oplog_snapshot_coordinator.cpp#L417) · [基线选择](src/ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.cpp#L421) · [连续性校验](src/ha/oplog/oplog_batch_standby_reader.cpp#L176) · [晋升交接](src/ha/standby_controller.cpp#L313)

**B 为什么必须重挂载？** 日志可以告诉新主“这段地址已属于 `block-42`”，但新主还要让正在运行的分配器承认这个占用，否则可能把同一地址再分给另一个 key。恢复时，尚未在 SegmentManager 中挂载的相关内存端点先被标为待重挂载。B 的心跳收到 `NEED_REMOUNT` 后提交它实际持有的段；若有待修复的段，Master 在独占状态锁内遍历目录，按端点与地址范围匹配，将占用导入真实 allocator、替换恢复期句柄，再解除对应端点的不可读标记。若 TE 元数据服务也随原主重启，B 还要另行重发段及 RPC 元数据。这解释了“选主完成”“Master 可接请求”“特定内存 key 再次可读”为什么可能出现在不同时间。[匹配与导入](src/master_service.cpp#L1313) · [恢复句柄与读租约](src/master_service.cpp#L1484) · [B 的重挂载与重新发布](src/client_service.cpp#L5616)

## 跨组件交互

### Store Client、TE 和存储节点交接的标识

设 B 有一块已注册内存，Master 把其中从地址 `p` 开始的 64 KiB 分给 `block-42`。下面这些名字有时都被简称为“段”或“版本”，但调用每个接口所需的输入很具体。

| 调用方手里的标识 | 谁解释这个标识 | 能定位什么 |
| --- | --- | --- |
| `(T, block-42)` | Master 的 Namespace 与 ObjectRoute | 整个对象和它此刻的所有可读副本 |
| Store 的 segment UUID、owner client ID、`host_id` | Master 的 SegmentManager 与分配策略 | 挂载关系、资源归属、主机放置偏好。一个主机可以提供多个地址范围 |
| 一个内存副本的 `replica ID`、`transport_endpoint_`、`buffer_address_ = p`、`size_` | Master 用 ID 跟踪该副本，Store Client 将端点及地址交给传输层 | 对象占用的**子范围**和传输目标，客户端可以分成多个 slice 访问 |
| TE 的段名、本地 `SegmentHandle`、注册范围与设备参数 | 调用端 TE 用端点打开远端段，取得在本地使用的 handle；具体 transport 按地址范围匹配远端注册信息 | 如何访问包含 `p` 的远端内存。TE 无需理解业务 key 或租户 |
| HA 的 view version、batch ID、sequence ID | 选主协调器、日志写入器与备机 | 领导权任期、日志批次和回放进度。这些号码独立于对象目录里的 generation 和 TE 的 metadata version |

这种交接使两个节点可以查同一份对象目录，各自在本地持有自己的 TE handle。重建传输连接主要影响端点解析和握手；给同一对象增加第二份副本则要变更 Master 目录。两类操作具有不同的更新粒度。[Store 段结构](include/types.h#L505) · [副本描述](include/replica.h#L762) · [构造传输请求](src/transfer_task.cpp#L1196) · [TE 打开远端段](../mooncake-transfer-engine/src/transfer_engine_impl.cpp#L732)

### 各类元数据的读写者与键空间

以下记录**按启用的功能出现**。即使 HA 和 TE 连接同一个 etcd 集群，写入者、键空间、值的语义和读取时机也各自独立。

| 用途 | 谁直接读写 | 典型记录与粒度 | 什么时候用 |
| --- | --- | --- | --- |
| Master 选主与发现 | Master 的 LeaderCoordinator 竞争、续约和发布。配置 HA 入口的 Store Client 读领导权视图并监测变化 | etcd 的 `mooncake-store/<cluster>/master_view`。Redis 使用 `mooncake-store/{<cluster>}/master_view` 和 `master_view_version`。粒度是集群 Leader | 启动、续约、切主与重连。选主后业务 RPC 直接发给活动 Master。实现还支持 Kubernetes 协调后端。[etcd](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L629) · [Redis](src/ha/leadership/backends/redis/redis_leader_coordinator.cpp#L670) · [客户端发现](src/client_service.cpp#L763) |
| Master 变更日志（OpLog） | 活动 Master 的有序写入器写，备节点读并回放 | 逻辑键 `/oplog/<cluster>/batches/<20 位批次号>` → 一批变更，另有 `durable_prefix` 和 `producer_view`。Redis 映射到 `mooncake-store/{<cluster>}/oplog/…`，另建有序索引 | 开启 HA 与 OpLog 时使用；每批可包含多个业务 key 的变更。[日志键](src/ha/oplog/oplog_batch_types.cpp#L112) · [Redis 映射](src/ha/kv/redis_ha_kv_backend.cpp#L113) |
| 备机快照 | 持有维护租约的备节点生成制品、发布指针。恢复方按指针读制品 | etcd 的 `/oplog/<cluster>/snapshot/{latest,fallback,maintenance,compaction_floor}` 等控制记录。文件或 S3 的 `mooncake_master_snapshot/<cluster>/batch-oplog/<snapshot_id>/` 下有 `descriptor.json`、`manifest.json`、`segments.bin`、`objects/<i>.bin` 及可选权重文件 | 加速重建、允许按安全边界裁剪旧日志。文件模式跨机恢复时，恢复方需要读到相同制品。[键与文件布局](src/ha/snapshot/batch_oplog/metadata.cpp#L250) · [发布与裁剪](src/ha/snapshot/batch_oplog/batch_oplog_snapshot_coordinator.cpp#L460) |
| 经典 TE 传输元数据 | 拥有资源的 TE 发布，本地 TE 在需要解析远端资源时查询。集中式插件按构建与 URI 支持 HTTP(S)、Redis、etcd | 默认前缀 `mooncake/`。简单段名使用 `ram/<segment>`，握手地址使用 `rpc_meta/<server>`，值是 JSON。可用 `MC_METADATA_CLUSTER_ID` 增加命名空间。含斜杠的段名直接拼在前缀后 | 内存注册、更新、首次发现或刷新。P2P 模式直接向对端取描述。[前缀与模式](../mooncake-transfer-engine/src/transfer_metadata.cpp#L317) · [段键](../mooncake-transfer-engine/src/transfer_metadata.cpp#L435) · [插件工厂](../mooncake-transfer-engine/src/transfer_metadata_plugin.cpp#L773) |
| 多租户配额策略 | 启用多租户时，Master 的策略存储连接器读写文件或 etcd | 选 etcd 时，`mooncake-store/<cluster>/tenant_quota_policy` 保存一份集群租户策略 YAML。实时用量由运行时维护 | 加载和更新准入策略。通过 `tenant_quota_connector_type`、`tenant_quota_connector_uri` 单独配置。[连接器构造](src/master_service.cpp#L587) · [策略存取](src/tenant/quota_policy_store.cpp#L413) |

以刚才的 `block-42` 为例，**Master 的在线查询入口始终是对象目录**。启用日志后，可以在某个二进制日志批次里找到该 key 对应的变更。启用集中式 TE 后，可以在 TE 的段记录里找到覆盖该副本地址的注册范围。想知道 `block-42` 当前有哪些可读副本，直接调用 Store 的 `GetReplicaList`。[对象查找](src/master_service.cpp#L4735) · [日志条目结构](include/ha/oplog/oplog_types.h#L85)

### TE 发布的数据细到哪一层

- **段描述**含段名、协议、版本等。以经典 RDMA 为例，还包含设备名、LID/GID、拓扑优先级，以及注册 buffer 的地址、长度和按设备组织的 lkey/rkey。TCP 等协议有各自的端点和 buffer 字段。[段描述序列化](../mooncake-transfer-engine/src/transfer_metadata.cpp#L611)
- **直接访问后端的接口**在 TE 的 `TransferMetadata` 内。集中式模式下，发布端的 `publishSegmentDesc` 调用 `storage_plugin_->set`；调用方在需要加载或刷新该段时，`getSegmentDescInternal` 调用 `storage_plugin_->getWithStatus`。删除记录走 `removeSegmentDesc`。这些调用以 TE 段名为索引，业务 key 不参与寻址。[发布与删除](../mooncake-transfer-engine/src/transfer_metadata.cpp#L816) · [读远端描述](../mooncake-transfer-engine/src/transfer_metadata.cpp#L1367)
- **握手地址**的 `rpc_meta/<server>` 记录含 `ip_or_host_name`、`rpc_port`、`metadata_version`。RDMA 建链所需的 QP 号等临时信息由两端 TE 在握手中交换；即便段发现使用集中式 KV，建立连接仍有对端交互。[RPC 记录](../mooncake-transfer-engine/src/transfer_metadata.cpp#L1945) · [RDMA 握手](../mooncake-transfer-engine/src/transport/rdma_transport/rdma_endpoint.cpp#L764)
- **部署方式**会改变你能在哪里看到记录。经典 TE 的 `P2PHANDSHAKE` 通过对端交换段描述。HTTP 元数据服务还可以与 Master 同进程，使用独立的内存 map；在相应配置下，Master 可在节点超时时辅助清理 HTTP 传输记录。另一套可选 TE 实现 TENT，在集中模式使用 `mooncake/tent/<segment>` 段描述，在 P2P 模式通过 peer RPC 获取。[经典 TE 的两种查询](../mooncake-transfer-engine/src/transfer_metadata.cpp#L1366) · [HTTP 服务内存表](include/http_metadata_server.h#L59) · [超时清理](src/master_service.cpp#L11693) · [TENT 注册表](../mooncake-transfer-engine/tent/src/runtime/segment_registry.cpp#L27)

**第一次访问 B 和重复访问 B 的外部依赖也不同。** 经典 TE 的 `openSegment` 按名称取得本地段 ID；已缓存的远端描述可以复用，需要装载时才向存储插件或对端请求。后台刷新时，临时不可达（`kUnavailable`）会保留现有描述，达到条件的连续权威缺失（`kNotFound`）才会使旧 handle 失效。因此同一个 TE 元数据后端抖动期间，首次访问 B 的请求与已经建立上下文的请求可能有不同表现。还应检查 B 的真实链路是否可用。[段名到本地 ID](../mooncake-transfer-engine/src/transfer_metadata.cpp#L1771) · [远端描述刷新](../mooncake-transfer-engine/src/transfer_metadata.cpp#L1527) · [缺失后的失效处理](../mooncake-transfer-engine/src/transfer_metadata.cpp#L1627)

### 副本复制、迁移与本地 SSD

Master 可决定做什么、给出源和目标、记录完成状态，实际复制工作由具备数据访问能力的节点执行。不同种类的任务使用不同的客户端交互。

| 操作 | Master 的责任 | 客户端或存储组件的责任 |
| --- | --- | --- |
| 复制或迁移内存副本 | 向可服务的 client 分派任务。`CopyStart` 或 `MoveStart` 校验源副本、准备目标与任务状态，后续 End/Revoke 结算对象元数据 | 客户端独立轮询 `FetchTasks`，在工作线程执行、传输数据、调用 End/Revoke，再用 `MarkTaskToComplete` 上报任务结果。任务完成与副本发布有各自的接口。[客户端执行复制](src/client_service.cpp#L4619) · [任务轮询与上报](src/client_service.cpp#L5436) · [Master 处理 CopyStart](src/master_service.cpp#L6599) |
| 从内存卸载到本地 SSD | 提供待卸载工作，收到成功报告后登记相应的 `LOCAL_DISK` 副本 | `FileStorage` 通过 `OffloadObjectHeartbeat` 取任务，用文件后端 `BatchOffload` 实际写盘，随后调用 `NotifyOffloadSuccess`。支持枚举持久索引的后端在重新登记磁盘段后，还能扫描本地对象并补报副本。[文件侧写入](src/file_storage.cpp#L675) · [卸载心跳](src/file_storage.cpp#L858) · [磁盘索引重登记](src/file_storage.cpp#L1544) · [Master 补录副本](src/master_service.cpp#L8432) |
| 从本地 SSD 提升回内存 | 在启用相应功能时，协调候选，`PromotionAllocStart` 分配处理中的内存副本，成功通知按具体分配 ID 发布它 | 磁盘节点领取提升工作，从盘读到 staging buffer，调用 `PromotionWrite` 写目标内存，随后报告结果。按 ID 收尾可避免误提交另一项并发分配。[磁盘侧提升](src/file_storage.cpp#L1096) · [Master 记录目标 ID](src/master_service.cpp#L9416) |

本地 SSD 的重登记也揭示了恢复来源的差异。持久索引可以枚举“哪些 key 的文件还在”，因此磁盘客户端有材料补报对象。普通内存段的挂载信息只有资源范围；单靠这段范围，无法反推哪些字节原来属于哪个业务 key。[扫描磁盘对象](src/file_storage.cpp#L1544) · [内存挂载字段](include/types.h#L505)

### 按一次失败定位交互边界

| 现场现象 | 首先区分什么 | 可直接核对的位置 |
| --- | --- | --- |
| Master 的管理 HTTP 能连，但 HA 客户端尚未连上业务 RPC | 是进程存活、正在恢复，还是已经公布就绪地址？ | `/health` 的 `service_ready`、`ha_state` 与客户端拿到的 Leader 视图。[管理状态](src/master_admin_service.cpp#L503) · [就绪发现](src/client_service.cpp#L763) |
| 切主后能查到部分对象，某个内存 key 却报未就绪 | 备机恢复的该端点是否已被对应 owner 重挂载？该 key 是否还有另一份可读副本？ | Master 的可读过滤、B 的 `ReMountSegment` 和端点修复。[副本筛选](src/master_service.cpp#L4654) · [端点恢复](src/master_service.cpp#L1484) |
| 查询已返回 B 的副本，真正发读时打不开段或握手失败 | Master 已回答“在哪里”。接下来区分 TE 本地缓存、段描述查询、握手地址和实际对端连接 | 查看返回的 `transport_endpoint_`，据所用模式沿 `openSegment → getSegmentID` 或对端握手跟踪。[段解析](../mooncake-transfer-engine/src/transfer_engine_impl.cpp#L732) · [握手元数据](../mooncake-transfer-engine/src/transfer_metadata.cpp#L1945) |
| 存储节点仍有空闲内存，但新 Put 失败 | 是租户预算不允许增长，还是可服务的段、指定放置或副本数无法满足？ | 先区分 `TENANT_QUOTA_EXCEEDED` 与 `NO_AVAILABLE_HANDLE`，再查目标段存活与分配配置。[租户准入](src/tenant/quota_policy.cpp#L180) · [分配失败分支](src/master_service.cpp#L4996) |

## 单机性能与容量

同一 C++ Store 集群内，**一个就绪的活动 Master** 为全部租户提供普通对象查询、写分配与提交。并行 RPC、分区锁和按 key 的锁提高单机并发，备机提高可接管性。启用 OpLog 后，前台线程可并行提交变更，后台由一个有序写线程批量推进同一条持久化前缀。具体负载下先受限于 CPU、锁竞争、内存还是日志写入，需要分别测量。[RPC 分发](src/rpc_service.cpp#L2061) · [对象路由分区](include/metadata/object_route.h#L383) · [日志写线程](src/ha/oplog/ordered_oplog_writer.cpp#L515)

### 沿实际调用链拆解单次请求的成本

| 增长的量 | 哪条路径跟着做更多工作 | 怎样验证因果关系 |
| --- | --- | --- |
| client 数 | 普通 `PutStart` 在 client 表读锁下调用 `GetRetainingClientIdsLocked`。该函数遍历存活记录，并为此次请求构造一份客户 ID 集合 | 保持可分配段数、并发度和写速率相同，只增加已登记客户端，观察 `PutStart` CPU 和延时。这个扫描发生在取得 key 写 guard 前。[集合构造](src/master_service.cpp#L1552) · [写路径调用点](src/master_service.cpp#L5417) |
| 段名和分配注册数 | 普通内存放置枚举可服务段名，并复制名称、分配注册和 owner 索引形成快照，然后才调用策略选段。相同段名下可以有多个注册 | 固定 client 数、key 数及池总容量，将相同容量切成数量不同的段，分别记录实际段名数和注册数。[可服务段与快照](include/allocation_strategy.h#L142) · [内存放置调用点](src/master_service.cpp#L4967) |
| 每个对象的副本数 | 即便只读一个 key，Master 也逐副本判断可读性、物化描述符，再编码响应；End 也要处理本次对应的副本状态 | 固定对象数和查询命中率，改变每个对象的副本数，测查询 CPU、响应字节及 P99。业务 payload 大小在此实验中可保持不变。[逐副本构造读结果](src/master_service.cpp#L4660) · [提交副本状态](src/master_service.cpp#L5522) |
| 竞争集中度与恢复工作量 | 热点 key 汇聚在同一槽；同组 key 还可共享读租约。恢复已记账内存段时，大范围重挂载会占用 Master 的独占状态锁并扫描目录 | 把“均匀 key、单热 key、同组多 key、切主后重挂载”作为不同实验。后两类影响的共享状态不同，平均吞吐会掩盖尾延迟。[共享租约](include/object_metadata.h#L315) · [恢复扫描](src/master_service.cpp#L1313) |

对本文的**一个全新远端单副本内存 Put**，成功且无重试时，控制路径有 Start、End 两次业务 RPC；普通未缓存 Get 有一次查询 RPC。可以先用 `2 × 新 Put/s + 未缓存 Get/s` 对照预期的前台 RPC 量，再单列批量、重试、心跳和任务。举例说，每秒一万次这种新 Put 与两万次这种 Get，对应约四万次前台控制 RPC。这只是工作负载换算，不能当作当前机器的吞吐实测。[写路径](src/client_service.cpp#L2100) · [读路径](src/client_service.cpp#L1390)

### 为性能和容量分别建立基线

| 后续要验证的边界 | 怎样把它从其他因素里分出来 | 优先记录的量 |
| --- | --- | --- |
| 单机查询与写入吞吐 | 分开测单 key 查、批量查、新 key 写；再分别用均匀 key、热点 key 和同组 key。普通读包含副本筛选与续租，普通新写涉及分配与提交两个控制 RPC | 完成的 key/s、RPC/s、命中率、分操作 P50/P99、Master 线程 CPU 和锁等待 |
| 单机对象目录容量 | 固定副本数、key 长、租户数和组策略，预热后逐步增加常驻 key，以 `ΔRSS / Δkey` 或 `ΔPSS / Δkey` 估算**该负载下**每个对象的增量成本。再单独改变副本数、key 长、组或租户数量。增加租户还会增加每个 Namespace 的固定结构 | Master 进程 RSS/PSS、`master_key_count`、实际副本数、淘汰/失败数、数据池占用。记录是否到达稳态，以及分配器保留内存的影响 |
| 挂载与后台处理压力 | 固定 key 数，独立增加 client/segment 数，或触发下线、淘汰和重挂载。观察相同前台负载下尾延迟的变化 | `master_active_clients`、`master_client_offboarding_queue_depth`、前台 P99、段数、CPU |
| HA 的附加成本与恢复窗口 | 用相同负载比较关/开 OpLog，分别观测主节点确认、日志持久、备节点应用。用相同对象数比较从空回放和从快照恢复 | 以 `durable_prefix.last_seq` 与备机的 `ha_oplog_applied_sequence_id` 之差衡量已持久、待回放的条目；另记故障到 Leader 就绪和首次成功读取的时间。开启编译选项 `MOONCAKE_ENABLE_OPLOG_PERF_METRICS` 后还可采集批记录的 `ha_batch_record_commit_to_durable_us`。[写入端采样](src/ha/oplog/ordered_oplog_writer.cpp#L594) · [备机应用进度](src/ha/oplog/oplog_applier.cpp#L133) |

**容量指标有两个口径。** `master_total_capacity_bytes` 与 `master_allocated_bytes` 度量挂载内存池总量与分配量。要回答「这台 Master 能管理多少对象」，要把进程 RSS/PSS 同 `master_key_count` 和副本分布对齐。在相同的 1 TiB 业务数据下，使用 64 KiB 对象比使用 1 MiB 对象多出 16 倍的 key，目录、租约和副本记录的数量也随之变化。两种负载可以消耗相同的数据池字节，却对 Master 造成明显不同的压力。[内存池与 key 指标定义](src/master_metric_manager.cpp#L29) · [HA 指标定义](src/ha_metric_manager.cpp#L151)

仓库的 `master_bench` 适合做第一组对照。它直接使用 `MasterClient`，写测试在 `PutStart` 与 `PutEnd` 之间省略真实 TE 搬运，因而主要体现控制 RPC 的成本。批量吞吐按完成的 key 计，Get 和 BatchGet 还把 `OBJECT_NOT_FOUND` 计作完成。比较结果时同时看成功命中、RPC 数与单次延时；需要分析端到端读写时，再使用实际 Store Client 并分别记录查询和传输耗时。[压测实现](benchmarks/master_bench.cpp#L190) · [批量计数](benchmarks/master_bench.cpp#L246) · [Master 指标入口](src/master_admin_service.cpp#L1447)

本版本的两条架构约束由此可以分别表述。**服务能力**取决于单个活动 Master 处理控制请求和后台工作的能力；增加备机改善接管，增加存储节点可能同时增加单次放置的元数据工作。**目录容量**取决于活动进程能常驻多少对象记录、副本、段以及各类索引；增加远端 DRAM 可以提高数据池容量，却仍需由该进程维护新增资源的目录。由这两点可以设计压测，但尚不能推断部署中的首要瓶颈或给出最大 key 数。
