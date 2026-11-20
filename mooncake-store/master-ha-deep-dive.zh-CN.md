# Mooncake Store Master 选主与高可用源码详解

**谁当主由外部协调后端裁决，谁能接管旧目录取决于备机追到了哪一段持久历史。** 两台 Master 不互投选票。以 etcd 为例，两者竞争一个带租约的键。胜者先取得任期，再接管日志、恢复目录、启动业务监听，最后才把可发现的地址写入这个键。只打开 `enable_ha` 也能切换主节点。若还要求新主接着回答旧 key 在哪里，则需要开启 OpLog，并满足相应的恢复条件。[选主循环](src/ha/leadership/master_service_supervisor.cpp#L505) · [备机控制器选择](src/ha/standby_controller.cpp#L468) · [就绪发布](src/ha/leadership/master_service_supervisor.cpp#L968)

本文以本地 C++ `mooncake_master` 工作树 `ywh-read` 为准，基线 `4704c67f13ff`，包括现有本地修改。下文用 M1 表示旧主，M2 表示接管者，B 是持有对象字节的存储节点，C 是读客户端。源码里的 `primary` 和 `leader` 在服务阶段指同一个 Master。在预热阶段，一个进程可以已经拥有领导权，却仍未提供可用的业务服务。[总体架构](control-plane.zh-CN.md) · [普通读写与副本流程](master-core-flows.zh-CN.md)

正文可以按两个问题进入。选主从 [etcd 的两次条件写](#etcd-上的两次条件写) 开始。元数据 HA 从 [业务写的确认条件](#一次-put一次-remove-和一次权重发布分别确认到哪里) 开始。想按时间跟一次故障，可直接看 [备机晋升](#备机如何从跟随日志走到对外服务) 和 [同一个 key 的恢复结果](#同样收到-putend-成功为什么读到的结果可能不同)。

## 先看配置与组件

| 当前配置 | 如何选出业务主节点 | 接管者从哪里取得目录 |
| --- | --- | --- |
| 关闭 HA（示例配置的默认值） | 启动单个 Master，直接注册并启动业务 RPC | 这条启动路径没有 HA 备机回放 |
| 开 HA，关 OpLog | etcd、Redis 或 Kubernetes Lease 可协调多个候选进程，取决于编译选项 | `NoopStandbyController` 导出空上下文。备机可以接任，原主的普通内存对象目录不会由选主同步过来 |
| 开 HA 与 OpLog，关批日志快照 | etcd 或 Redis 选主，也由所选 HA KV 后端保存日志 | 备机读批次并维护目录，晋升时做最后追赶，再导出对象、段和权重元数据 |
| 再开 `enable_oplog_snapshot` | 这份代码要求 **etcd + HA + OpLog** | 备机可以从快照加后续日志恢复，也可在满足条件时从完整日志起步。目录状态可以分块移交给新主 |

这几个开关分别控制外部协调、目录复制和快照引导。HA 配置还要求后端连接信息。使用同一组选举资源和集群标识的候选者才会竞争同一个领导权。备机要由部署方启动，持续有一个可接管进程也是故障恢复的前提。[示例配置](conf/master.yaml#L46) · [启动校验](src/master.cpp#L1494) · [后端编译开关](include/ha/ha_types.h#L71) · [快照配置校验](include/ha/snapshot/batch_oplog/config.h#L12) · [备机依赖](src/ha/standby_controller.cpp#L29)

| 在源码里看到的量 | 它回答的问题 |
| --- | --- |
| `LeadershipSession.owner_token` | 这次续租、发布或释放是否属于持有该会话的候选者？具体校验方式由后端实现 |
| `MasterView.view_version` | 客户端观察到的是哪一届主？即使主机地址重用，也有独立的视图版本 |
| `producer_view` | 打开 OpLog 后，后端当前允许哪个任期推进日志？ |
| `durable_prefix = {batch_id, last_seq}` | 哪个连续批次以及哪条记录已得到日志后端确认？ |
| 备机的 `applied_cursor` | 这台备机自己的内存目录已处理到哪一批、哪一条？ |
| 对象副本描述符与挂载状态 | 新主即使有这个 key，能否向 C 返回一个指向 B 的可用地址？ |

视图版本、批号、日志序号属于不同的编号空间。例如换一届主不需要重编旧批次的序号。备机落后三批也不能推断它少了三个对象，一批里可以有多条变更。[会话和视图类型](include/ha/ha_types.h#L106) · [日志前缀](include/ha/oplog/oplog_batch_types.h#L15) · [晋升上下文](include/ha/standby_controller.h#L23) · [副本可读判断](src/master_service.cpp#L4675)

## Master 怎样赢得一个任期

两个 Master 进程 M1、M2 指向同一个选主后端和集群命名空间时，各自运行 `MasterServiceSupervisor`。它们之间没有拉票 RPC，也没有由 Master 自己维护的多数派票数。每个 Supervisor 先读协调器视图。有已发布的地址就作为备机跟随该视图。读不到地址就尝试获取领导权。两个候选即使同时判断“没有 Leader”，它们仍要竞争后端的同一份排他记录。接口分别返回 `ACQUIRED` 和 `CONTENDED`。只有持有 `LeadershipSession` 的分支会离开竞选循环，进入晋升。单纯“看不到就绪地址”并不能授权一个候选启动服务。[竞选循环](src/ha/leadership/master_service_supervisor.cpp#L525) · [协调器接口](include/ha/leadership/leader_coordinator.h#L21) · [会话与视图字段](include/ha/ha_types.h#L106)

### etcd 上的两次条件写

以 M1、M2 同时冷启动为例，图中假设 M1 到达 etcd 的事务先提交。该次竞争的结果取决于条件事务的提交顺序。源码没有按节点名、部署顺序或备机追赶进度给候选排序。[etcd 竞争入口](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L210) · [追赶发生在竞选成功之后](src/ha/leadership/master_service_supervisor.cpp#L625)

```mermaid
sequenceDiagram
    participant M1 as 候选 Master M1
    participant E as etcd
    participant M2 as 候选 Master M2
    participant C as Store Client
    M1->>E: 申请 lease M1，以不存在为条件创建预热键
    E-->>M1: 创建成功，返回本届创建 revision
    M2->>E: 用 lease M2 对同一个键尝试条件创建
    E-->>M2: 条件不成立
    M2->>E: 撤销 lease M2，读视图并等待变化
    C->>E: 读 master_view
    E-->>C: 键值为预热标记，客户端解释为空视图
    M1->>E: 为 lease M1 启动持续续租
    M1->>M1: 晋升、恢复、安装失主回调并启动 RPC 监听
    M1->>E: 比较自己写入的预热值并写入 M1 的地址，保留 lease
    C->>E: 变化通知后重新读视图
    E-->>C: M1 的 RPC 地址与本届创建 revision
    C->>M1: ServiceReady 探测并核对软件版本
```

**第一次条件写决定谁拥有本届任期。** `EtcdLeaderCoordinator::TryAcquireLeadership` 先申请 lease，用其 ID 的十进制字符串做 `owner_token`，把 `__mooncake_service_warming__:` 与 token 拼成值，调用 `CreateWithLease` 写 `mooncake-store/<cluster>/master_view`。下面是 C++ 封装实际调用的 Go 事务。第一行比较键的创建 revision 是否为零，第二行把新键绑定本次 lease，第三行在同一事务中提交。失败的 M2 撤销自己的多余 lease，读取当前视图后返回竞争失败。即使 M1 尚未公开地址，这个已存在的预热键也足以挡住 M2。[C++ 申请和竞争失败处理](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L216) · [创建事务](../mooncake-common/etcd/etcd_wrapper.go#L643) · [键与 token](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L627)

```go
resp, err := txn.If(clientv3.Compare(clientv3.CreateRevision(k), "=", 0)).
    Then(clientv3.OpPut(k, v, clientv3.WithLease(clientv3.LeaseID(leaseId)))).
    Commit()
```

**第二次条件写决定哪个地址可以被发现。** RPC 监听启动后，Supervisor 调用以下 C++ 代码。`expected_value` 要求键上仍是 M1 当时写的那个 token。若 M1 在预热期间停顿到 lease 过期，M2 即便已经获取同名键，M1 恢复运行时也无法用旧 token 把地址覆盖回去。`preserve_lease` 使公开后的地址继续与原 lease 同生共死。若此前发布实际成功、回复却丢了，代码复读地址与任期，两者都与该会话相同就按成功处理。[对外发布与幂等复查](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L293) · [保留原租约的 Go 操作](../mooncake-common/etcd/etcd_wrapper.go#L1158) · [监听与发布顺序](src/ha/leadership/master_service_supervisor.cpp#L928)

```cpp
const auto warming_value = MakeServiceWarmingValue(session.owner_token);
err = EtcdHelper::TxnCompareAndPut(
    {{.key = master_view_key_,
      .kind = EtcdHelper::TxnCompareKind::kValueEquals,
      .expected_value = warming_value}},
    {{.key = master_view_key_,
      .value = session.view.leader_address,
      .preserve_lease = true}});
```

追同一个故障时，最好把三个 ID 写在不同列。etcd **lease ID** 标识这次候选取得的租约，撤销时操作的是这张 lease。**view_version** 取第一次创建键时的事务 revision。普通读取返回该键的 `CreateRevision`，所以从预热改成地址仍属同一任期。键过期后重建才有新任期。**OpLog sequence ID** 表示业务变更在恢复历史中的位置。一次任期内可以生产许多条。排查“新主有没有追平”要看日志前缀和游标，单看 view 的数字大小只能说明任期先后。[创建时返回 revision](../mooncake-common/etcd/etcd_wrapper.go#L652) · [读取创建 revision](../mooncake-common/etcd/etcd_wrapper.go#L578) · [日志序号](src/ha/oplog/ordered_oplog_writer.cpp#L297)

### 续租、发现失主与旧连接的边界

赢得事务后，Supervisor 马上建立 `LeadershipRenewalGuard`，把续租和可能很慢的日志追赶并行起来。guard 默认每秒检查 `RenewLeadership`。在 etcd 实现中，第一次调用创建阻塞在 `KeepAlive` 的线程，后续检查观察这条线程的状态。Go 封装另建专用于 lease 的 etcd 客户端，以便普通 Store 连接重置时仍能续租。首调的 `WaitKeepAliveReady` 等的是本地注册了 keepalive 上下文。它本身不能证明下一次网络续租也一定成功。etcd 默认 lease TTL 是 5 秒，`ha_leader_lease_ttl_sec` 可设 2 至 60 秒。1 秒检查间隔与后端授予的 TTL 是两种时间。[guard](src/ha/leadership/master_service_supervisor.cpp#L98) · [启动后台 KeepAlive](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L363) · [独立连接](../mooncake-common/etcd/etcd_wrapper.go#L934) · [启动确认条件](../mooncake-common/etcd/etcd_wrapper.go#L1000) · [默认值](include/types.h#L111) · [配置范围](src/master.cpp#L330)

服务前还会检查本届续租是否有效，并安装失主回调。运行中 keepalive 通道关闭或出错后，协调器核对会话 token，再以 `exchange(false)` 使回调至多触发一次。Supervisor 将管理端服务可用性设为 false、清掉 Leader 标签、切到 standby 状态并停止监听。已进入 worker 的处理还会排空，随后停止该任期的 OpLog writer，释放 lease 并重新进入竞选循环。能主动完成退出时，可以显式撤租加快交接。进程被强杀后，只能等待服务端判定 lease 过期。仓库有专门对照 SIGTERM 和 SIGKILL 的测试。[服务前复查与失主回调](src/ha/leadership/master_service_supervisor.cpp#L844) · [一次性回调](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L373) · [排空顺序](src/ha/leadership/master_service_supervisor.cpp#L1023) · [两种退出的用例](tests/ha/leadership/high_availability_test.cpp#L2225)

从这条调用链还能解释两种故障。如果是业务 worker 饱和，但独立的 keepalive 线程仍能续租，仅凭业务延迟上升不会使其他候选获得租约。如果协调后端无法完成条件写，即使两台 Master 都在运行，也无法由这次竞争产生可确认的新主。这两种情况需要分别看业务 RPC 与后端事务的状态。[独立的续租循环](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L363) · [获取失败分支](src/ha/leadership/master_service_supervisor.cpp#L531)

**选主键直接控制的是服务发现。** 它的变更不会瞬时撤回客户端已经排队的请求、业务线程已经拿到的锁，或已经交给 TE 的远端地址。失主回调让旧服务停止接收并排空。开启 OpLog 时，新的生产者任期与批提交事务的比较条件再阻挡旧 writer 向恢复历史追加记录。讨论网络分区时，应逐一说明所指的是“仍可从协调器发现”“旧业务调用还在执行”还是“可以向权威日志提交”。三者的判定位置和时间都不同。[服务退出](src/ha/leadership/master_service_supervisor.cpp#L884) · [认领生产者任期](src/ha/oplog/oplog_batch_storage.cpp#L191) · [提交事务的任期条件](src/ha/oplog/oplog_batch_storage.cpp#L377)

### Redis 和 Kubernetes 与 etcd 的差异

| 实现 | 决定领导权的记录和任期来源 | 地址何时可见 | 续租与视图观察 |
| --- | --- | --- | --- |
| etcd | 同集群的 `master_view` 只能条件创建。创建 revision 为任期 | 先预热，RPC 监听后以值比较事务公开地址 | clientv3 KeepAlive。等待者先安装 watch 再读，收到事件重新读，无法安装 watch 时短轮询。[选主与视图](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L197) · [watch 顺序](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L442) |
| Redis | Lua 原子执行 `EXISTS → INCR(master_view_version) → HSET(master_view) → PEXPIRE`。hash 和计数器共享 cluster hash tag | 竞争成功的 Lua 已经写入真实 `leader_address`，所以恢复中的新主可以先被发现，RPC 连接仍可能失败 | 固定采用默认 5 秒 TTL，续租间隔为 TTL/3、最低 200 ms。续租、删除分别核对 `owner_token` 后才执行 `PEXPIRE`、`DEL`。视图变化按 200 ms 间隔轮询。[Lua 脚本](src/ha/leadership/backends/redis/redis_leader_coordinator.cpp#L36) · [实际地址参数](src/ha/leadership/backends/redis/redis_leader_coordinator.cpp#L353) · [轮询](src/ha/leadership/backends/redis/redis_leader_coordinator.cpp#L547) · [键与续租间隔](src/ha/leadership/backends/redis/redis_leader_coordinator.cpp#L670) · [间隔计算](src/ha/leadership/backends/redis/redis_leader_coordinator.cpp#L849) |
| Kubernetes | 在指定 namespace/name 使用 client-go `LeaseLock`，holder identity 为 RPC 地址，`leaseTransitions` 为视图版本 | 读取 holder 得到地址。Go 包装层在 `renewTime + leaseDurationSeconds` 已过期时屏蔽旧 holder | 固定 lease duration 5 秒、renew deadline 3 秒、retry period 1 秒。client-go 负责实际续租，C++ 用 `WaitLost` 接收失主信号。客户端视图观察为 200 ms 轮询。[参数](src/ha/leadership/backends/k8s/k8s_leader_coordinator.cpp#L21) · [竞争与任期](src/ha/leadership/backends/k8s/k8s_leader_coordinator.cpp#L108) · [client-go 配置](../mooncake-common/k8s-lease/k8s_lease_wrapper.go#L138) · [过期识别](../mooncake-common/k8s-lease/k8s_lease_wrapper.go#L213) · [失主监听](src/ha/leadership/backends/k8s/k8s_leader_coordinator.cpp#L202) · [轮询](src/ha/leadership/backends/k8s/k8s_leader_coordinator.cpp#L264) |

这里有一个容易在阅读接口时误解的默认实现。`LeaderCoordinator::PublishServiceReady` 默认直接返回成功，只有 etcd 协调器覆写成两阶段发布。三种后端的 Supervisor 都会在监听后调用该方法，**该行返回成功的后端含义却不同**。配置上，当前 Store 允许 etcd、Redis 与 OpLog 配合，Kubernetes 只承担此处的选主与发现。批日志快照要求同时启用 HA、OpLog 并选择 etcd 后端。[接口默认行为](include/ha/leadership/leader_coordinator.h#L31) · [OpLog 配置校验](src/master.cpp#L1504) · [快照模式校验](include/ha/snapshot/batch_oplog/config.h#L12)

### 客户端如何发现并连上新主

客户端传入 HA 入口时，`ConnectToMaster` 创建对应协调器，先 `ReadCurrentView`，空视图则等待视图变化，首次等待预算 30 秒。发现地址后通过 `SwitchLeader` 连接。首次连接失败会由初始化路径返回错误，只有成功后才启动长期视图监控线程。直接传入单个 Master 地址走另一个分支，心跳恢复时也只重连原地址。启用服务端 HA 本身不能替客户端改变发现方式。[首次发现](src/client_service.cpp#L763) · [等待参数](src/client_service.cpp#L74) · [直接连接](src/client_service.cpp#L807) · [心跳恢复分支](src/client_service.cpp#L5736)

```mermaid
sequenceDiagram
    participant C as 已连接的 Store Client
    participant E as etcd 视图
    participant M2 as 新主 M2
    C->>E: WaitForViewChange，提交已知旧任期
    E-->>C: 旧键删除或读到新主预热，当前无地址
    C->>C: 在锁内核对旧任期，清除对应的已知视图
    M2->>E: 监听启动后发布新地址
    C->>E: 重读视图
    E-->>C: M2 地址与新任期
    C->>M2: 通过探测连接执行 ServiceReady
    alt RPC 可达且服务端版本与本地一致
        C->>C: 切换前台与控制连接池，保存新视图
    else RPC 不通或版本不匹配
        C->>C: 保留失败结果，后续监控或心跳再次尝试
    end
```

正常监控线程每轮向协调器提交已知的 `view_version`。etcd watch 只是通知「请重读」。客户端以重新读出的值决定是否切换。空视图分支会在锁内确认当前已知版本与先前观察仍相符，再清理 `current_master_view_`，避免迟到的空结果覆盖心跳线程刚装好的新视图。连续 Ping 失败达到阈值，心跳线程也会主动向协调器读一次，两条路径最终共用 `SwitchLeader`。[etcd 重读](src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp#L475) · [空视图并发保护](src/client_service.cpp#L896) · [心跳重查](src/client_service.cpp#L5736)

下面是 `SwitchLeader` 中握着 `leader_switch_mutex_` 做的两项判断。如果当前已有视图，迟到的小版本直接被忽略。同版本、同地址、前次 Ping 正常则复用连接。其余情况进入 `MasterClient::Connect`，在 HA 运行期通过独立的探测池发 `ServiceReady`，核对服务端与本地版本字符串，再切前台 RPC 池并保存新视图。`ServiceReady` 的服务端实现只返回版本。它验证这个 RPC 端点可达且软件版本匹配，并不证明某个 key 的内存段已完成重挂载。[切换判定](src/client_service.cpp#L840) · [探测与切池](src/master_client.cpp#L566) · [服务端探测响应](src/rpc_service.cpp#L1620)

```cpp
if (target_view.view_version < current_view.view_version) {
    return ErrorCode::OK;
}

if (target_view.view_version == current_view.view_version &&
    target_view.leader_address == current_view.leader_address &&
    last_ping_success_.load()) {
    return ErrorCode::OK;
}
```

## 元数据 HA 如何记录和恢复一次变更

### 一次 Put、一次 Remove 和一次权重发布分别确认到哪里

设存储节点 B 已经收到 `block-42` 的字节。此时即便 B 很健康，新主将来能否定位它，仍取决于目录记录。普通 `PutEnd` 在 key 写锁内执行 `replica.mark_complete()`，随后序列化 `MetadataPayload`。其中有 writer 的 client ID、对象大小、各副本描述符、组和会话、硬固定状态、校验和及放置关联信息。读租约截止时间在晋升后重新授予。日志内容由这些字段编码，不含对象字节。[普通提交](src/master_service.cpp#L5590) · [序列化字段](src/master_service.cpp#L11794)

```mermaid
sequenceDiagram
    participant C as 写入客户端
    participant M as 活动 Master
    participant W as 有序日志写入器
    participant K as HA 后端
    participant S as 备机
    C->>M: PutEnd，B 已收完数据
    M->>M: 标记 COMPLETE，构造目录记录
    M->>W: Reserve 与 Commit
    W-->>M: 返回序号或入队错误
    M-->>C: 普通 PutEnd 可返回成功
    W->>K: 在本任期提交批次并推进连续前缀
    K-->>W: 确认事务
    S->>K: 读取前缀和后续批次
    S->>S: 按序应用到备机目录
```

图中展示的是客户端先收到回复的一种时序。日志线程也可能先提交。决定故障语义的是业务线程要等待哪一个条件。看 `PutEnd` 末尾的实际分支，`AppendOpLogVisibleBeforeDurable` 的返回值代表在本进程内取得序号。记录入队失败只写告警，之后仍可走到函数末尾的 `return {};`。因此某些已确认的 Put 甚至可能没有进入待写队列，仅用“备机比后端慢几条”无法估算所有已确认写的恢复缺口。[PutEnd 失败处理](src/master_service.cpp#L5651) · [返回的序号](src/master_service.cpp#L11894)

```cpp
auto result = AppendOpLogVisibleBeforeDurable(
    OpType::PUT_END, object_id.tenant_id.value(), key, payload);
if (!result) {
    LOG(WARNING) << "PutEnd: OpLog queue failed for key=" << key
                 << ", err=" << static_cast<int>(result.error());
}
```

| 操作（HA 与 OpLog 已开启） | 业务成功时已满足的条件 | 若在这个时刻失主 |
| --- | --- | --- |
| 普通内存 PutEnd | 活动 Master 已完成副本状态更新，尝试记录日志 | 尚未进入已提交前缀时，即使 B 仍有字节，恢复目录也可能找不到这次写 |
| 普通 Remove | 成功预留并提交 REMOVE 到队列，然后在同一把 key 锁下将目标标为 REMOVED。预留或入队失败则直接返回错误 | 若前一次 Put 已持久化而这次删除尚未持久化，新主可能恢复旧记录。删除日志提交后，旧主上的异步回调才按记录的副本 ID 做物理收尾 |
| CommitWeightImport 的实际版本变更 | 已允许权重元数据变更时，校验整组后排入权重元数据日志，持久回调执行 Publish，调用线程等到结果。幂等无变更另有捷径 | 成功确认的这一版发布可在后端保留其记录的前提下重放。成员对象的副本和存储节点仍分别影响可读性 |

删除时先保存具体的 replica ID，可以防止旧删除回调误清理同名的新对象。权重操作的等待条件在源码里只有两行，成功来自发布回调，写入器停止等错误也有专门的通知通道。因此“调用已入队”“后端已提交”和“调用者看见成功”要按具体 RPC 解读。[先排队再标记](src/master_service.cpp#L7431) · [删除回调](src/master_service.cpp#L1905) · [权重日志能力开关](src/master.cpp#L384) · [权重提交与幂等条件](src/weight_store_manager.cpp#L321) · [完成等待](src/weight_store_manager.cpp#L62) · [持久化错误通知](src/master_store_backend.cpp#L47)

```cpp
completion->cv.wait(lock, [&] { return completion->result.has_value(); });
return std::move(*completion->result);
```

### 日志写入器如何给并发变更排序并隔离旧主

`ReserveBatch(n)` 在互斥锁下检查能否接受请求及开放等待槽数，容量不足返回 `TASK_PENDING_LIMIT_EXCEEDED`。预留只分配 reservation ID，放弃预留不消耗日志序号。`Commit` 验证 reservation 和条目后才执行 `entry.sequence_id = impl_->next_sequence_id++;` 并入队。成功入队的变更由此获得提交给 writer 的顺序，同一任期的后续批次继续使用连续序号。写线程把连续记录合成批，只有当前批被后端确认后才推进前缀、唤醒相应等待者并交给另一个线程执行回调。需要原子写入多项的 `CommitBatch` 组不会被拆到两份批记录中。[预留](src/ha/oplog/ordered_oplog_writer.cpp#L273) · [分配序号](src/ha/oplog/ordered_oplog_writer.cpp#L320) · [保持同组同批](src/ha/oplog/ordered_oplog_writer.cpp#L82) · [持久确认](src/ha/oplog/ordered_oplog_writer.cpp#L605)

以旧主 M1 的任期 17 为例。后端当前的 `durable_prefix` 是批 9 的最后一条 100，M1 将第 101 至 104 条打成批 10。除了验证批号正好加一、首序号正好接续，HA 生产路径还在后端做两次值比较。下面节选第一个条件，它随写批事务一同提交。[活动主注入任期](src/master_service.cpp#L11839) · [连续性校验](src/ha/oplog/oplog_batch_storage.cpp#L357) · [完整事务](src/ha/oplog/oplog_batch_storage.cpp#L376)

```cpp
txn.compares.push_back(
    {.key = BuildProducerViewKey(cluster_id_),
     .kind = KvCompareKind::kValueEquals,
     .expected_value = std::to_string(*producer_view_version)});
```

```mermaid
sequenceDiagram
    participant M1 as 旧主 M1，任期 17
    participant K as HA 后端
    participant M2 as 候选 M2，任期 18
    M1->>K: 提交批 10，比较 producer_view 等于 17、前缀等于批 9 序号 100
    alt 批 10 的事务先成功
        K->>K: 同时写批 10 并推进前缀至 104
        M2->>K: 认领 producer_view 为 18
        M2->>K: 从已推进的前缀追赶至 104
    else M2 先从 17 切换到 18
        M2->>K: CAS 认领 producer_view 为 18
        K-->>M1: 旧任期事务比较失败
        M1->>M1: 重读任期，写入器进入终止状态
        M2->>K: 追赶仍有效的前缀，再从它续写
    end
```

第二个比较要求此前的 `durable_prefix` 与预期一致，成功动作一次写入 `batches/00000000000000000010` 和新的 `durable_prefix=(10,104)`。两项一起生效，备机据此知道应该读到哪里。如果事务成功但回包丢失，写入器会核对任期、后端前缀，并逐项确认已存在的批记录与本次相同，然后才能判作幂等成功。若任期已经改变，会优先返回事务冲突，即使看到相同批也不能凭它恢复旧主写资格。一旦新主成功切换了 `producer_view`，旧主的批事务便不能再推进后端前缀。旧进程是否已经拒绝所有在途业务请求另受失主监控和服务关闭时序约束。[单调认领任期](src/ha/oplog/oplog_batch_storage.cpp#L191) · [事务及不确定结果核实](src/ha/oplog/oplog_batch_storage.cpp#L383) · [旧主被隔离的测试](tests/ha/oplog/oplog_batch_storage_test.cpp#L620)

etcd 与 Redis 分别实现同一套 `HaKvBackend::Txn` 接口。etcd 将比较条件和 puts 转成 `EtcdHelper::TxnCompareAndPut`。Redis 在一次 `EVAL` 中先检查所有比较条件，再对实际键执行 SET，并用 ZADD 把逻辑键写入有序索引，供备机取一个区间的批次。Redis 的实际键带相同集群 hash tag，如 `mooncake-store/{prod}/oplog/durable_prefix`。这里的“已持久”具体指 **Mooncake 已取得 HA 后端写批事务的成功语义**。Redis 调用点只等待脚本回复，后端自身发生主从切换或整集群故障时能保留多少历史，取决于所部署后端的持久化与复制条件。[etcd 事务](src/ha/kv/etcd_ha_kv_backend.cpp#L93) · [Redis 事务脚本](src/ha/kv/redis_ha_kv_backend.cpp#L25) · [键映射](src/ha/kv/redis_ha_kv_backend.cpp#L130) · [Redis 成功与错误返回](src/ha/kv/redis_ha_kv_backend.cpp#L455)

遇到可重试的后端错误，writer 设置 `accepting=false`，暂停发放新预留，对同一批从 1 ms 开始指数退避，上限 1 s。成功后恢复准入。未能核实为幂等成功的事务比较失败归类为 `kFenced`，其他不可重试错误也会进入终止态，由 Supervisor 关闭此任期的服务。区分主备各自的重试配置可以解释故障期间的表现。`batch_oplog_retry_timeout_sec` 默认 180，备机在最终追赶路径确实读取它。当前生产主写入器构造只设置批大小和起始前缀，`OrderedOpLogWriterConfig::retry_timeout` 保持默认 0，故单靠可重试错误没有这个固定的 180 秒主端退位上限。失主监测、主动停止或后续遇到不可重试错误仍可能结束任期。[重试分类](src/ha/oplog/ordered_oplog_writer.cpp#L202) · [退避与暂停准入](src/ha/oplog/ordered_oplog_writer.cpp#L653) · [主端默认值](include/ha/oplog/ordered_oplog_writer.h#L20) · [构造参数](src/master_service.cpp#L11839) · [终止回调](src/ha/leadership/master_service_supervisor.cpp#L781) · [备机无进展计时](src/hot_standby_service.cpp#L540) · [配置默认值](src/master.cpp#L403)

### 备机怎样证明自己追到了哪一条

`PollOnce` 先读裁剪下界，若自己的批游标低于下界，返回 `REBOOTSTRAP_REQUIRED`。随后读取后端前缀 H，对照该批记录的末序号，按批拉取数据并依次调用 `ApplyOpLogEntry`。批号与首序号都要接续。低于期望的旧条目可以跳过，高于期望表示中间有缺口，当前轮不能把游标直接移到 H。只有本地批号、已扫描末序号与 applier 的下一期望序号同时吻合，才记录已应用的完整前缀。业务状态落在备机自己的 `StandbyMetadataStore` 与段注册表里。正常回放通过读取 HA 后端完成，活动 Master 不必为每个备机逐条推送。[下界与重建信号](src/ha/oplog/oplog_batch_standby_reader.cpp#L52) · [连续性与应用](src/ha/oplog/oplog_batch_standby_reader.cpp#L173) · [完整游标确认](src/ha/oplog/oplog_batch_standby_reader.cpp#L222) · [业务分派](src/ha/oplog/oplog_applier.cpp#L85)

```cpp
if (IsSequenceNewer(entry.sequence_id, expected)) {
    SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
                 false);
    return result;
}
```

例如 H 是 104、备机已应用到 100，这 4 条是可追赶的持久历史。后端保留完整批次且最终追赶成功时，这个差值主要增加恢复时间。已由旧主确认而从未进入后端的 Put 则不会出现在这个差值里，影响的是可恢复的业务状态。日志完整性的检查分布在不同层。外层批序号和校验和错误会受到检查，但当前 `ApplyPutEnd` 遇到外层可解码、内部元数据无法反序列化的记录时，会走兼容分支写入空元数据并返回。外层在这个 void 分支后仍推进序号。因此检查一次恢复是否成功，应将备机序号、恢复时对记录的校验、实际 key 的可读副本和业务读结果结合起来。[序号推进](src/ha/oplog/oplog_applier.cpp#L124) · [PUT_END 兼容回退](src/ha/oplog/oplog_applier.cpp#L181) · [条目大小与校验](src/ha/oplog/oplog_applier.cpp#L48)

### 快照如何缩短恢复历史以及何时允许删旧批次

当前批快照要同时开启 etcd HA、OpLog 和 `enable_oplog_snapshot`。由获得独立维护租约的备机制作。备机的回放线程先确认本地游标恰好等于已读的后端前缀，然后在批边界暂停回放，暴露段注册、权重状态和分块遍历对象目录的游标。快照 writer 把段文件、可选的权重元数据与对象块上传到文件系统或 S3，传完对象块即可释放捕获，备机继续追日志。之后再验证制品大小和 CRC32C、写 manifest 并发布指针。在使用文件系统后端时，接管节点需要可以读取制品所在位置。生成快照的这台备机在捕获期间会积压新增日志，前台 Master 继续按自身日志路径工作。[启用条件](include/ha/snapshot/batch_oplog/config.h#L12) · [捕获与暂停](src/hot_standby_service.cpp#L1005) · [上传和恢复回放](src/ha/snapshot/batch_oplog/writer.cpp#L151) · [清单验证](src/ha/snapshot/batch_oplog/writer.cpp#L184)

```mermaid
sequenceDiagram
    participant S as 制作快照的备机
    participant K as etcd
    participant O as 文件系统或 S3
    participant N as 新启动的备机
    S->>K: 获取维护租约并读取最新已发布批号
    S->>S: 在已应用的批边界冻结本次捕获
    S->>O: 保存段、权重元数据及对象块
    S->>S: 释放捕获，恢复日志回放
    S->>O: 校验制品，写入并校验 manifest
    S->>K: 条件发布 latest，更新 fallback
    opt 已有两份可验证恢复点且执行裁剪
        S->>O: 复核两份制品
        S->>K: 先推进 compaction_floor，再删旧批
    end
    N->>K: 读取下界与候选指针
    N->>O: 加载满足下界的可校验基线
    N->>K: 从该批之后回放至持久前缀
```

以最新快照 90、回退快照 70 为例。发布指针时事务会核对维护锁的 owner token、创建修订号和两个指针的旧值。裁剪器重新验证两份快照，把 70 作为可推进的下界，事务成功后再物理删除相应历史。若这两步之间进程退出，最多暂时多保留旧批，其他节点已经知道它们将被裁剪。恢复先尝试 latest，制品损坏等候选无效时可以尝试合格的 fallback，基础设施读取故障会上抛。若下界已到 70 而两份都不可用，从 0 开始会缺历史，代码返回 `INCOMPLETE_OPLOG_CATCH_UP`。只有下界允许且历史连续时才有从头回放的退路。[发布的比较条件](src/ha/snapshot/batch_oplog/batch_oplog_snapshot_publisher.cpp#L119) · [按回退点选择下界](src/ha/snapshot/batch_oplog/batch_oplog_pruning_coordinator.cpp#L125) · [推进后再删除](src/ha/snapshot/batch_oplog/batch_oplog_pruning_coordinator.cpp#L185) · [失败分类及全量回放条件](src/ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.cpp#L468)

## 新主怎样安装目录并恢复业务读取

### 备机如何从跟随日志走到对外服务

设 M1 是原主，M2 是待命进程。在启用了 OpLog 的部署中，M2 的 Supervisor 和复制线程同时工作。Supervisor 观察领导权，复制线程通过 `OpLogBatchStandbyReader` 从后端取批次并更新 M2 的本地备机目录。M2 平时没有对业务 Client 开放的读副本服务。某次已观察到的复制延迟很大，只会在就绪检查中触发警告。决定能否投入服务的是随后对持久前缀的最终追赶，以及目录恢复是否成功。[启动跟随](src/ha/standby_controller.cpp#L218) · [创建读者和复制线程](src/hot_standby_service.cpp#L289) · [允许开始晋升的条件](src/hot_standby_service.cpp#L466)

```mermaid
sequenceDiagram
    participant M2 as M2 的 Supervisor
    participant H as M2 的 HotStandbyService
    participant E as etcd
    participant M as M2 新建的 MasterService
    H->>E: 待命期间持续读取批日志
    M2->>E: 获取候选租约，开始续约，认领 producer_view
    M2->>H: PromoteStandbyAndExport
    H->>H: 停止常规复制循环
    H->>E: 最后追赶，读取 durable_prefix 及余下批次
    alt 追赶失败或发现不可恢复缺口
        H-->>M2: 返回错误
        M2->>E: 释放这一任期，恢复待命或按错误退出
    else 已追平持久前缀
        H-->>M2: 交付目录、已应用序号与段信息
        M2->>E: warmup 持续一个租约周期，期间续约
        M2->>M: 将交接状态恢复到新服务
        M2->>E: 再次验证租约并安装失主监控
        M2->>M: 启动 RPC 监听
        M2->>E: PublishServiceReady 条件发布业务地址
        M2->>M: 门控仍有效时切入 Serving
    end
```

顺序中的第一个关键决定是**先换日志写入任期，再做最后一次追赶**。举例说，旧主的持久前缀是 108，M2 只应用到 105。M2 拿到领导租约后认领新的 `producer_view`，阻止旧任期继续提交批次。随后让日常复制循环退出，对当前持久前缀做最终核对。下面是 `FinalCatchUpBatchRecordsLocked` 的退出条件摘录。只要还差批次，函数会继续取日志或按错误重试。若缺少持久前缀且本地已经应用过记录，则不能把“后端读不到进度”解释成“已经追平”。因此，这次恢复能承诺的是经后台提交并可连续重放的历史。已经被 M1 确认、但还只在 M1 内存队列中的变更需要单独判断。[认领任期再晋升](src/ha/leadership/master_service_supervisor.cpp#L625) · [停止常规复制后追赶](src/hot_standby_service.cpp#L709) · [重试与退出判定](src/hot_standby_service.cpp#L565)

```cpp
if (GetLocalLastAppliedSequenceIdLocked() >=
    result.durable_prefix.last_seq) {
    return ErrorCode::OK;
}
```

第二个决定是**把什么交给新的 `MasterService`**。配置直接决定交接的成本和可以恢复的内容。

| 有效的启动配置 | 备机实际持有什么 | 晋升如何交接 |
| --- | --- | --- |
| 仅开启 HA | Supervisor 负责竞选，`NoopStandbyController` 在晋升时返回空的 `PromotionContext{}` | 新服务用空目录进入恢复，再开放 RPC。存储 Client 可以重挂段，但段的地址范围本身不能推导旧 key 与子区间的对应关系。[空上下文](src/ha/standby_controller.cpp#L79) · [工厂选择](src/ha/standby_controller.cpp#L468) · [对应测试](tests/ha/leadership/high_availability_test.cpp#L570) |
| HA 加 OpLog，关闭批快照 | 跟随批日志所得的对象、段和权重状态在 M2 内存中 | `PromoteAndExportSnapshot` 在锁内把目录导出为对象列表、段列表、已应用序号和权重快照，Supervisor 通过 `RestoreFromStandby` 导入。这里的 snapshot 是进程内交接结构，无需磁盘快照制品。最终追赶这一分支采用 30 秒总期限。[导出](src/hot_standby_service.cpp#L742) · [两种追赶期限](src/hot_standby_service.cpp#L531) |
| etcd HA 加 OpLog 与批快照 | 备机持有 `StandbyMetadataStore`、批次游标和段登记 | `PromoteAndDetachBatchOpLogStore` 校验游标与最大副本 ID，移动目录所有权。新主分块遍历它重建自己的在线目录。最终追赶依 `batch_oplog_retry_timeout_sec` 限制无进展等待，取得进展会刷新计时。成功激活后 Supervisor 才释放交接数据。若在激活前丢主，符合条件时可把非零游标和目录归还待命控制器，减少重复回放。[校验并移动备机目录](src/hot_standby_service.cpp#L835) · [保存可重试基线](src/ha/leadership/master_service_supervisor.cpp#L666) · [成功后释放](src/ha/leadership/master_service_supervisor.cpp#L977) |

第三个决定是**何时开放入口**。这条实现的 `WarmupLeadership` 从进入 warmup 时按 `session.lease_ttl` 设置截止时间，期间反复续约，持续一个租约周期。它位于最终追赶之后、恢复到新 MasterService 之前。因此，即使备机早已追平，故障恢复时间也包括这个额外阶段。恢复函数以 CAS 进入 `kRecovering`，成功进入 `kReady`，失败进入 `kFailed`。它会拒绝对已服务实例的覆盖恢复和两个并发恢复。恢复后 Supervisor 再查一次租约并主动续约，随后才注册业务 RPC、安装失主回调、启动监听。etcd 地址发布成功且本地 gate 仍有效，才切入 `kServing`。这也解释了为什么租约日志、RPC 端口可连接、管理面显示 Serving 的时间戳并不总相同。[预热循环](src/ha/leadership/master_service_supervisor.cpp#L318) · [恢复状态转换](src/master_service.cpp#L3741) · [恢复后的检查](src/ha/leadership/master_service_supervisor.cpp#L829) · [发布与本地激活](src/ha/leadership/master_service_supervisor.cpp#L968)

旧主仍在运行时，失主通知经 `ServingStateGate::RequestShutdown` 把状态锁存，标记服务不可用并 `server.stop()`。发布地址的后端调用位于 gate 锁外，失主回调可以在发布阻塞时关闭监听。发布调用随后返回也需要通过 `RunIfActive` 才能激活。Server 结束后先销毁 worker 池、等待已有工作退出，再停止监控与日志写入器、清除服务状态、释放领导权并尝试重新待命。写入器报告终态错误也能触发停服。这里要区分停止接收新连接、排空已进入的请求、后端拒绝旧任期日志三个事件。进程被直接终止时也无法依赖本地退出回调。[门控实现](include/ha/leadership/master_service_supervisor.h#L17) · [失主回调](src/ha/leadership/master_service_supervisor.cpp#L884) · [写入器终态](src/ha/leadership/master_service_supervisor.cpp#L781) · [排空顺序](src/ha/leadership/master_service_supervisor.cpp#L1021)

### 恢复遇到不能安装的目录记录怎么办

新主需要把备机记住的描述符变成可分配、可查询的在线状态。`RestoreFromStandbyStateCore` 先校验输入上下文、权重快照和副本 ID。在分块移交路径，实际最大 ID 还须与移交上下文的预期值一致。随后核对内存段的名称、端点和容量，拒绝会把同一别名映射到两段的输入，再逐对象构造副本并发布到新目录。启用 DFS 且使用非 KVCS 分配器时，恢复函数直接返回 `DFS_SERVICE_UNAVAILABLE`。分析 HA 覆盖范围时，选举后端和存储介质的恢复实现都要核对。[恢复前置条件](src/master_service.cpp#L3823) · [副本 ID 核验](src/master_service.cpp#L3858) · [段别名核验](src/master_service.cpp#L3885)

```mermaid
sequenceDiagram
    participant M as 新主 M2
    participant I as 在线目录构建
    participant W as 新任期日志写入器
    M->>I: 恢复段与对象，核对 ID、端点与占用
    alt 输入无效，无法安装
        I-->>M: 恢复返回错误，本次服务不对外激活
    else 过滤冲突后需要持久修正，且启用 OpLog
        I->>W: 将所需 REMOVE 与修正的 PUT_END 整组入队
        I->>I: 等待日志持久回调
        alt 修正持久成功
            I-->>M: 采用保留下来的对象与副本，继续就绪检查
        else 入队失败或修正无法确认
            I->>I: 回滚本地安装与记账
            I-->>M: 返回恢复错误
        end
    end
```

为什么恢复过程中还要**写**日志？假设恢复算法剔除了一份发生冲突的副本。如果新主只修改自己的内存，下一届再放同一段旧历史，这份副本就可能回来。实现把整对象丢弃编码为 `REMOVE`，部分副本保留编码为带剩余描述符的 `PUT_END`，将需要修正的这组记录作为不可拆分的批次提交。下面的分支说明了本轮恢复的确认条件。等待超时设为 0 时会等持久回调，设为正数且到期仍无法确认时，本轮恢复失败。批次若随后迟到提交，下次恢复也可以重新从持久历史判断。[修正批的语义](src/master_service.cpp#L4265) · [回滚在线安装](src/master_service.cpp#L4213) · [等待修正持久化](src/master_service.cpp#L4325)

```cpp
if (restore_repair_durable_timeout_ms_ == 0) {
    durable_future.wait();
} else {
    durable_status =
        durable_future.wait_for(std::chrono::milliseconds(
            restore_repair_durable_timeout_ms_));
}
```

正常恢复还会将后续分配的 replica ID 推进到大于已恢复 ID 的位置。这样，旧副本的身份与接管后创建的新副本才不会复用同一个编号。按副本 ID 延迟删除和条件清理都依赖这个条件。[推进副本编号](src/master_service.cpp#L4245) · [恢复失败时的编号测试](tests/ha/master_service_ha_test.cpp#L3079)

### 新主上线后，一个已持久化的 key 何时可以读

设 key K 唯一的内存副本位于存储客户端 B，读取方是 C，M2 刚刚恢复了 K 的目录记录。以下仍用 etcd 发现说明。C 需要发现 M2、确认它可连，B 需要让 M2 核实内存范围与占用。这些是两个独立客户端各自推动的步骤。B 的重挂先完成时，C 的第一次查询就可能成功。[客户端首次发现](src/client_service.cpp#L779) · [新主标记待重挂端点](src/master_service.cpp#L3916)

```mermaid
sequenceDiagram
    participant E as etcd
    participant C as 读取客户端 C
    participant M2 as 新主 M2
    participant B as 内存持有者 B
    C->>E: 等待新就绪视图
    E-->>C: 业务地址与 view_version
    C->>M2: ServiceReady 并校验 Store 版本
    C->>M2: GetReplicaList(K)
    M2-->>C: 唯一内存副本尚待重挂，REPLICA_IS_NOT_READY
    B->>M2: Ping(client_id)
    M2-->>B: NEED_REMOUNT
    B->>M2: ReMountSegment(当前仍持有的段)
    M2->>M2: 校验段并导入活跃区间，更换句柄，解除待重挂标记
    M2-->>B: 重挂载结果
    opt B 使用经典 TE 元数据接口
        B->>B: 重新发布 TE 段描述和握手地址
    end
    C->>M2: 再次查询 K
    M2-->>C: 仍可服务的内存副本描述符及租约
    C->>B: TE 按地址完成远端读
```

**M2 怎样重新获得可信的读地址。** 核心条件只有两行，取自 `MasterService::IsReplicaReadable`。[读取条件](src/master_service.cpp#L4675)

```cpp
return replica.is_completed() && replica.is_available() &&
       !IsAwaitingRemount(replica);
```

恢复目录时，原端点还没挂到新主的内存段可以先用占位分配器构造句柄，端点随即进入待重挂集合。查询遇到这种句柄会跳过。若 K 只有这一份，查询可返回 `REPLICA_IS_NOT_READY`。若还有其他符合条件的副本，读者可以立即使用其他副本。新主从 B 的 Ping 识别其资源登记尚未得到确认，返回 `NEED_REMOUNT`。B 的后台任务取本地 `mounted_segments_` 上报实际的段。M2 先核对身份和范围，再在需要修复历史占用时遍历目录，校验、导入活跃区间到 Offset 或 Cachelib 分配器、替换各副本的 buffer 并清除待重挂标志。得到确认后，分配器才能同时避免再次分配 K 已占用的区间，并让查询暴露 K 的原地址。在这条路径上 M2 持有 `master_state_mutex_` 独占锁，故障后大量段回归会直接占用在线 Master 的时间。[查询错误分支](src/master_service.cpp#L4774) · [Ping 判定](src/master_service.cpp#L8196) · [校验与独占锁](src/master_service.cpp#L1204) · [筛选涉及的对象](src/master_service.cpp#L1313) · [导入占用](src/master_service.cpp#L1388) · [替换与解除隔离](src/master_service.cpp#L1484)

**同一个恢复案例有三种可观测结果。** K 的最后一次写只有旧主内存队列收到，且此前没有同名目录记录，新主可能返回 `OBJECT_NOT_FOUND`。K 的变更已持久且目录恢复成功但 B 尚未重挂，新主可能返回 `REPLICA_IS_NOT_READY`。K 的描述符已经可查，但经典 TE 的传输元数据服务刚重启或传输链路仍不可用，实际读操作还可能失败。B 的重挂 RPC 即使报错，当前 Client 仍会尝试重新发布可用的经典 TE 描述。段描述与握手地址有独立的重试标志。这也是测量恢复时间时应分别记录“新领导权取得”“首个业务 RPC 成功”和“指定 K 首次确实读出原字节”的原因。若 B 的内存本身已丢失，重放控制面日志不能重造其中的对象字节，应用能否读取取决于其他存活副本或外部重建。[普通写的日志确认条件](src/master_service.cpp#L5651) · [重挂与 TE 重发](src/client_service.cpp#L5616) · [失败后的重试](src/client_service.cpp#L5680)

## 用一次故障验算恢复结果

### 同样收到 PutEnd 成功，为什么读到的结果可能不同

假设 M1 为租户 T 在 B 上写入 `block-42`，此前持久前缀为 `{batch_id=87, last_seq=1040}`。假设本次目录更新成功入队、分到序号 1041，下面的 87、1040、1041 只是演算用的编号。这条业务路径可以返回成功而不等待批次提交，持久化与 RPC 回包也可以并行。[PutEnd 入队与返回](src/master_service.cpp#L5651) · [批次提交](src/ha/oplog/oplog_batch_storage.cpp#L377)

| 在哪个位置停掉 M1 | M2 能从哪部分信息恢复 | C 会看到什么 |
| --- | --- | --- |
| B 已收字节，M1 尚未处理 PutEnd | 针对这个新 key，还没有完成写的目录记录可重放 | 即使 B 的内存还在，目录也可能查无此 key |
| M1 已经回复成功，1041 只在旧写入器队列中，后端仍到 1040 | M2 可以完整追到 1040。没有可供它补读的 1041 | 客户端曾收到成功，新主仍可能查无此 key。后端追赶差值甚至可以为零 |
| 1041 已进入持久前缀，M2 此刻只应用到 1040 | 在日志可用、内容有效时，M2 最终追赶会读取 1041，然后才能完成这次带目录的晋升 | M2 可以恢复该对象的目录记录。若 B 是唯一的普通内存副本且端点待重挂载，此时查询仍可报 `REPLICA_IS_NOT_READY` |
| M2 已恢复记录，B 也成功导入原地址占用 | 新主可把这份有效描述符交给 C。C 的 TE 还须能解析 B 的端点并读到原来的字节 | 此时才能通过一次成功 Get 证明这条业务读取路径恢复了 |

日志中的 `MetadataPayload` 有对象长度、写入方、各副本描述符、组、校验和等字段。普通对象的旧读租约没有写进这份 payload，晋升后会授予新租约。权重版本的 lease 则有专门的日志操作。B 的缓冲区字节也没有装入 payload。如果 M1 和唯一持有该内存的 B 一起故障，M2 从日志还原地址和长度不能重建丢失的字节。[实际序列化字段](src/master_service.cpp#L11794) · [权重租约日志类型](include/ha/oplog/oplog_types.h#L14) · [重新授予读租约](src/master_service.cpp#L1493)

### 当旧主重新活动

沿上面的 1041 再看旧主恢复运行的情形。M2 认领新生产者任期后，M1 迟到的旧任期日志批次无法推进持久前缀。判断这种隔离保护了什么，要看三处不同的执行点。发布新视图约束后来发现地址的客户端，旧任期比较约束后续持久日志提交，失主回调使本机停止接新 RPC 并排空在途任务。已经分发到客户端的 TE 描述符、已发出的 RDMA I/O 和一个普通写的成功回包，各有自己的生命周期。上述日志比较没有逐次参与这些操作。它本身不能给每次 Get/Put 提供跨切换的线性一致性证明。[本机停服与排空](src/ha/leadership/master_service_supervisor.cpp#L1021) · [普通 Put 的完成点](src/master_service.cpp#L5651) · [TE 按远端地址构造请求](src/transfer_task.cpp#L1233)

### 把 RTO 拆成四段，把主节点容量独立量出来

| 时间区间 | 观测办法 | 主要受什么影响 |
| --- | --- | --- |
| 故障发生 → M2 取得会话 | 观察旧 `master_view` 删除和新预热值创建（etcd） | 主动退租可缩短等待。进程被强制终止时通常要等旧租约的剩余有效期。两种情况都要有健康后端和可竞选节点 |
| M2 取得会话 → M2 提供服务 | 对齐 claim、final catch-up、warmup、restore、业务监听、就绪发布的本机日志，并读 `/health.service_ready` | 未回放的日志量、源代码显式等待的预热租期、要安装的完整目录大小、后端和主机性能 |
| 服务就绪 → C 连接新主 | 对齐客户端发现新 view、版本探测成功、更新连接池的时间 | etcd watch 或其他后端的轮询，以及客户端的重试与网络状态 |
| 服务就绪 → 指定 key 首次成功 Get | 同时记录 B 的 Ping、ReMountSegment 结果、C 的 GetReplicaList 和最终 Get | 该 key 所在端点重挂载、存储节点是否存活、是否有其他可读副本、TE 是否可以传输 |

后两段会相互重叠。用某个业务 key 的首次读成功定义恢复时间时，应直接记录这次 Get 的时间戳。用管理 HTTP 首次返回 200 会低估它。etcd 的优雅退出与强杀测试也分别记下旧键删除、新主取得和服务恢复。测试断言中的时间预算仅对应那个测试环境。[两类故障用例](tests/ha/leadership/high_availability_test.cpp#L2222) · [预热等待](src/ha/leadership/master_service_supervisor.cpp#L318) · [HTTP 健康字段](src/master_admin_service.cpp#L503)

要估算 **RPO（故障可丢失的已确认变更）**，可给测试写入加入唯一业务 key，记录每个客户端的成功确认，再与切换后的可恢复集合对账。后端 `durable_prefix.last_seq` 减去指定备机的应用序号，只能量出“**已经持久、尚未应用**”的条目，无法计入“**业务已确认、尚未持久**”的变更。也不能用一条日志等同一个业务 key。在启用相应编译采样时，`ha_batch_record_commit_to_durable_us` 可以辅助定位入队后的延迟。[观测指标](src/ha_metric_manager.cpp#L151) · [持久进度采样点](src/ha/oplog/ordered_oplog_writer.cpp#L594) · [备机应用进度](src/ha/oplog/oplog_applier.cpp#L133)

回到单机瓶颈，稳态下仍是一个活动 Master 回答业务 key 查询并完成放置。备机维护用于接管的目录。启用快照可减少从零重放的历史量，但接管者仍要安装自己的在线对象索引。当前分块路径逐块**复制**备机目录来构造活动目录，直到成功激活才释放移交状态。分块大小限制单次复制的临时对象数，两套表示在晋升期间仍可能共存。压测时可以在相同副本数下逐步增加 key 数，分别采集旧主稳态 RSS、热备稳态 RSS、接管峰值 RSS、最终追赶耗时、恢复安装耗时和同一批 key 首次可读耗时。这样才看得出限制来自单机容量、日志速度还是数据节点重挂载。[逐块复制](src/master_service.cpp#L4182) · [激活后释放移交状态](src/ha/leadership/master_service_supervisor.cpp#L981) · [重挂载时的整体锁](src/master_service.cpp#L1204)

### 对照源码中的故障用例

| 想核对的结论 | 仓库里对应的测试 |
| --- | --- |
| 关 OpLog 的 HA 仍能以空上下文成功启动 | [HaWithoutOplogRestoresEmptyContextAndServes](tests/ha/leadership/high_availability_test.cpp#L570) |
| etcd 可以观察到同一任期从预热值变为就绪地址，停服与激活的竞争受到约束 | [预热转就绪](tests/ha/leadership/high_availability_test.cpp#L2627) · [激活与失主竞争](tests/ha/leadership/high_availability_test.cpp#L500) |
| 分到日志序号、后端确认与回调执行有不同完成条件 | [等待持久前缀覆盖](tests/ha/oplog/ordered_oplog_writer_test.cpp#L335) · [持久化与回调完成](tests/ha/oplog/ordered_oplog_writer_test.cpp#L414) |
| 最新快照损坏时可以尝试上一份合格基线，裁剪先记录下界 | [快照回退](tests/ha/snapshot/batch_oplog/provider_test.cpp#L204) · [裁剪顺序](tests/ha/snapshot/batch_oplog/pruning_coordinator_test.cpp#L276) |
| 失败的重挂载仍过滤旧副本，并允许正确的重试 | [失败与重试](tests/ha/master_service_ha_test.cpp#L3402) · [一批多段的失败边界](tests/ha/master_service_ha_test.cpp#L3460) |

本文按上述工作树的实现与测试断言解读。示例编号用于说明状态转换，文中的测试链接供对读。本文没有给出实机切主耗时或丢写比例。
