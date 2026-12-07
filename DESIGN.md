# metadb：shared disk 上一写多读的元数据引擎（基于 redb fork）

状态：**已开工，第一版跑通**（2026-12-07，见第 14 节）。计划写于 2026-12-07。独立的项目，不改 s3cache，也不复用它的代码（只借鉴 `io.rs` 的对齐 I/O 和裸盘后端骨架）。

用途：给 DuckDB、Doris 这类系统存元数据——表、列、schema、分区清单、快照指针。不是缓存，不涉及 S3 回填。

## 1. 需求（你的原话整理）

- R1 共享盘；一个写者，多个读者。
- R2 写请求发到读者，读者转给写者。
- R3 写者故障，秒级切换，从 follower 里选新写者。
- R4 写者定期向每个 follower 推送最新的 header，同时收集各 follower 要保留的 header 版本，据此决定哪些页不能回收。
- R5 header 和每个页都带 64 位序列号，用来发现内存缓存里的旧页；发现后重试，直到从盘上读到正确的数据。

## 2. 对 R5 的一处补充（重要）

**页里存序列号是必要的一半，另一半在引用处。**

读者命中内存缓存时，它只知道“这个地址上我缓存过一页，序列号是 c”。它无法判断这页是不是当前快照要的那一版。举例：

1. 快照 5 引用地址 A，内容是版本 5 写的，读者缓存了 (A, seq=5)。
2. 写者在版本 7 回收了 A，又分配出去，重写成新内容，seq=7。
3. 快照 9 也引用 A（新内容）。
4. 读者切到快照 9，按指针读到 A，命中缓存，缓存里是旧内容和 seq=5。
5. 只比较“缓存 seq ≤ 当前 header seq”（5 ≤ 9），判断通过，返回了错的数据。

所以**期望的序列号必须随引用一起存**：分支页的每个子页条目里存 `(子页号, 期望序列号)`，树头里存根页的期望序列号。判断规则变成：

| 情况 | 判断 |
|---|---|
| 缓存命中 | 缓存条目的 seq == 父节点给的期望 seq？不等就丢弃缓存、重读盘 |
| 读盘之后 | 页内自带的 seq == 期望 seq？不等就说明这个指针过期了，重新取 header 再试 |

页内自带 seq 的作用是：读盘后不用算哈希就能核对。两者缺一不可。

这也顺便解决了“缓存里那条是旧内容”的所有情况，不需要清缓存，也不需要 pin 才能正确（pin 只影响重试的频率）。

## 3. 盘上格式

这次是新项目，格式可以改，所以直接把校验和换成序列号：

| 位置 | 现在（redb 5.0.1） | 改成 |
|---|---|---|
| 页头 | 4 字节（类型 1 + 保留 1 + 条目数 2） | 12 字节，加 8 字节 seq |
| 分支页每个子页 | 16 字节校验和 + 8 字节页号 | 8 字节 seq + 8 字节校验和 + 8 字节页号 |
| 树头 `BtreeHeader` | root 8 + checksum 16 + length 8 | root 8 + seq 8 + checksum 8 + length 8 |
| 文件头提交槽 | 根页号 + 根校验和 + 事务号 | 根页号 + 根 seq + 根校验和 + **epoch** + 事务号 |

- 校验和从 128 位降到 64 位（XXH3-64），子页条目总宽仍是 24 字节，扇出不变。64 位用于查损坏够用。
- **序列号编码**：`seq = (epoch << 40) | txn`，epoch 24 位、事务号 40 位。epoch 用于选主 fencing（第 5 节）。
- 页里的 seq 在写这页时打上，等于它所属提交的 seq。
- 格式版本号提升，旧库不支持，`init` 重建。

## 4. 架构

```text
        ┌──────────────── 客户端 ────────────────┐
        │  读：任意节点   写：任意节点（会被转发） │
        └───────────────┬────────────────────────┘
                        │
        ┌───────────────▼────────────────────────┐
        │  N 个节点                              │
        │  follower：本地读页 + 本地缓存         │
        │  leader：唯一写者，提交、回收、推送 header│
        └───────┬───────────────────────┬────────┘
                │ 共享块设备（O_DIRECT） │ 心跳/转发（TCP）
                └───────────────────────┘
                  元数据盘：lease 块 + 文件头 + 页
```

## 5. 选主与 fencing

**为什么要 fencing**：秒级切换意味着旧写者可能只是被挂起（VM 冻结、网络分区），它恢复后仍能写盘。它写自己的页时，那些地址在新写者重建分配器后可能已经被分配给别的页了，会静默写坏数据。所以不能只靠“租约过期”。

| 手段 | 作用 | 备注 |
|---|---|---|
| NVMe reservation（SCSI PR） | 硬件层面拒绝旧写者的写 | io2 Multi-Attach 支持；本地共享盘要看设备是否支持 PR。这是唯一能真正防住的 |
| lease 块（epoch + 到期时间） | 让切换在秒级发生，让读端知道谁是当前写者 | 必需，但不够 |
| header 里带 epoch | 读端拒绝旧 epoch 的 header；新写者接管后 epoch+1 | 防“被暂停的写者发布了 header” |
| 单调 seq | 旧写者的页 seq 更低，恢复扫描时按垃圾处理 | 防“旧写者的页混进新树” |

**介质已定：EBS io2 Multi-Attach**，有 NVMe reservation，所以硬件 fencing 可用。

- 写者启动时：`nvme resv-register` 注册本节点的 key，`nvme resv-acquire --rtype 1`（Write Exclusive）抢 reservation。
- 抢到 = 成为写者；抢不到 = follower。
- 写者每个提交周期检查一次自己还持有 reservation（`nvme resv-report`），一旦失去就立刻停止写、退出写者角色。这一步是防“被挂起后恢复”的关键：即使 lease 还显示自己是 leader，reservation 没了就不能写。
- 旧写者被挂起时，它的写会被设备直接拒绝（PR 的语义），不会落到盘上。这是“秒级切换”能安全的前提。
- lease 块仍然保留，用途是让 follower 找到写者地址、让切换在秒级发生。安全不再依赖它。

**剩余风险**：`nvme` 命令要 root/CAP_SYS_ADMIN；PR 只在 NVMe 上有效，换 SCSI 盘要换成 `sg_persist`。这两点写进 README。

流程：

1. 启动时所有节点尝试抢写者锁（PR reservation，或 lease 块 CAS）。
2. 抢到 → epoch = 盘上 epoch + 1 → 写 lease 块并 fsync → 从盘上恢复 → 开始接受写。
3. 没抢到 → 读 lease 块，记下 leader 地址和 epoch，进入 follower。
4. follower 每 500 ms 检查 lease 块；leader 每 500 ms 续约（TTL 2 秒）。
5. leader 心跳停止 2 秒后，任一 follower 可以尝试抢锁。

## 6. 请求转发（R2）

- follower 收到写请求：查 lease 拿到 leader 地址，转发过去，等结果。
- 转发带上 `request_id`（客户端或 follower 生成），leader 在最近 N 秒的去重表里查，重复的直接返回上次的结果。这样 leader 切换后重试不会写两次。
- 转发失败（连接拒绝、超时）：重读 lease，如果 leader 变了就转给新 leader；没变就重试有限次，然后返回可重试错误。
- 批量写（分区登记）在 leader 侧聚合，一次提交。

## 7. header 推送与保留（R4）

每个 follower 每 T 毫秒（T 默认 100 ms）和 leader 交换一次：

```text
follower → leader:  HEARTBEAT { node_id, retained_seq, last_seen_seq }
leader → follower:  HEADER    { epoch, seq, roots }  +  leader 收到的 retained_seq
```

- follower 的 `retained_seq` 是它当前正在用的快照。换快照后立刻上报。
- leader 维护 `pins: node_id → (retained_seq, 上次心跳时间)`。超过 3T 没心跳就删掉。
- **回收水位 = min(leader 自己最老的读事务, 所有 pins 的 retained_seq)**，比现在只看本进程可靠得多。
- 推送的 header 让 follower 不用每次读盘；follower 也可以主动读盘作为兜底。

**follower 掉线后**：pin 过期，leader 可能复用它的页。follower 回来后按 seq 检查会发现不对，重新取 header、清掉本地缓存里过期的条目再继续。不会读错，只是慢一下。

## 8. 读路径

1. 用本地 header 快照开始一次读事务。header 每 T 毫秒（或收到推送时）更新一次。
2. 顺着指针下行。每取一页：
   - 先查本地缓存（按地址）。命中且 `缓存 seq == 父节点给的期望 seq` → 用。
   - 否则从盘上读（O_DIRECT）。读到的页内 seq 必须等于期望 seq。
3. 任一页不符 → 丢弃缓存条目，重新向 leader 取 header（可能已经滚动），从根重来。最多 3 次。
4. 3 次仍失败 → 这一个请求转给 leader 处理，并记一次退化。
5. 一次查询内如果读了很多页，期间头部可能滚动，不用中断：指针链自洽，只要页 seq 都对得上就继续。

### 8.1 follower 与 leader 失联后怎么办（你问“这个好判断吗”）

**好判断，只用本机单调时钟，不需要跨节点对时。**

- follower 每次心跳成功就记一个本机单调时间戳。
- 超过 2T（T=100 ms，即 200 ms）没有成功心跳，就进入“脱离”状态：**停止服务新请求**，返回可重试错误。
- 脱离状态下每 200 ms 读一次盘上的 lease 块（盘一直可读），拿到当前写者地址和 epoch：
  - 地址变了 → 向新写者握手，拿到新 header，清掉本地缓存里 seq 不匹配的条目，恢复服务。
  - 地址没变但连不上 → 继续脱离。写者选举最多 2 秒，所以通常 2 秒内恢复。
- 为什么是 2T 而不是 3T：写者按 3T 没心跳才删 pin。follower 在 2T 就自我停止，留 1T 的余量给网络延迟和调度抖动。方向是保守的——宁可早停，不会晚停。

**正确性并不依赖这个判断**。就算 follower 判断错了、继续服务，页里的 seq 也会拦住：读到的页 seq 和父节点的期望值不符就重试。停服只是让行为可预期，不让客户端看到“时好时坏”。

**为什么不给“离线读”**：元数据是 schema、分区清单这类东西，客户端拿到过期的 schema 可能做出错误的查询计划。所以默认 fail-closed，不做本地降级读。要离线读的话得显式打开一个开关，并接受最多 2T 的过期窗口。

## 9. 提交协议

```text
1. 写所有新页（可以并发，各自 O_DIRECT 写，等全部完成）
2. 写 header（固定块，最后写）
3. fsync
```

- 第 2 步之前必须等第 1 步全部完成，这是主机侧的屏障，不依赖设备。
- **已定：每次提交 1 次 fsync**。页全部写完、header 最后写，然后 fsync 一次。
- 1 次 fsync 的安全性来自两个提交槽：如果掉电导致“新 header 已持久、它引用的页没全持久”（设备缓存部分刷出的情况），新 leader 打开时新提交的校验和或页核对会失败，退回上一个提交槽。上一个提交的页在这次提交里才被释放，所以完整可读。**结果是“最多丢最后一个提交”，不会损坏**。
- 代价：丢最后一个提交。对元数据来说这是可接受的（客户端会重试），要更强就改成 2 次。留一个 `--commit-flush-between` 开关，默认关。
- 分配器状态：每次提交顺带写一份（对应 redb 的 quick-repair），否则崩溃后新 leader 要全量扫页。代价是每次提交多写几百字节到几 KB。

## 10. redb fork 的改动清单

| 模块 | 改什么 |
|---|---|
| `tree_store/page_store/header.rs` | 提交槽加 epoch 与根 seq；格式版本号 |
| `tree_store/btree_base.rs` | 页头加 seq；`LeafAccessor`/`BranchAccessor`/`RawLeafBuilder`/`RawBranchBuilder` 的偏移全部 +8；子页条目改成 (页号, seq, 校验和) |
| `tree_store/btree.rs` | 定稿时给每页打 seq；`finalize_dirty_checksums` 同时填 seq |
| `tree_store/page_store/page_manager.rs` | 分配时记录 seq；回收水位接入 pins；只读句柄的 `SharedDisk` 模式 |
| 读路径（约 20 处取页调用点） | 取子页时传期望 seq，命中/读盘后核对 |
| 新增 | `SnapshotExpired` 一类错误；`pins` 接口；header 推送所需的最小公开接口 |
| 不做 | 不动上游的三种并发模式；不改 WAL/压缩（redb 没有） |

## 11. 协议与项目骨架

**协议：先 Rust API，跨节点走一层薄的 HTTP/JSON。** 未来嵌入 DuckDB 时，同进程直接调 Rust API，不走网络；跨节点才用 HTTP。这样协议演进只在 HTTP 那一层，核心 API 稳定。

```rust
// metadb 对外的最小 API（草图）
pub trait Catalog: Send + Sync {
    /// 开始一次读事务。返回的快照 seq 用于 read-your-writes 和后续诊断。
    fn read(&self) -> Result<ReadTxn>;
    /// 开始一次写事务。只在写者节点上成功；follower 上会转发或返回 NotLeader。
    fn write(&self) -> Result<WriteTxn>;
}

pub trait ReadTxn {
    fn get(&self, table: &str, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn scan(&self, table: &str, range: (Bound<&[u8]>, Bound<&[u8]>)) -> Result<ScanIter>;
    fn seq(&self) -> u64;
}

pub trait WriteTxn {
    fn put(&mut self, table: &str, key: &[u8], value: &[u8]) -> Result<()>;
    fn delete(&mut self, table: &str, key: &[u8]) -> Result<()>;
    /// 提交。返回这次提交的 seq。客户端下次读时带上它，保证读到自己写的数据。
    fn commit(self) -> Result<u64>;
}
```

- metadb 本身**不懂**表结构：它只提供 KV + 范围扫描 + 事务。表、列、分区清单的 schema 由上层（DuckDB / Doris 的适配层）定义。这样它不会被某一个系统绑死。
- 跨节点的 HTTP/JSON 是这组 API 的直译：`POST /txn/read`、`POST /txn/write/{op}`、`POST /txn/commit`。先不追求性能，接口对得上就行。

```text
metadb/
  Cargo.toml            # patch.crates-io redb = { path = "vendor/redb" }
  vendor/redb/          # fork，带 FORK.md
  src/
    io.rs               # 对齐 I/O（照 s3cache 的写法，不 import）
    backend.rs          # redb::StorageBackend，裸盘 + O_DIRECT
    format.rs           # 超块、lease 块、后端长度头的编码
    lease.rs            # lease 块、epoch、NVMe reservation
    node.rs             # 角色、转发、心跳、pins
    api.rs              # 上面的 trait 及本地实现
    server.rs           # HTTP/JSON 薄层
  tests/
```

## 12. 测试

1. **格式**：读写往返、页头 seq、分支子页 seq、树头 seq、旧库拒绝打开。
2. **单写多读**：写者写，读者读；读者缓存住旧页后，写者覆盖同一地址，读者必须发现并读到新内容。
3. **缓存校验**：构造第 2 节那个“快照 5 → 7 → 9”的场景，断言读者不会返回旧内容。
4. **pin**：follower 停掉心跳，pin 过期，写者可以回收；follower 回来后自动重同步。
5. **转发**：写发到 follower，落到 leader；leader 在转发途中切换，重试不产生两次写（幂等）。
6. **切换**：kill leader，验证 2 秒内新 leader 上任、旧的写请求被拒或重试成功。
7. **fencing**：暂停旧 leader 的进程（SIGSTOP），让它恢复后继续写，验证新 leader 的数据不被破坏（有 PR 时应该写失败）。
8. **崩溃恢复**：随机 kill -9 提交中的写者，重启后树完整、分配器正确。
9. **性能**：单次点查、批量提交吞吐、读者命中缓存的延迟。

## 14. 实施进度（2026-12-07）

已在 OrbStack 的 `Linux-ubuntu-arm64` 里实现并通过测试：

| 部分 | 状态 |
|---|---|
| fork：页头 seq、子页条目 (seq, 64 位哈希)、树头 seq、提交槽 epoch（槽从 128 字节扩到 144） | 完成 |
| fork：`SharedDisk` 模式（不取内核锁、读者跟随文件、接受活写者的恢复标志、不因换提交清缓存） | 完成 |
| fork：逐页核对（读盘比页内 seq，缓存命中不符则丢掉重读；仍不符报 `SnapshotExpired`） | 完成 |
| fork：`set_pin_floor` 外部回收水位、`set_epoch`/`epoch`、`commit_seq` | 完成 |
| metadb：`io.rs`（对齐 I/O）、`backend.rs`（裸盘 + O_DIRECT + 长度头刷新）、`format.rs`（超块、租约） | 完成 |
| metadb：`store.rs`（单一 B 树、表名前缀、get/scan/write、`SnapshotExpired` 重试、epoch、pin） | 完成 |
| metadb：`lease.rs`（flock、NVMe reservation、租约读写、try_become_writer/renew） | 代码完成，NVMe 分支未实测 |
| metadb：`cluster.rs`（Leader/Follower：连上就发快照、心跳上报 retained_seq 并回最新快照、pin 表按 TTL 过期、回收水位取最老 pin） | 完成，进程内直连；跨节点 HTTP 未做 |
| 测试：`cluster_test.rs` 6 个（连接即读、空库连接、心跳推进、重负载下 pin 保护、静默后 pin 过期并重连、floor 取最老） | 通过 |
| metadb：`server.rs`（HTTP/JSON：`/kv/...` 读写、`/cluster/{connect,heartbeat,write,status}`；读者转发写并带 request_id 去重；常驻循环负责续租、heartbeat、接管） | 完成 |
| metadb：`main.rs`（`metadb init` / `metadb serve`） | 完成 |
| 测试：`http_test.rs`（两个进程：写给读者被转发、读者看到提交、杀掉写者后读者接管并继续写、旧数据都在） | 通过 |
| 测试：fork 673 个、metadb 16 个（含两个进程的写者/读者） | 通过 |
| clippy `-D warnings` | 通过 |

### 14.1 严格测试发现的问题（2026-12-07）

严格测试（并发、崩溃、选主、O_DIRECT）跑出了一个**设计层面的缺口**和三个实现 bug：

1. **follower 自己读盘上的 header（已修，是实现的偏离，不是设计的缺口）**。设计里 follower 用的 header 是 leader 推给它的，不是它自己去盘上读的。我按 v3 的“跟随文件”实现（每个读事务从盘上读 header），于是撞上写者把页和 header 放在同一次 flush 里按哈希序写出：读者可能先看到新 header 再读到还没写的页（调试输出 `page r0.6/0 expected seq 6 disk seq 0`），而重试在微秒级完成，全落在同一次 flush 的窗口里。
   **修法**：按设计补上 `Snapshot` + `ReadOnlyDatabase::install_snapshot`，follower 读 leader 推给它的快照；写者只在提交持久之后才导出快照，所以快照引用的页一定已在盘上。并发测例改由协调线程扮演 leader（推送快照 + 收集保留版本），已通过。
   另外试过“后端把 header 扣到最后写”，会踩初始化路径（`read_header` 走 `read_direct`，绕过扣留缓冲，新建库报 “Invalid magic number”），已去掉——设计里不需要它。
2. **范围扫描的游标没带根页的期望版本**（已修）。`BtreeCursorRange` 只传 `PageNumber`，`Cursor` 用 `root_checksum: None` 走未校验的 `get_page`；旧根页被缓存后，扫描会一直沿着过期指针走，永远报 `SnapshotExpired`。已把 `BtreeHeader.checksum` 透传到 `BtreeCursorRange` 和 `Cursor`。
3. **提交后那遍回收忽略了外部 pin**（已修）。`process_data_freed_pages_after_commit` 只看本进程的读事务，`set_pin_floor` 对它无效。已把外部水位夹进去。
4. **读者的 `epoch()` 是打开时的旧值**（已修）。`published_epoch` 读的是内存里的 header；读者在任何读事务里都不更新它。现在读者每次从盘上读。
5. **测试自身的问题**：崩溃测试的子进程没有派发 ROLE，子进程又把同一个测试完整跑了一遍，形成 fork 炸弹，泄漏了约 8 万个临时目录、把虚拟机的 /tmp（tmpfs）填满。已修；测试的临时目录也改到 `$HOME` 下，不占 tmpfs。

### 14.2 五条需求当前的状态（2026-12-07）

| 需求 | 状态 |
|---|---|
| R1 共享盘、一写多读 | 完成 |
| R2 写请求发到读者转给写者 | 完成：`/kv/...` 上的写在读者处 POST `/cluster/write` 转发，带 `request_id` 去重；失败重读 lease 再试一次 |
| R3 写者故障秒级切换 | 完成：常驻循环续租、失败降级、lease 过期后抢占、接管后 epoch+1；端到端测例杀掉写者后读者接管并继续写 |
| R4 连接发快照 + 定期推送 + 收集保留版本 | 完成：`/cluster/connect` 给快照，`/cluster/heartbeat` 上报 `retained_seq` 并回最新；写者 pin 表带 TTL，回收水位取最老 pin |
| R5 header 和页都带序列号 | 完成 |

带端到端测例：两个 `metadb serve` 进程、一个设备文件，写给读者被转发、读者看到提交、杀掉写者后读者接管、旧数据保留。

**还没做**（下一步）：
- 在真 EBS io2 Multi-Attach 上验证 O_DIRECT、NVMe reservation、`write_cache`。
- 转发去重表只在写者内存里：写者切换后，切换窗口内重试的请求可能被应用两次（需要把 request_id 落进提交，或者接受这个窗口）。
- 读者在脱离状态返回 503，不提供离线读（按设计 fail-closed）。

发现的一个实现细节（已修）：读者的后端缓存了打开时的逻辑长度，写者扩容后读者读新页会报“超出逻辑长度”。`BlockDeviceBackend::read` 现在遇到越界先重读一次长度头。

## 13. 已定

| 事项 | 决定 |
|---|---|
| 共享盘 | EBS io2 Multi-Attach；fencing 用 NVMe reservation（Write Exclusive） |
| 对外协议 | 先 Rust API（trait + 本地实现），跨节点一层薄的 HTTP/JSON；嵌入 DuckDB 时同进程直调 |
| 提交 fsync | 1 次；安全网是两个提交槽，最坏丢最后一个提交，不损坏 |
| 项目名 | metadb |
| 数据面 | 不管。metadb 只做一个将来用来存元数据的 KV，表结构由调用方定义 |
| 能力范围 | 只做 KV：get / put / delete / 范围扫描 / 事务。不做 `read_at(seq)` 时间旅行 |
| follower 页缓存 | 默认 1 GiB，最大 10 GiB，可配（redb 的 `cache_size`）。按 LRU 淘汰，扫描没有单独的限额 |

### 13.1 缓存大小的取舍（补一句解释）

follower 进程里缓存的是它读过的页。缓存大 → 命中率高、读盘少；缓存小 → 省内存。

- **1 GiB**（默认）：约 26 万个 4 KiB 页。
- **10 GiB**：约 260 万个页。按 1 亿条元数据、树高 5 估算，整棵树约 25 GiB；其中内部节点只占约 0.3 到 0.8 GiB，所以 10 GiB 能装下全部内部节点加相当一部分热叶子页，绝大多数查找只需要一次叶子页读盘，热了以后零读盘。
- 这只是上限，不是预分配。redb 按需占用，实际 RSS 由负载决定。
- 上限 10 GiB 的理由：再大就要和查询引擎自己抢内存（DuckDB 的 buffer manager 也要内存），而且超过整棵树的意义不大。
