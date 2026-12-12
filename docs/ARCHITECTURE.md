# GameNexus（游枢）架构设计

包名：`com.haiwaidao.game.gameNexus`　·　JDK 21（虚拟线程）　·　Netty 4.1　·　Protobuf 3　·　Spring Boot 3（仅用于装配，可选）

## 1. 设计背景与核心目标

传统滚服/分服游戏服务端常见痛点与 GameNexus 的应对方式：

| 传统架构痛点 | 后果 | GameNexus 做法 |
|---|---|---|
| 进程与服号(sid)一一绑定，每个服独占进程 | 大量滚服后出现成百上千个几乎空闲的进程，资源浪费严重 | **sid 与进程解耦**：sid → 分片(shard)，分片按需激活、空闲卸载、可迁移 |
| 按 playerId 的全局无界缓存（通知缓存、会话状态等） | 只增不减 → 堆内存持续膨胀 → OOM | 所有按玩家的状态都挂在 **玩家对象** 上，玩家卸载即整体可回收；框架内所有队列/缓存有上限 |
| 离线玩家常驻内存 | 堆内存随历史玩家数线性增长 | 离线玩家延迟（默认 5 分钟）写回并卸载；离线数量设上限（LRU） |
| 重量级分布式 Actor 框架与复杂的远程路径寻址 | 排障成本高、分片迁移困难 | 轻量自研 Actor（虚拟线程 + 有界邮箱），集群路由由分片表驱动 |
| 手写大量协议注册与路由样板代码 | 繁琐、易漏易错 | 协议号 **按命名约定自动推断**（`Login` ↔ `LoginReq/LoginResp`），处理器方法签名即契约 |

## 2. 进程角色

```
                 ┌──────────── HTTP ────────────┐
 Client ── ws ──►│ Gateway (N 个，无状态可扩)    │◄── 令牌校验(本地 HMAC，不回源)
                 │  持有 ws 连接 / 限流 / 编解码 │
                 └──────┬───────────────────────┘
                        │ 内部 TCP（长连接，二进制帧）
          ┌─────────────┼─────────────┐
     Logic-1        Logic-2   …    Logic-N      ← 承载分片(shard)，玩家 actor 在分片所在节点
          └─────────────┼─────────────┘
                        │
        ClusterStore (Redis)：节点注册 / 分片表(owner+epoch) / sid→shard 映射 / 选主锁
        Database (MySQL)：玩家数据（带 epoch 防脑裂写入）

 Login (HTTP，N 个)：渠道验证 → 账号/角色 → 签发令牌(HMAC, 含 accountId/roleId/sid/过期)
 Cross：跨服玩法，本质上是承载“跨服分片”的 Logic 节点（同一套代码，不同分片键）
 Admin：运维接口（排空节点、手动迁移、合服映射），可内嵌在任一 Logic 节点
```

- **Gateway**：唯一面向客户端的进程。首包为登录协议时调用 `AuthProvider` 校验令牌，绑定 `playerId + sid`，通过 sid→shard 映射与分片表找到目标 Logic 节点并转发。网关保持连接，因此后端迁移对客户端透明。
- **Logic**：执行业务。一个进程可以同时承载任意多个分片（例如 300 个只有 2 人在线的老服 + 1 个 1000 人的新服）。
- **Login**：只做认证和签发令牌，不参与游戏流量（框架提供 `TokenCodec`，具体登录逻辑由游戏实现）。

## 3. 分片(Shard)模型 —— 弹性伸缩的核心

- `sid`（玩家看到的服号）→ `shardId`（放置单位）。默认 `shardId == sid`；**合服 = 修改映射**，不迁移数据结构。
- 分片表：`shardId → {ownerNodeId, epoch, state}`，存于 ClusterStore。
- **按需激活**：分片无 owner 时，第一个请求到达的网关从负载最低的 Logic 节点里选一个，用 CAS 认领（epoch+1）。
- **空闲卸载**：分片内无在线玩家且空闲超过阈值（默认 10 分钟）→ 写回数据、释放 owner。大量无人在线的死服不占任何内存。
- **迁移（玩家无感）**：
  1. Leader（Logic 节点间 Redis 选主）决定把分片 S 从 A 迁到 B；
  2. A 将 S 置为 draining：新请求回复 `MOVED`（原包带回），网关把这些包放入该分片的待发队列；
  3. A 排空邮箱、写回所有脏数据、卸载玩家、释放 owner；
  4. B 被指派为 owner（epoch+1），分片表变更通过 pub/sub 推给所有网关；
  5. 网关重放待发队列到 B；B 首次收到某玩家的请求时懒加载玩家并恢复会话绑定（`onResume` 钩子）。
  客户端连接始终在网关，只感受到一次几十~几百毫秒的延迟。
- **扩容**：启动新 Logic 进程即自动注册；新激活分片优先落到它上，Leader 的再平衡会把热点分片移过去。
- **缩容**：对节点调用 drain（admin 接口或配置），Leader 把它的分片逐个迁走，之后进程即可安全下线。
- **宕机**：节点注册 TTL 过期 → Leader 清除其分片 owner → 下次请求按需在其他节点激活（数据以最后一次写回为准，写回间隔可配，默认 60s + 关键操作立即写）。
- **防脑裂**：所有写库带分片 epoch，`JdbcDataStore` 使用 `WHERE epoch <= ?` 条件写，旧 owner 的迟到写入被拒绝。

容量估算参考：4000 个服、同时在线 2000 人的典型滚服场景下，实际被激活的只有有人在线的分片，负载按“在线人数 + 活跃分片数”打分分配，冷节点几乎无内存占用，仅需 2~5 个 Logic 进程即可稳定承载。

## 4. 线程与 Actor

- 每个玩家一个 `Actor`（串行邮箱），每个分片一个分片 Actor（服级系统：排行、公会等）。
- Actor 在 **虚拟线程** 上执行，业务里可以直接写阻塞 IO（查库、RPC 同步等待），不会占用平台线程。
- 邮箱有上限（默认 1024），超限拒绝并返回错误码，杜绝消息堆积撑爆内存。
- 规则：玩家数据只在自己的 Actor 中修改；跨玩家交互通过 `actor.tell / ask` 或分片 Actor。

## 5. 开发体验（开箱即用）

```java
@GameController                       // 自动扫描注册，无需手写任何协议号
public class ItemController {

    @MsgHandler                       // 协议号由 ItemUseReq 推断为 MsgId.ItemUse
    public ItemUseResp use(Player player, ItemUseReq req) {
        player.getAndMarkDirty(Bag.class).use(req.getItemId(), req.getNum());   // 自动标脏、定时写回
        player.push(MoneyPush.newBuilder().setGold(...).build());           // 推送协议号同样自动推断
        return ItemUseResp.newBuilder().build();
    }

    @MsgHandler
    public void heartbeat(Player player, HeartBeatReq req) { ... }       // void = 无响应
}

@GameController
public class RankController {
    @MsgHandler(target = MsgHandler.ExecTarget.SHARD)   // 在分片 Actor 中执行（服级系统）
    public RankListResp list(ShardContext shard, PlayerRef who, RankListReq req) { ... }
}
```

- 参数可选注入：`Player`、`PlayerRef`、`ShardContext`、`RequestContext`、请求消息本身，顺序任意。
- 返回值：响应消息 / `void` / `CompletionStage<Resp>`；抛 `GameException(code)` → 包头 errcode。
- 事件：`@Subscribe void on(LevelUpEvent e)`，发布 `events.publish(e)`，在发布者所在 Actor 内同步执行。
- 玩家组件：实现 `DataEntity`（普通 POJO，JSON 存储，可替换编解码），`player.getAndMarkDirty(X.class)` 懒加载。
- 协议目录：`gamenexus.protocol.id-enum`（如 `...MsgId`）+ `message-packages`，启动时扫描生成 msgId ↔ 类型 ↔ 解析器的表；不符合约定的协议用 `ProtocolCatalogCustomizer` 显式登记。

## 6. 通信格式

- 客户端 ↔ 网关：WebSocket 二进制帧，16 字节大端包头 `[len][seq][msgId][code] + protobuf`。
- 网关 ↔ Logic / 节点间：长度前缀的二进制帧 `InternalFrame`（类型、playerId、shardId、sessionId、gatewayId、msgId、seq、code、reqId、epoch、body），零拷贝转发 protobuf 原始字节，网关不解析业务协议。

## 7. 内存安全清单（框架强制）

1. 邮箱、会话写队列（Netty 高低水位，超出断开慢客户端）、迁移待发队列、离线玩家缓存 —— 全部有界。
2. 玩家相关状态只能挂在 `Player` 上，卸载即释放；框架不提供“按 playerId 的全局 Map”。
3. 网关不反序列化 body；Logic 端 body 直接从池化 `ByteBuf` 解析，用完即释放。
4. 配置表不可变、全局共享一份。
5. 推荐 JVM：`-XX:+UseZGC -XX:+ZGenerational`，单进程 2~4G，靠横向扩展而非大堆。

## 8. 模块

| 模块 | 内容 |
|---|---|
| `nexus-core` | 协议目录、包编解码、注解、分发器、Actor、事件、错误码、玩家/分片运行时 |
| `nexus-net` | Netty WebSocket 服务端、内部 TCP 传输（客户端/服务端） |
| `nexus-cluster` | 节点注册、分片表、sid 映射、选主、负载打分、迁移/再平衡，Local 与 Redis 两种实现 |
| `nexus-data` | 玩家组件持久化 SPI、内存实现、JDBC blob 实现（epoch 防脑裂） |
| `nexus-spring-boot-starter` | 按 `gamenexus.node.role` 自动装配 gateway / logic |
| `nexus-demo` | 示例协议与处理器，含网关+双 Logic 迁移的集成测试 |
