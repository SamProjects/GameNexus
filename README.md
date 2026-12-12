# GameNexus

基于 JDK 21 虚拟线程、Netty、Protobuf 和 Spring Boot 3 的分布式游戏服务端框架。

核心设计是将**服号（sid）与进程解耦**：逻辑服映射到分片（Shard），分片按需激活、空闲卸载，并支持在 Logic 节点间在线迁移；客户端连接由无状态网关（Gateway）统一维持，后端扩缩容和分片迁移对客户端透明。

架构细节见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)。

## 模块结构

| 模块 | 说明 |
|---|---|
| `nexus-core` | 协议目录、包编解码、注解分发、轻量 Actor、事件总线、玩家与分片运行时 |
| `nexus-net` | Netty WebSocket 服务端、节点间二进制长连接传输 |
| `nexus-cluster` | 节点注册、分片表、sid 映射、选主、负载打分与迁移协调（Local / Redis） |
| `nexus-data` | 组件持久化 SPI、内存实现、JDBC Blob 实现（带 epoch 条件写防脑裂，支持 Gzip） |
| `nexus-spring-boot-starter` | Spring Boot 3 自动装配，按 `gamenexus.node.role` 启动 Gateway 或 Logic |
| `nexus-demo` | 示例工程，含单机启动及网关 + 双 Logic 节点迁移集成测试 |

## 快速开始

环境要求：JDK 21+、Maven 3.9+。

```bash
# 编译并运行单元测试与集群迁移集成测试
mvn test

# 打包并启动单进程示例（WebSocket 监听 ws://127.0.0.1:8000/ws）
mvn package
java -jar nexus-demo/target/nexus-demo-1.0.0-SNAPSHOT.jar
```

## 业务接入

### 1. 协议配置

协议号枚举中的 `X = id` 会按命名约定自动配对 `XReq`（请求）、`XResp`（响应）和 `X`（推送），无需手动注册：

```yaml
gamenexus:
  protocol:
    id-enum: com.example.proto.MsgId
    message-packages:
      - com.example.proto
```

### 2. 处理器

放在启动类同级或子包下即可自动扫描：

```java
@GameController
public class BagController {

    @MsgHandler // 协议号由 ItemUseReq 自动推断
    public ItemUseResp use(Player player, ItemUseReq req) {
        Bag bag = player.getAndMarkDirty(Bag.class); // 懒加载并标脏，定时/下线/迁移时自动写回
        GameException.check(bag.has(req.getId()), Errors.ITEM_NOT_ENOUGH);

        player.push(ItemPush.newBuilder().setId(req.getId()).build());
        return ItemUseResp.getDefaultInstance();
    }

    @MsgHandler(target = MsgHandler.ExecTarget.SHARD) // 服级系统，在分片 Actor 内串行执行
    public RankResp rank(ShardContext shard, PlayerRef who, RankReq req) {
        // ...
    }
}
```

方法参数按需注入：请求消息、`Player`、`PlayerRef`、`ShardContext`、`RequestContext`；返回值支持 Protobuf 响应、`void`（回空包）或 `CompletionStage<Message>`。

### 3. 持久化组件

组件为带无参构造的 POJO，实现 `DataEntity` 即可（默认 JSON 序列化，可用 `@ComponentName` 固定存储名）：

```java
@ComponentName("bag")
public class Bag implements DataEntity {
    private Map<Integer, Integer> items = new HashMap<>();
    // getter / setter
}
```

### 4. 扩展点

将对应实现注册为 Spring Bean 即可生效：

- `AuthProvider`：网关登录鉴权（必选，由业务实现）
- `PlayerLifecycle`：登录、迁移恢复、离线、卸载钩子
- `ShardResolver`：自定义路由规则（如跨服协议路由到跨服分片）
- `ProtocolCatalogCustomizer`：补充登记不符合命名约定的协议
- `@Subscribe`：Actor 内同步事件订阅

## 部署与运维

| 角色 | 配置 | 说明 |
|---|---|---|
| Gateway × N | `gamenexus.node.role=gateway` | 面向客户端，无状态，按连接数扩容 |
| Logic × M | `gamenexus.node.role=logic` | 承载分片与业务，按在线人数随时增减 |
| 单机开发 | `role=all` + `cluster.store=local` | 网关与逻辑同进程运行，内存存储 |

生产环境配置 `gamenexus.cluster.store=redis` 与 `gamenexus.data.store=jdbc`（复用 `spring.datasource.*`），并确保每个进程的 `gamenexus.node.id` 全局唯一。

- **扩容**：直接启动新的 Logic 进程，新激活分片会优先分配到低负载节点，Leader 也会自动触发热点再平衡。
- **缩容**：调用 `LogicNode#drain(true)` 等待 `drained()` 完成后停机（收到 SIGTERM 时也会自动释放分片并落盘）。
- **合服**：调用 `ClusterStore#mapSid(sid, targetShardId)` 修改映射。
- **手动迁移**：调用 `Coordinator.migrate(store, shardId, targetNodeId)`。
