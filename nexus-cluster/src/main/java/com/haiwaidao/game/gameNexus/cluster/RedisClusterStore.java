package com.haiwaidao.game.gameNexus.cluster;

import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.pubsub.RedisPubSubAdapter;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 基于 Redis 的集群存储。分片表的所有修改用 Lua 脚本做 CAS，修改后 PUBLISH 通知所有节点。
 *
 * <pre>
 * {ns}:node:{id}  STRING  NodeInfo（PX ttl）
 * {ns}:nodes      SET     已注册节点 id
 * {ns}:shard      HASH    shardId → "owner|epoch|next"
 * {ns}:sidmap     HASH    sid → shardId
 * {ns}:leader     STRING  leader nodeId（PX ttl）
 * {ns}:events     CHANNEL 变更的 shardId（-1 = sid 映射变更）
 * </pre>
 */
public final class RedisClusterStore implements ClusterStore {

    private static final Logger log = LoggerFactory.getLogger(RedisClusterStore.class);

    private static final String PARSE = """
            local function parse(v)
              if not v then return nil end
              local n, e, x = string.match(v, '^(-?%d+)|(%d+)|(-?%d+)$')
              return tonumber(n), tonumber(e), tonumber(x)
            end
            local function put(n, e, x)
              local nv = string.format('%d|%d|%d', n, e, x)
              redis.call('HSET', KEYS[1], ARGV[1], nv)
              redis.call('PUBLISH', KEYS[2], ARGV[1])
              return nv
            end
            """;

    /** ARGV: shardId, nodeId */
    private static final String CLAIM = PARSE + """
            local n, e, x = parse(redis.call('HGET', KEYS[1], ARGV[1]))
            if n and n ~= -1 then return false end
            return put(tonumber(ARGV[2]), (e or 0) + 1, -1)
            """;

    /** ARGV: shardId, nodeId, epoch */
    private static final String RELEASE = PARSE + """
            local n, e, x = parse(redis.call('HGET', KEYS[1], ARGV[1]))
            if not n or n ~= tonumber(ARGV[2]) or e ~= tonumber(ARGV[3]) then return false end
            return put(x, e + 1, -1)
            """;

    /** ARGV: shardId, epoch, target */
    private static final String MIGRATE = PARSE + """
            local n, e, x = parse(redis.call('HGET', KEYS[1], ARGV[1]))
            if not n or n == -1 or x ~= -1 or e ~= tonumber(ARGV[2]) then return false end
            return put(n, e, tonumber(ARGV[3]))
            """;

    /** ARGV: shardId, deadNodeId, epoch */
    private static final String EVICT = PARSE + """
            local n, e, x = parse(redis.call('HGET', KEYS[1], ARGV[1]))
            if not n or n ~= tonumber(ARGV[2]) or e ~= tonumber(ARGV[3]) then return false end
            return put(-1, e + 1, -1)
            """;

    /** KEYS[1]=leader ARGV: nodeId, ttlMs */
    private static final String LEAD = """
            local cur = redis.call('GET', KEYS[1])
            if cur == false or cur == ARGV[1] then
              redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
              return 1
            end
            return 0
            """;

    private final String ns;
    private final RedisClient client;
    private final StatefulRedisConnection<String, String> conn;
    private final RedisCommands<String, String> redis;
    private final StatefulRedisPubSubConnection<String, String> sub;
    private final List<ChangeListener> listeners = new CopyOnWriteArrayList<>();

    private final java.util.concurrent.ExecutorService pubsubExecutor =
            java.util.concurrent.Executors.newSingleThreadExecutor(Thread.ofVirtual().name("gn-redis-pubsub-", 0).factory());

    public RedisClusterStore(String redisUri, String namespace) {
        this.ns = namespace;
        this.client = RedisClient.create(redisUri);
        this.conn = client.connect();
        this.redis = conn.sync();
        this.sub = client.connectPubSub();
        sub.addListener(new RedisPubSubAdapter<>() {
            @Override
            public void message(String channel, String message) {
                int id;
                try {
                    id = Integer.parseInt(message);
                } catch (NumberFormatException e) {
                    return;
                }
                pubsubExecutor.execute(() -> {
                    for (ChangeListener l : listeners) {
                        try {
                            l.onChange(id);
                        } catch (Throwable t) {
                            log.error("集群变更回调异常", t);
                        }
                    }
                });
            }
        });
        sub.sync().subscribe(key("events"));
    }

    private String key(String k) {
        return "{" + ns + "}:" + k;
    }

    @Override
    public void heartbeat(NodeInfo node, Duration ttl) {
        redis.set(key("node:" + node.nodeId()), node.encode(), SetArgs.Builder.px(ttl.toMillis()));
        redis.sadd(key("nodes"), String.valueOf(node.nodeId()));
    }

    @Override
    public void unregister(int nodeId) {
        redis.del(key("node:" + nodeId));
        redis.srem(key("nodes"), String.valueOf(nodeId));
    }

    @Override
    public List<NodeInfo> nodes() {
        Set<String> ids = redis.smembers(key("nodes"));
        List<NodeInfo> out = new ArrayList<>(ids.size());
        for (String id : ids) {
            String v = redis.get(key("node:" + id));
            if (v == null) {
                redis.srem(key("nodes"), id);
            } else {
                out.add(NodeInfo.decode(v));
            }
        }
        return out;
    }

    @Override
    public ShardOwner owner(int shardId) {
        String v = redis.hget(key("shard"), String.valueOf(shardId));
        return v == null ? null : ShardOwner.decode(shardId, v);
    }

    @Override
    public Map<Integer, ShardOwner> owners() {
        Map<Integer, ShardOwner> out = new HashMap<>();
        redis.hgetall(key("shard")).forEach((k, v) -> {
            int id = Integer.parseInt(k);
            out.put(id, ShardOwner.decode(id, v));
        });
        return out;
    }

    private ShardOwner cas(String script, int shardId, Object... args) {
        String[] argv = new String[args.length + 1];
        argv[0] = String.valueOf(shardId);
        for (int i = 0; i < args.length; i++) {
            argv[i + 1] = String.valueOf(args[i]);
        }
        Object r = redis.eval(script, ScriptOutputType.VALUE, new String[]{key("shard"), key("events")}, argv);
        return r == null ? null : ShardOwner.decode(shardId, r.toString());
    }

    @Override
    public ShardOwner claim(int shardId, int nodeId) {
        return cas(CLAIM, shardId, nodeId);
    }

    @Override
    public ShardOwner release(int shardId, int nodeId, long epoch) {
        return cas(RELEASE, shardId, nodeId, epoch);
    }

    @Override
    public boolean setMigration(int shardId, long epoch, int targetNodeId) {
        return cas(MIGRATE, shardId, epoch, targetNodeId) != null;
    }

    @Override
    public boolean evict(int shardId, int deadNodeId, long epoch) {
        return cas(EVICT, shardId, deadNodeId, epoch) != null;
    }

    @Override
    public Map<Integer, Integer> sidMapping() {
        Map<Integer, Integer> out = new HashMap<>();
        redis.hgetall(key("sidmap")).forEach((k, v) -> out.put(Integer.parseInt(k), Integer.parseInt(v)));
        return out;
    }

    @Override
    public void mapSid(int sid, int shardId) {
        redis.hset(key("sidmap"), String.valueOf(sid), String.valueOf(shardId));
        redis.publish(key("events"), String.valueOf(SID_MAPPING_CHANGED));
    }

    @Override
    public boolean tryLead(int nodeId, Duration ttl) {
        Long r = redis.eval(LEAD, ScriptOutputType.INTEGER, new String[]{key("leader")},
                String.valueOf(nodeId), String.valueOf(ttl.toMillis()));
        return r != null && r == 1L;
    }

    @Override
    public void subscribe(ChangeListener listener) {
        listeners.add(listener);
    }

    @Override
    public void close() {
        pubsubExecutor.shutdownNow();
        sub.close();
        conn.close();
        client.shutdown();
    }
}
