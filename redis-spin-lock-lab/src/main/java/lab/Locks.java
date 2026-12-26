package lab;

import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.sync.RedisCommands;
import org.redisson.Redisson;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.integration.redis.util.RedisLockRegistry;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;

/** 실험에서 비교하는 락 구현들. 한 인스턴스 = 서버 한 대. */
public final class Locks {

    public interface DLock {
        boolean lock(String key, long waitMs) throws InterruptedException;

        void unlock(String key);

        default void close() {
        }
    }

    static final String CAD_LUA = """
            if redis.call('get', KEYS[1]) == ARGV[1] then
              return redis.call('del', KEYS[1])
            end
            return 0""";

    /** 직접 만든 Spin Lock: SET NX PX + Lua 해제. value = 서버 UUID + 스레드 id. */
    public static final class HandSpin implements DLock {
        final RedisClient client;
        final ThreadLocal<RedisCommands<String, String>> cmd;
        final String serverId = UUID.randomUUID().toString();
        final long ttlMs;
        final long retryMs;
        String cadSha;

        HandSpin(String uri, long ttlMs, long retryMs) {
            this.client = RedisClient.create(uri);
            var conn = client.connect().sync();
            this.cmd = ThreadLocal.withInitial(() -> conn);
            this.ttlMs = ttlMs;
            this.retryMs = retryMs;
            this.cadSha = conn.scriptLoad(CAD_LUA);
        }

        String token() {
            return serverId + ":" + Thread.currentThread().threadId();
        }

        @Override
        public boolean lock(String key, long waitMs) throws InterruptedException {
            long deadline = System.currentTimeMillis() + waitMs;
            while (true) {
                String ok = cmd.get().set(key, token(), SetArgs.Builder.nx().px(ttlMs));
                if ("OK".equals(ok)) {
                    return true;
                }
                if (System.currentTimeMillis() >= deadline) {
                    return false;
                }
                Thread.sleep(retryMs);
            }
        }

        @Override
        public void unlock(String key) {
            cmd.get().evalsha(cadSha, ScriptOutputType.INTEGER, new String[]{key}, token());
        }

        @Override
        public void close() {
            client.shutdown();
        }
    }

    /** Spring Integration RedisLockRegistry (SPIN_LOCK / PUB_SUB_LOCK). */
    public static final class Registry implements DLock {
        final LettuceConnectionFactory cf;
        final RedisLockRegistry registry;
        final Map<String, Lock> held = new ConcurrentHashMap<>();

        Registry(String host, int port, boolean pubSub, long ttlMs) {
            cf = new LettuceConnectionFactory(new RedisStandaloneConfiguration(host, port));
            cf.afterPropertiesSet();
            cf.start();
            registry = new RedisLockRegistry(cf, "lab", ttlMs);
            if (pubSub) {
                registry.setRedisLockType(RedisLockRegistry.RedisLockType.PUB_SUB_LOCK);
            }
            registry.setIdleBetweenTries(Duration.ofMillis(100));
        }

        @Override
        public boolean lock(String key, long waitMs) throws InterruptedException {
            Lock l = registry.obtain(key);
            if (l.tryLock(waitMs, TimeUnit.MILLISECONDS)) {
                held.put(key + Thread.currentThread().threadId(), l);
                return true;
            }
            return false;
        }

        @Override
        public void unlock(String key) {
            held.remove(key + Thread.currentThread().threadId()).unlock();
        }

        @Override
        public void close() {
            try {
                registry.destroy();
            } catch (Exception ignored) {
            }
            cf.destroy();
        }
    }

    /** Redisson RLock (Pub/Sub 대기, watchdog 기본). */
    public static final class RedissonLock implements DLock {
        final RedissonClient client;
        final Map<String, RLock> held = new ConcurrentHashMap<>();

        RedissonLock(String uri) {
            Config c = new Config();
            c.useSingleServer().setAddress(uri)
                    .setConnectionMinimumIdleSize(4)
                    .setConnectionPoolSize(16);
            client = Redisson.create(c);
        }

        @Override
        public boolean lock(String key, long waitMs) throws InterruptedException {
            RLock l = client.getLock(key);
            if (l.tryLock(waitMs, TimeUnit.MILLISECONDS)) {
                held.put(key + Thread.currentThread().threadId(), l);
                return true;
            }
            return false;
        }

        @Override
        public void unlock(String key) {
            held.remove(key + Thread.currentThread().threadId()).unlock();
        }

        @Override
        public void close() {
            client.shutdown();
        }
    }

    static DLock create(String impl, String host, int port, long ttlMs, long retryMs) {
        String uri = "redis://" + host + ":" + port;
        return switch (impl) {
            case "hand-spin" -> new HandSpin(uri, ttlMs, retryMs);
            case "registry-spin" -> new Registry(host, port, false, ttlMs);
            case "registry-pubsub" -> new Registry(host, port, true, ttlMs);
            case "redisson" -> new RedissonLock(uri);
            default -> throw new IllegalArgumentException(impl);
        };
    }
}
