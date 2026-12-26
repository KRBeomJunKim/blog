package lab;

import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.sync.RedisCommands;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 실험 P5 — 펜싱 토큰.
 * 한정판 상품 재고를 한 개 판다 = 락 → 재고 읽기 → (결제 등 일) → 재고 쓰기 → 해제.
 * 저장소는 Redis 해시(qty, fence)로 흉내 내고, 쓰기를 Lua 로 처리한다.
 * 락 Redis 와 재고 Redis 는 -Dredis.port / -Dstock.port 로 따로 줄 수 있다.
 *
 * 사용: java -cp lab.jar lab.Fencing reset
 *       java -cp lab.jar lab.Fencing worker A plain|fenced|check 2000
 *       java -cp lab.jar lab.Fencing report
 *
 * 모드
 *   plain  — 저장소가 오는 대로 쓴다
 *   fenced — 저장소가 이미 본 토큰보다 작은 토큰의 쓰기를 거절한다
 *   fenced2 — fenced 에 더해, 읽을 때도 토큰을 저장소에 남긴다(작은 토큰은 읽기도 거절)
 *   check  —쓰기 직전에 락 값이 내 것인지 GET 으로 확인하고, 300ms 뒤 그냥 쓴다
 */
public final class Fencing {
    static final String LOCK = "p5:lock:item";
    static final String SEQ = "p5:fence:item";
    static final String STOCK = "p5:stock:item";
    static final String LOG = "p5:log";

    // 락을 잡았을 때만 토큰을 하나 올려 돌려준다. 못 잡으면 0
    static final String ACQUIRE = """
            if redis.call('set', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then
              return redis.call('incr', KEYS[2])
            end
            return 0""";
    static final String RENEW = """
            if redis.call('get', KEYS[1]) == ARGV[1] then
              return redis.call('pexpire', KEYS[1], ARGV[2])
            end
            return 0""";
    static final String RELEASE = """
            if redis.call('get', KEYS[1]) == ARGV[1] then
              return redis.call('del', KEYS[1])
            end
            return 0""";
    // 펜싱 없는 저장소: 오는 대로 쓴다
    static final String WRITE_PLAIN = """
            redis.call('hset', KEYS[1], 'qty', ARGV[1])
            return 1""";
    // 펜싱 저장소: 이미 본 토큰보다 작은 토큰의 쓰기는 거절한다
    static final String WRITE_FENCED = """
            local seen = tonumber(redis.call('hget', KEYS[1], 'fence') or '0')
            if tonumber(ARGV[2]) < seen then return 0 end
            redis.call('hset', KEYS[1], 'qty', ARGV[1], 'fence', ARGV[2])
            return 1""";

    // 펜싱 저장소(읽기도): 읽을 때도 토큰을 남겨, 그보다 작은 토큰은 읽기·쓰기 모두 거절한다
    static final String READ_FENCED = """
            local seen = tonumber(redis.call('hget', KEYS[1], 'fence') or '0')
            if tonumber(ARGV[1]) < seen then return -1 end
            redis.call('hset', KEYS[1], 'fence', ARGV[1])
            return tonumber(redis.call('hget', KEYS[1], 'qty'))""";

    static String host =System.getProperty("redis.host", "127.0.0.1");
    static int port = Integer.getInteger("redis.port", 6390);
    static int stockPort = Integer.getInteger("stock.port", port);

    static RedisCommands<String, String> conn(int p) {
        return RedisClient.create("redis://" + host + ":" + p).connect().sync();
    }

    public static void main(String[] a) throws Exception {
        switch (a[0]) {
            case "reset" -> reset();
            case "worker" -> worker(a[1], a[2], Long.parseLong(a[3]));
            case "report" -> report();
            default -> throw new IllegalArgumentException(a[0]);
        }
        System.exit(0);
    }

    static void reset() {
        var l = conn(port);
        l.del(LOCK, SEQ);
        var s = conn(stockPort);
        s.del(STOCK, LOG, "p5:sold");
        s.hset(STOCK, "qty", "100");
        s.hset(STOCK, "fence", "0");
    }

    static void log(RedisCommands<String, String> s, String name, String msg) {
        s.rpush(LOG, System.currentTimeMillis() + " " + name + " " + msg);
    }

    static void worker(String name, String mode, long workMs) throws Exception {
        var c = conn(port);
        var wc = conn(port);
        var s = conn(stockPort);
        var ws = conn(stockPort);
        String id = name + ":" + UUID.randomUUID();
        while (true) {
            long token;
            while ((token = (Long) c.eval(ACQUIRE, ScriptOutputType.INTEGER,
                    new String[]{LOCK, SEQ}, id, "3000")) == 0) {
                Thread.sleep(50);
            }
            log(s, name, "락 획득 token=" + token);

            ScheduledExecutorService wd = Executors.newSingleThreadScheduledExecutor();
            wd.scheduleWithFixedDelay(() -> {
                long r = (Long) wc.eval(RENEW, ScriptOutputType.INTEGER,
                        new String[]{LOCK}, id, "3000");
                log(ws, name, r == 1 ? "연장 성공" : "연장 실패");
            }, 1000, 1000, TimeUnit.MILLISECONDS);

            long qty;
            if (mode.equals("fenced2")) {
                long r = (Long) s.eval(READ_FENCED, ScriptOutputType.INTEGER,
                        new String[]{STOCK}, String.valueOf(token));
                if (r < 0) {
                    wd.shutdownNow();
                    c.eval(RELEASE, ScriptOutputType.INTEGER, new String[]{LOCK}, id);
                    log(s, name, "읽기 거절 token=" + token + " → 처음부터 다시");
                    continue;
                }
                qty = r;
            } else {
                qty = Long.parseLong(s.hget(STOCK, "qty"));
            }
            log(s, name, "재고 읽음 qty=" + qty);
            Thread.sleep(workMs);

            if (mode.equals("check")) {
                String holder = c.get(LOCK);
                if (!id.equals(holder)) {
                    wd.shutdownNow();
                    log(s, name, "락 확인 실패 → 쓰지 않고 처음부터 다시");
                    continue;
                }
                log(s, name, "락 확인 OK");
                Thread.sleep(300);
            }

            String script = mode.startsWith("fenced") ? WRITE_FENCED : WRITE_PLAIN;
            long ok = (Long) s.eval(script, ScriptOutputType.INTEGER,
                    new String[]{STOCK}, String.valueOf(qty - 1), String.valueOf(token));
            wd.shutdownNow();
            long rel = (Long) c.eval(RELEASE, ScriptOutputType.INTEGER, new String[]{LOCK}, id);
            if (ok == 1) {
                log(s, name, "재고 씀 qty=" + (qty - 1) + " token=" + token + " (해제=" + rel + ")");
                s.rpush("p5:sold", name);
                return;
            }
            log(s, name, "쓰기 거절 token=" + token + " (해제=" + rel + ") → 처음부터 다시");
        }
    }

    static void report() {
        var s = conn(stockPort);
        List<String> log = s.lrange(LOG, 0, -1);
        long base = Long.parseLong(log.get(0).substring(0, log.get(0).indexOf(' ')));
        int rejects = 0;
        for (String l : log) {
            long ts = Long.parseLong(l.substring(0, l.indexOf(' ')));
            String msg = l.substring(l.indexOf(' ') + 1);
            if (msg.contains("쓰기 거절")) rejects++;
            System.out.printf("  +%5d ms  %s%n", ts - base, msg);
        }
        System.out.println("  판매 성공 " + s.llen("p5:sold") + "건, 남은 재고 "
                + s.hget(STOCK, "qty") + ", 거절 " + rejects + "번, fence " + s.hget(STOCK, "fence"));
    }
}
