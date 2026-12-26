package lab;

import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.sync.RedisCommands;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public final class Main {
    static String host = System.getProperty("redis.host", "127.0.0.1");
    static int port = Integer.getInteger("redis.port", 6379);

    public static void main(String[] a) throws Exception {
        System.out.println("== " + String.join(" ", a));
        switch (a[0]) {
            case "cost" -> cost(a[1], Integer.parseInt(a[2]));
            case "rate" -> rate(a[1], Integer.parseInt(a[2]), Integer.parseInt(a[3]));
            case "contend" -> contend(a[1], Integer.parseInt(a[2]), Long.parseLong(a[3]),
                    Integer.parseInt(a[4]), Long.parseLong(a[5]));
            case "p1-crash" -> p1Crash(a[1]);
            case "p1-check" -> p1Check();
            case "p2-release" -> p2Release(a[1], Integer.parseInt(a[2]));
            case "p3-worker" -> p3Worker(a[1], a[2], Long.parseLong(a[3]));
            case "p3-report" -> p3Report();
            case "p4-pool" -> p4Pool(a[1]);
            default -> throw new IllegalArgumentException(a[0]);
        }
        System.exit(0);
    }

    static RedisCommands<String, String> raw() {
        return RedisClient.create("redis://" + host + ":" + port).connect().sync();
    }

    static long pct(List<Long> xs, double p) {
        if (xs.isEmpty()) return -1;
        List<Long> s = new ArrayList<>(xs);
        Collections.sort(s);
        return s.get((int) Math.min(s.size() - 1, Math.floor(p * s.size())));
    }

    // ---- 실험 A: 경합 없을 때 획득+해제 1회의 비용 ------------------------------------------
    static void cost(String impl, int n) throws Exception {
        Locks.DLock lock = Locks.create(impl, host, port, 30_000, 100);
        Stats st = new Stats(host, port);
        String run = UUID.randomUUID().toString().substring(0, 8);
        for (int i = 0; i < 500; i++) { // 워밍업 (CAS/CAD 폴백 감지도 여기서 끝난다)
            lock.lock("warm:" + run + ":" + i, 1000);
            lock.unlock("warm:" + run + ":" + i);
        }
        Thread.sleep(500);
        List<Long> lat = new ArrayList<>(n);
        var s0 = st.snap();
        for (int i = 0; i < n; i++) {
            String k = "cost:" + run + ":" + i;
            long t = System.nanoTime();
            if (!lock.lock(k, 1000)) throw new IllegalStateException("no lock");
            lock.unlock(k);
            lat.add((System.nanoTime() - t) / 1000);
        }
        var s1 = st.snap();
        System.out.printf("impl=%s n=%d  lock+unlock latency us p50=%d p99=%d%n",
                impl, n, pct(lat, .5), pct(lat, .99));
        System.out.print(Stats.diff(s0, s1, n));
        lock.close();
    }

    // ---- 실험 B: 경합 없이 짧게 자주 잡을 때 (스레드마다 자기 키) ----------------------------
    static void rate(String impl, int threads, int seconds) throws Exception {
        Locks.DLock lock = Locks.create(impl, host, port, 30_000, 100);
        Stats st = new Stats(host, port);
        AtomicLong ops = new AtomicLong();
        long end = System.currentTimeMillis() + seconds * 1000L;
        ExecutorService ex = Executors.newFixedThreadPool(threads);
        var s0 = st.snap();
        for (int t = 0; t < threads; t++) {
            String k = "rate:" + t;
            ex.submit(() -> {
                while (System.currentTimeMillis() < end) {
                    if (lock.lock(k, 1000)) {
                        lock.unlock(k);
                        ops.incrementAndGet();
                    }
                }
                return null;
            });
        }
        ex.shutdown();
        ex.awaitTermination(seconds + 30, TimeUnit.SECONDS);
        var s1 = st.snap();
        System.out.printf("impl=%s threads=%d  ops=%d  ops/s=%.0f%n", impl, threads, ops.get(),
                ops.get() / (double) seconds);
        System.out.print(Stats.diff(s0, s1, ops.get()));
        lock.close();
    }

    // ---- 실험 C: 같은 키에 서버 S 대가 계속 몰릴 때 -----------------------------------------
    static void contend(String impl, int servers, long holdMs, int seconds, long retryMs) throws Exception {
        List<Locks.DLock> locks = new ArrayList<>();
        for (int i = 0; i < servers; i++) locks.add(Locks.create(impl, host, port, 30_000, retryMs));
        Stats st = new Stats(host, port);
        String key = "hot:" + UUID.randomUUID().toString().substring(0, 8);
        ConcurrentLinkedQueue<Long> waits = new ConcurrentLinkedQueue<>();
        AtomicInteger fails = new AtomicInteger();
        AtomicInteger active = new AtomicInteger();
        AtomicInteger overlap = new AtomicInteger();
        int[] per = new int[servers];
        long end = System.currentTimeMillis() + seconds * 1000L;
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService ex = Executors.newFixedThreadPool(servers);
        var s0 = st.snap();
        for (int i = 0; i < servers; i++) {
            int idx = i;
            Locks.DLock l = locks.get(i);
            ex.submit(() -> {
                go.await();
                while (System.currentTimeMillis() < end) {
                    long t = System.nanoTime();
                    if (!l.lock(key, 10_000)) {
                        fails.incrementAndGet();
                        continue;
                    }
                    waits.add((System.nanoTime() - t) / 1_000_000);
                    if (active.incrementAndGet() > 1) overlap.incrementAndGet();
                    Thread.sleep(holdMs);
                    active.decrementAndGet();
                    per[idx]++;
                    l.unlock(key);
                }
                return null;
            });
        }
        go.countDown();
        ex.shutdown();
        ex.awaitTermination(seconds + 60, TimeUnit.SECONDS);
        var s1 = st.snap();
        List<Long> w = new ArrayList<>(waits);
        System.out.printf("impl=%s servers=%d hold=%dms retry=%dms  acquired=%d fails=%d overlap=%d"
                        + "  wait ms p50=%d p99=%d max=%d  per-server=%s%n",
                impl, servers, holdMs, retryMs, w.size(), fails.get(), overlap.get(),
                pct(w, .5), pct(w, .99), pct(w, 1), Arrays.toString(per));
        System.out.print(Stats.diff(s0, s1, w.size()));
        locks.forEach(Locks.DLock::close);
    }

    // ---- 함정 1: SETNX 와 EXPIRE 사이에 프로세스가 죽으면 -------------------------------------
    static void p1Crash(String mode) {
        var c = raw();
        c.del("p1:job");
        if (mode.equals("setnx")) {
            c.setnx("p1:job", "server-a");
            System.out.println("SETNX done, crashing before EXPIRE");
            Runtime.getRuntime().halt(1); // EXPIRE 를 보내지 못하고 죽는다
            c.expire("p1:job", 3);
        } else {
            c.set("p1:job", "server-a", SetArgs.Builder.nx().px(3000));
            System.out.println("SET NX PX 3000 done, crashing");
            Runtime.getRuntime().halt(1);
        }
    }

    static void p1Check() throws Exception {
        var c = raw();
        System.out.printf("after crash: value=%s pttl=%d%n", c.get("p1:job"), c.pttl("p1:job"));
        long t = System.currentTimeMillis();
        boolean ok = false;
        while (System.currentTimeMillis() - t < 10_000) {
            if ("OK".equals(c.set("p1:job", "server-b", SetArgs.Builder.nx().px(3000)))) {
                ok = true;
                break;
            }
            Thread.sleep(100);
        }
        System.out.printf("server-b acquired=%s after %d ms (gave up at 10000)%n", ok,
                System.currentTimeMillis() - t);
        c.del("p1:job");
    }

    // ---- 함정 2: 해제할 때 남의 락을 지운다 ----------------------------------------------------
    // 작업(1.5초)이 TTL(1초)보다 길어 락이 중간에 풀리는 상황에서 해제 방식만 바꾼다.
    // del: 그냥 DEL / cad: 내 값이면 DEL(Lua) / cad-threadname: 값이 서버마다 같은 스레드 이름
    static void p2Release(String mode, int rounds) throws Exception {
        var setup = raw();
        String key = "p2:" + mode;
        setup.del(key);
        String sha = setup.scriptLoad(Locks.CAD_LUA);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger entries = new AtomicInteger();
        AtomicInteger enteredWhileBusy = new AtomicInteger();
        AtomicInteger threeAtOnce = new AtomicInteger();
        AtomicInteger killedOthers = new AtomicInteger();
        AtomicReference<String> owner = new AtomicReference<>();
        int workers = 3;
        ExecutorService ex = Executors.newFixedThreadPool(workers);
        List<Future<?>> fs = new ArrayList<>();
        for (int w = 0; w < workers; w++) {
            String name = "server-" + (char) ('a' + w);
            String token = mode.equals("cad-threadname") ? "http-nio-8080-exec-1" : name + ":" + UUID.randomUUID();
            fs.add(ex.submit(() -> {
                var c = raw();
                for (int r = 0; r < rounds; r++) {
                    while (!"OK".equals(c.set(key, token, SetArgs.Builder.nx().px(1000)))) Thread.sleep(20);
                    owner.set(name);
                    entries.incrementAndGet();
                    int now = active.incrementAndGet();
                    if (now >= 2) enteredWhileBusy.incrementAndGet();
                    if (now >= 3) threeAtOnce.incrementAndGet();
                    Thread.sleep(1500);
                    active.decrementAndGet();
                    String realOwner = owner.get();
                    long deleted = switch (mode) {
                        case "del" -> c.del(key);
                        default -> c.evalsha(sha, ScriptOutputType.INTEGER, new String[]{key}, token);
                    };
                    if (deleted == 1 && !name.equals(realOwner)) killedOthers.incrementAndGet();
                    Thread.sleep(30);
                }
                return null;
            }));
        }
        for (var f : fs) f.get();
        System.out.printf("mode=%s entries=%d entered-while-someone-inside=%d three-at-once=%d "
                        + "deleted-someone-elses-lock=%d%n",
                mode, entries.get(), enteredWhileBusy.get(), threeAtOnce.get(), killedOthers.get());
        ex.shutdownNow();
    }

    // ---- 함정 3: TTL 보다 긴 작업 · watchdog · 프로세스 정지 ---------------------------------
    static void p3Worker(String name, String mode, long workMs) throws Exception {
        var c = raw();
        String key = "p3:job";
        String token = name + ":" + UUID.randomUUID();
        String sha = c.scriptLoad(Locks.CAD_LUA);
        String renewSha = c.scriptLoad("""
                if redis.call('get', KEYS[1]) == ARGV[1] then
                  return redis.call('pexpire', KEYS[1], ARGV[2])
                end
                return 0""");
        long t0 = System.currentTimeMillis();
        while (!"OK".equals(c.set(key, token, SetArgs.Builder.nx().px(3000)))) Thread.sleep(50);
        c.rpush("p3:log", name + " acquired " + System.currentTimeMillis());
        ScheduledExecutorService wd = Executors.newSingleThreadScheduledExecutor();
        if (mode.equals("watchdog")) {
            var wc = raw();
            wd.scheduleWithFixedDelay(() -> {
                long r = (Long) wc.evalsha(renewSha, ScriptOutputType.INTEGER, new String[]{key}, token, "3000");
                wc.rpush("p3:log", name + " renew=" + r + " " + System.currentTimeMillis());
            }, 1000, 1000, TimeUnit.MILLISECONDS);
        }
        long start = System.currentTimeMillis();
        int seq = 0;
        while (System.currentTimeMillis() - start < workMs) {
            c.rpush("p3:log", name + " write#" + (++seq) + " " + System.currentTimeMillis());
            Thread.sleep(500);
        }
        wd.shutdownNow();
        long r = (Long) c.evalsha(sha, ScriptOutputType.INTEGER, new String[]{key}, token);
        c.rpush("p3:log", name + " release=" + r + " " + System.currentTimeMillis());
        System.out.printf("%s waited %d ms, release=%d%n", name, start - t0, r);
    }

    static void p3Report() {
        var c = raw();
        List<String> log = c.lrange("p3:log", 0, -1);
        long base = log.isEmpty() ? 0 : Long.parseLong(log.get(0).substring(log.get(0).lastIndexOf(' ') + 1));
        for (String l : log) {
            long ts = Long.parseLong(l.substring(l.lastIndexOf(' ') + 1));
            System.out.printf("  +%5d ms  %s%n", ts - base, l.substring(0, l.lastIndexOf(' ')));
        }
        c.del("p3:log", "p3:job");
    }

    // ---- 함정 4: 획득 대기 timeout 이 없으면 스레드 풀이 막힌다 -----------------------------
    static void p4Pool(String mode) throws Exception {
        var holderLock = new Locks.HandSpin("redis://" + host + ":" + port, 30_000, 100);
        var lock = new Locks.HandSpin("redis://" + host + ":" + port, 30_000, 100);
        String key = "p4:" + mode;
        raw().del(key);
        Thread holder = new Thread(() -> {
            try {
                holderLock.lock(key, 1000);
                Thread.sleep(15_000); // 누군가 락을 15초 쥐고 있다
                holderLock.unlock(key);
            } catch (InterruptedException ignored) {
            }
        });
        holder.start();
        Thread.sleep(200);
        ExecutorService pool = Executors.newFixedThreadPool(8); // 요청 스레드 8개짜리 서버
        long wait = mode.equals("forever") ? Long.MAX_VALUE / 2 : 1000;
        AtomicInteger timedOut = new AtomicInteger();
        for (int i = 0; i < 8; i++) {
            pool.submit(() -> {
                if (lock.lock(key, wait)) lock.unlock(key);
                else timedOut.incrementAndGet();
                return null;
            });
        }
        long t = System.currentTimeMillis();
        pool.submit(() -> null).get(); // 락과 무관한 요청 하나
        System.out.printf("mode=%s  unrelated request finished after %d ms, lock requests timed out=%d%n",
                mode, System.currentTimeMillis() - t, timedOut.get());
        pool.shutdownNow();
        holder.join();
    }
}
