package lab;

import io.lettuce.core.RedisClient;
import io.lettuce.core.api.sync.RedisCommands;

import java.util.Map;
import java.util.TreeMap;

/** INFO 로 Redis 쪽 명령 수 · 바이트 · CPU 를 전후 비교한다. */
public final class Stats {
    final RedisClient client;
    final RedisCommands<String, String> cmd;

    Stats(String host, int port) {
        client = RedisClient.create("redis://" + host + ":" + port);
        cmd = client.connect().sync();
    }

    record Snap(Map<String, Long> calls, long netIn, long netOut, double cpu, long nanos) {
    }

    Snap snap() {
        Map<String, Long> calls = new TreeMap<>();
        for (String line : cmd.info("commandstats").split("\r?\n")) {
            if (line.startsWith("cmdstat_")) {
                String name = line.substring(8, line.indexOf(':'));
                String v = line.substring(line.indexOf("calls=") + 6);
                calls.put(name, Long.parseLong(v.substring(0, v.indexOf(','))));
            }
        }
        long in = 0, out = 0;
        for (String line : cmd.info("stats").split("\r?\n")) {
            if (line.startsWith("total_net_input_bytes:")) in = Long.parseLong(line.split(":")[1].trim());
            if (line.startsWith("total_net_output_bytes:")) out = Long.parseLong(line.split(":")[1].trim());
        }
        double cpu = 0;
        for (String line : cmd.info("cpu").split("\r?\n")) {
            if (line.startsWith("used_cpu_sys:") || line.startsWith("used_cpu_user:")) {
                cpu += Double.parseDouble(line.split(":")[1].trim());
            }
        }
        return new Snap(calls, in, out, cpu, System.nanoTime());
    }

    /** 두 스냅샷 차이를 ops 로 나눠 출력한다. INFO 자체 호출은 뺀다. */
    static String diff(Snap a, Snap b, long ops) {
        StringBuilder sb = new StringBuilder();
        long total = 0;
        Map<String, Long> d = new TreeMap<>();
        for (var e : b.calls().entrySet()) {
            if (e.getKey().equals("info")) continue;
            long v = e.getValue() - a.calls().getOrDefault(e.getKey(), 0L);
            if (v > 0) {
                d.put(e.getKey(), v);
                total += v;
            }
        }
        double sec = (b.nanos() - a.nanos()) / 1e9;
        double cpuSec = b.cpu() - a.cpu();
        sb.append(String.format("  redis_cmds_total=%d  per_op=%.3f%n", total, total / (double) ops));
        d.forEach((k, v) -> sb.append(String.format("    %-22s %10d  per_op=%.3f%n", k, v, v / (double) ops)));
        long in = b.netIn() - a.netIn(), out = b.netOut() - a.netOut();
        sb.append(String.format("  net_in=%d B (%.1f B/op)  net_out=%d B (%.1f B/op)%n",
                in, in / (double) ops, out, out / (double) ops));
        sb.append(String.format("  redis_cpu=%.3f s over %.1f s wall (%.1f%%), %.2f ms per 1000 ops%n",
                cpuSec, sec, cpuSec / sec * 100, cpuSec * 1000 / ops * 1000));
        return sb.toString();
    }
}
