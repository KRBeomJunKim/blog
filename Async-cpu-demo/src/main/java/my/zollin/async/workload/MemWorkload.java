package my.zollin.async.workload;

import java.util.concurrent.ThreadLocalRandom;

/**
 * 메모리 latency-bound 워크로드. per-request int[n] 할당 후
 * pointer chasing으로 prefetch를 무력화한다.
 */
public final class MemWorkload {

    private MemWorkload() {}

    public static int memChase(int n) {
        if (n <= 0) return 0;
        int[] buf = new int[n];
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        for (int i = 0; i < n; i++) {
            buf[i] = rnd.nextInt(n);
        }
        int idx = rnd.nextInt(n);
        for (int i = 0; i < n; i++) {
            idx = buf[idx];
        }
        return idx;
    }
}
