package my.zollin.async.workload;

/**
 * CPU-bound 워크로드. 1..n 누적합.
 * 순차 접근이라 캐시/prefetch에 친화적.
 */
public final class SumWorkload {

    private SumWorkload() {}

    public static long sumTo(long n) {
        long sum = 0;
        for (long i = 1; i <= n; i++) {
            sum += i;
        }
        return sum;
    }
}
