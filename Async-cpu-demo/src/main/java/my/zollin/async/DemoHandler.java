package my.zollin.async;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.netty.util.CharsetUtil;
import io.netty.util.concurrent.FutureListener;
import my.zollin.async.workload.FetchWorkload;
import my.zollin.async.workload.MemWorkload;
import my.zollin.async.workload.SumWorkload;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * HTTP 요청을 워크로드로 라우팅합니다.
 *   GET /sum?n=&lt;long&gt;            → {@link SumWorkload}        (CPU-bound)
 *   GET /mem?n=&lt;int&gt;             → {@link MemWorkload}        (memory latency-bound)
 *   GET /fetch?delay=&lt;sec&gt;       → {@link FetchWorkload}, httpbin.org/delay/N
 *   GET /fetch?id=&lt;n&gt;            → {@link FetchWorkload}, jsonplaceholder.typicode.com/posts/N
 *   GET /mixed?mem=&amp;sum=&amp;delay=  → 현실적 혼합 워크로드 (mem stall → CPU → 외부 fetch)
 */
public class DemoHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

    private static final Logger log = LoggerFactory.getLogger(DemoHandler.class);

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest req) {
        QueryStringDecoder qs = new QueryStringDecoder(req.uri());
        String path = qs.path();
        Map<String, List<String>> params = qs.parameters();

        // /fetch는 비동기 경로다. EventLoop를 막지 않고 즉시 반환한다.
        if ("/fetch".equals(path)) {
            handleFetch(ctx, req, params);
            return;
        }
        // /mixed: mem(sync) → sum(sync) → fetch(async). EL은 mem+sum 동안만 점유.
        if ("/mixed".equals(path)) {
            handleMixed(ctx, req, params);
            return;
        }

        long start = System.nanoTime();
        String body;
        HttpResponseStatus status = HttpResponseStatus.OK;

        switch (path) {
            case "/sum" -> {
                Long n = parseLongParam(params, "n");
                if (n == null) {
                    body = "ERR: usage: /sum?n=<long>\n";
                    status = HttpResponseStatus.BAD_REQUEST;
                } else {
                    body = format("sum", n, "sum=" + SumWorkload.sumTo(n), start);
                }
            }
            case "/mem" -> {
                Long n = parseLongParam(params, "n");
                if (n == null) {
                    body = "ERR: usage: /mem?n=<int>\n";
                    status = HttpResponseStatus.BAD_REQUEST;
                } else {
                    int sink = MemWorkload.memChase(n.intValue());
                    body = format("mem", n, "memChase done (sink=" + sink + ")", start);
                }
            }
            default -> {
                body = "ERR: unknown path: " + path + "\n";
                status = HttpResponseStatus.NOT_FOUND;
            }
        }

        sendResponseSync(ctx, req, status, body);
    }

    /**
     * /fetch 처리. Netty native HTTP 클라이언트로 발사하고 즉시 EventLoop를 풀어준다.
     * outbound {@link io.netty.bootstrap.Bootstrap}에 server 채널과 <b>같은 EventLoop</b>를
     * 넘기므로, 응답 콜백은 자동으로 같은 EL에서 실행된다 — 별도 디스패치 불필요.
     * <p>
     * /fetch?count=N 이면 jsonplaceholder posts/1..N 을 <b>동시에</b> 호출 (EL 비차단 다중화).
     * 한 워커 EL이 N 개 outbound 를 동시 진행 — 워커 1개로도 충분하다는 데모 핵심.
     */
    private void handleFetch(ChannelHandlerContext ctx,
                             FullHttpRequest req,
                             Map<String, List<String>> params) {
        long startNanos = System.nanoTime();
        Long delay = parseLongParam(params, "delay");
        Long id = parseLongParam(params, "id");
        Long count = parseLongParam(params, "count");

        if (count != null) {
            handleFetchMany(ctx, req, count.intValue(), startNanos);
            return;
        }
        if (delay == null && id == null) {
            sendResponseSync(ctx, req, HttpResponseStatus.BAD_REQUEST,
                    "ERR: usage: /fetch?delay=<sec> | /fetch?id=<n> | /fetch?count=<n>\n");
            return;
        }

        final String url;
        final long arg;
        final Duration timeout;
        if (delay != null) {
            url = "https://httpbin.org/delay/" + delay;
            arg = delay;
            timeout = Duration.ofSeconds(delay + 5);
        } else {
            url = "https://jsonplaceholder.typicode.com/posts/" + id;
            arg = id;
            timeout = Duration.ofSeconds(10);
        }

        final URI uri;
        try {
            uri = URI.create(url);
        } catch (IllegalArgumentException e) {
            sendResponseSync(ctx, req, HttpResponseStatus.BAD_REQUEST,
                    "ERR: bad url: " + url + "\n");
            return;
        }

        // req는 channelRead0 종료 후 자동 release 되므로, 콜백에서 참조하지 않도록
        // keepAlive 정보를 미리 추출해 둔다.
        final boolean keepAlive = HttpUtil.isKeepAlive(req);

        FetchWorkload.fetchAsync(ctx.channel().eventLoop(), uri, timeout)
                .addListener((FutureListener<FetchWorkload.Result>) f -> {
                    // 같은 EL에서 실행됨 — 디스패치 불필요.
                    if (!ctx.channel().isActive()) return;

                    String body;
                    HttpResponseStatus status;
                    if (f.isSuccess()) {
                        FetchWorkload.Result r = f.getNow();
                        body = format("fetch", arg,
                                "status=" + r.status() + " len=" + r.bodyLen()
                                        + " body=\"" + r.snippet() + "\"",
                                startNanos);
                        status = HttpResponseStatus.OK;
                    } else {
                        Throwable cause = f.cause();
                        body = format("fetch", arg,
                                "ERR " + cause.getClass().getSimpleName() + ": " + cause.getMessage(),
                                startNanos);
                        status = HttpResponseStatus.BAD_GATEWAY;
                    }
                    writeResponse(ctx, keepAlive, status, body);
                });
    }

    /**
     * /fetch?count=N — jsonplaceholder posts/1..N 을 <b>순차</b> 호출 (이전 응답이 와야 다음 시작).
     * 마지막 응답 받으면 client 에 회신. EL 비차단이라 fetch 대기 동안 EL 은 다른 req 처리 가능.
     */
    private void handleFetchMany(ChannelHandlerContext ctx,
                                 FullHttpRequest req,
                                 int count,
                                 long startNanos) {
        if (count <= 0 || count > 100) {
            sendResponseSync(ctx, req, HttpResponseStatus.BAD_REQUEST,
                    "ERR: count must be 1..100\n");
            return;
        }
        boolean keepAlive = HttpUtil.isKeepAlive(req);
        fetchOneByOne(ctx, count, 1, 0, 0, startNanos, keepAlive);
    }

    /**
     * 순차 fetch 재귀 — 한 응답 콜백에서 다음 fetch 시작. 모두 끝나면 응답 회신.
     * 콜백이 EL 에서 실행되므로 race condition 없음, 동기화 불필요.
     */
    private void fetchOneByOne(ChannelHandlerContext ctx,
                               int total, int current,
                               int okCount, int failCount,
                               long startNanos, boolean keepAlive) {
        if (current > total) {
            if (!ctx.channel().isActive()) return;
            long totalMs = (System.nanoTime() - startNanos) / 1_000_000;
            String thread = Thread.currentThread().getName();
            String body = "fetch-many count=" + total
                    + " ok=" + okCount + " fail=" + failCount
                    + " (" + totalMs + "ms on " + thread + ")\n";
            HttpResponseStatus status = (failCount == 0)
                    ? HttpResponseStatus.OK
                    : HttpResponseStatus.BAD_GATEWAY;
            writeResponse(ctx, keepAlive, status, body);
            return;
        }
        URI uri = URI.create("https://jsonplaceholder.typicode.com/posts/" + current);
        Duration timeout = Duration.ofSeconds(15);
        FetchWorkload.fetchAsync(ctx.channel().eventLoop(), uri, timeout)
                .addListener((FutureListener<FetchWorkload.Result>) f -> {
                    int newOk = okCount;
                    int newFail = failCount;
                    if (f.isSuccess() && f.getNow().status() == 200) newOk++;
                    else newFail++;
                    fetchOneByOne(ctx, total, current + 1, newOk, newFail, startNanos, keepAlive);
                });
    }

    /**
     * /mixed 처리 — 현실적 혼합 워크로드. 한 요청 안에서:
     *   1) {@link MemWorkload#memChase}로 큰 객체 할당+포인터 체이싱 (mem stall, EL 점유)
     *   2) {@link SumWorkload#sumTo}로 CPU 연산 (CPU bound, EL 점유)
     *   3) {@link FetchWorkload#fetchAsync}로 외부 HTTP 호출 (async, EL 비점유)
     *   4) 응답
     * <p>
     * 핵심: 한 요청의 EL 점유 시간이 mem+sum 구간으로 줄어들어, 워커 N개일 때
     * 처리량이 거의 N배로 늘어난다 — fetch 대기 동안 다른 요청을 같은 EL에서
     * 동시 진행할 수 있기 때문. workers=1 vs workers=cpu*2 비교용 시나리오.
     */
    private void handleMixed(ChannelHandlerContext ctx,
                             FullHttpRequest req,
                             Map<String, List<String>> params) {
        long startNanos = System.nanoTime();
        Long memN = parseLongParam(params, "mem");
        Long sumN = parseLongParam(params, "sum");
        Long delay = parseLongParam(params, "delay");
        Long count = parseLongParam(params, "count");

        if (memN == null || sumN == null || (delay == null && count == null)) {
            sendResponseSync(ctx, req, HttpResponseStatus.BAD_REQUEST,
                    "ERR: usage: /mixed?mem=<int>&sum=<long>&[count=<n>|delay=<sec>]\n");
            return;
        }

        // 1) mem stall — sync, EL 점유. 객체 할당 + 포인터 체이싱.
        long memStart = System.nanoTime();
        int memSink = MemWorkload.memChase(memN.intValue());
        long memMs = (System.nanoTime() - memStart) / 1_000_000;

        // 2) CPU work — sync, EL 점유.
        long sumStart = System.nanoTime();
        long sumResult = SumWorkload.sumTo(sumN);
        long sumMs = (System.nanoTime() - sumStart) / 1_000_000;

        final boolean keepAlive = HttpUtil.isKeepAlive(req);

        // 3a) count 모드: posts/1..N 순차 호출. 마지막 응답 후 client 회신.
        if (count != null) {
            int n = count.intValue();
            if (n <= 0 || n > 100) {
                sendResponseSync(ctx, req, HttpResponseStatus.BAD_REQUEST,
                        "ERR: count must be 1..100\n");
                return;
            }
            mixedFetchOneByOne(ctx, n, 1, 0, 0, startNanos, keepAlive,
                    memMs, sumMs, memSink, sumResult, memN, sumN);
            return;
        }

        // 3b) delay 모드 (기존): httpbin/delay 한 번. backward compat.
        final URI uri = URI.create("https://httpbin.org/delay/" + delay);
        final long fetchStart = System.nanoTime();
        final Duration timeout = Duration.ofSeconds(delay + 5);

        // EL 점유 단계 마무리 시점 — fetch 콜백에서 본문 만들 때 참조.
        final long memMsFinal = memMs;
        final long sumMsFinal = sumMs;
        final int memSinkFinal = memSink;
        final long sumResultFinal = sumResult;

        FetchWorkload.fetchAsync(ctx.channel().eventLoop(), uri, timeout)
                .addListener((FutureListener<FetchWorkload.Result>) f -> {
                    if (!ctx.channel().isActive()) return;

                    long fetchMs = (System.nanoTime() - fetchStart) / 1_000_000;
                    long totalMs = (System.nanoTime() - startNanos) / 1_000_000;
                    String thread = Thread.currentThread().getName();
                    String argsTag = memN + "/" + sumN + "/" + delay;

                    String body;
                    HttpResponseStatus status;
                    if (f.isSuccess()) {
                        FetchWorkload.Result r = f.getNow();
                        // 본문에 단계별 시간 분할을 노출 — EL 점유(mem+sum) vs 비점유(fetch) 가시화.
                        body = "mixed " + argsTag + " → "
                                + "mem=" + memMsFinal + "ms(sink=" + memSinkFinal + ") "
                                + "sum=" + sumMsFinal + "ms(=" + sumResultFinal + ") "
                                + "fetch=" + fetchMs + "ms(status=" + r.status() + ")"
                                + " (" + totalMs + "ms on " + thread + ")\n";
                        status = HttpResponseStatus.OK;
                    } else {
                        Throwable cause = f.cause();
                        body = "mixed " + argsTag + " → "
                                + "mem=" + memMsFinal + "ms sum=" + sumMsFinal + "ms "
                                + "fetch=ERR " + cause.getClass().getSimpleName()
                                + ": " + cause.getMessage()
                                + " (" + totalMs + "ms on " + thread + ")\n";
                        status = HttpResponseStatus.BAD_GATEWAY;
                    }
                    writeResponse(ctx, keepAlive, status, body);
                });
    }

    /**
     * /mixed?count=N — mem+sum 끝난 후 jsonplaceholder posts/1..N 순차 호출.
     * 마지막 응답 후 client 회신. fetch 부분이 EL 비점유라 동안 다른 요청 처리 가능.
     */
    private void mixedFetchOneByOne(ChannelHandlerContext ctx,
                                    int total, int current,
                                    int okCount, int failCount,
                                    long startNanos, boolean keepAlive,
                                    long memMs, long sumMs, int memSink, long sumResult,
                                    long memN, long sumN) {
        if (current > total) {
            if (!ctx.channel().isActive()) return;
            long totalMs = (System.nanoTime() - startNanos) / 1_000_000;
            String thread = Thread.currentThread().getName();
            String argsTag = memN + "/" + sumN + "/count=" + total;
            String body = "mixed " + argsTag + " → "
                    + "mem=" + memMs + "ms(sink=" + memSink + ") "
                    + "sum=" + sumMs + "ms(=" + sumResult + ") "
                    + "fetch ok=" + okCount + " fail=" + failCount
                    + " (" + totalMs + "ms on " + thread + ")\n";
            HttpResponseStatus status = (failCount == 0)
                    ? HttpResponseStatus.OK
                    : HttpResponseStatus.BAD_GATEWAY;
            writeResponse(ctx, keepAlive, status, body);
            return;
        }
        URI uri = URI.create("https://jsonplaceholder.typicode.com/posts/" + current);
        Duration timeout = Duration.ofSeconds(15);
        FetchWorkload.fetchAsync(ctx.channel().eventLoop(), uri, timeout)
                .addListener((FutureListener<FetchWorkload.Result>) f -> {
                    int newOk = okCount;
                    int newFail = failCount;
                    if (f.isSuccess() && f.getNow().status() == 200) newOk++;
                    else newFail++;
                    mixedFetchOneByOne(ctx, total, current + 1, newOk, newFail,
                            startNanos, keepAlive, memMs, sumMs, memSink, sumResult, memN, sumN);
                });
    }

    private static String format(String cmd, long arg, String result, long startNanos) {
        long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000;
        String thread = Thread.currentThread().getName();
        return cmd + " " + arg + " → " + result
                + " (" + elapsedMs + "ms on " + thread + ")\n";
    }

    private static Long parseLongParam(Map<String, List<String>> params, String key) {
        List<String> values = params.get(key);
        if (values == null || values.isEmpty()) return null;
        try {
            return Long.parseLong(values.get(0));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static void sendResponseSync(ChannelHandlerContext ctx,
                                         FullHttpRequest req,
                                         HttpResponseStatus status,
                                         String body) {
        writeResponse(ctx, HttpUtil.isKeepAlive(req), status, body);
    }

    private static void writeResponse(ChannelHandlerContext ctx,
                                      boolean keepAlive,
                                      HttpResponseStatus status,
                                      String body) {
        ByteBuf content = Unpooled.copiedBuffer(body, CharsetUtil.UTF_8);
        FullHttpResponse res = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, content);
        res.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
        HttpUtil.setContentLength(res, content.readableBytes());

        HttpUtil.setKeepAlive(res, keepAlive);
        ChannelFuture f = ctx.writeAndFlush(res);
        if (!keepAlive) {
            f.addListener(ChannelFutureListener.CLOSE);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("handler error on {}", ctx.channel(), cause);
        ctx.close();
    }
}
