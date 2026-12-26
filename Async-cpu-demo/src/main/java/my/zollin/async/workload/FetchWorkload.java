package my.zollin.async.workload;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoop;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.util.CharsetUtil;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.Promise;
import io.netty.util.concurrent.ScheduledFuture;

import javax.net.ssl.SSLException;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 네트워크 I/O-bound 워크로드. 외부 HTTP/HTTPS 엔드포인트를 <b>Netty native</b>로 호출한다.
 * <p>
 * /sum(CPU-bound), /mem(memory-bound)이 EventLoop를 점유해 막는 안티패턴이라면,
 * /fetch는 그 대비축이다. 핵심은 호출자(server 채널)와 <b>같은 {@link EventLoop}를 공유</b>
 * 하는 outbound {@link Bootstrap}을 사용한다는 점:
 * <pre>{@code Bootstrap b = new Bootstrap().group(callerEventLoop) ... }</pre>
 * 이렇게 하면 추가 스레드/selector 없이 한 워커 EL이 server I/O와 client I/O를 모두
 * 처리한다. 응답 콜백도 동일 EL에서 실행되므로 호출 측은 별도 디스패치 없이 곧바로
 * {@code ctx.writeAndFlush}로 응답할 수 있다 — Netty의 "한 채널은 한 EL" 모델의 정석.
 * <p>
 * 단순화 사항(데모 한정):
 * <ul>
 *   <li>커넥션 풀 없음 — 매 요청 connect → 응답 → close.</li>
 *   <li>DNS 해석은 기본 resolver({@code DefaultAddressResolverGroup} → JDK
 *       {@code InetAddress})라 첫 호출 시 EL이 잠깐 블로킹될 수 있음.
 *       끝까지 비차단이려면 {@code DnsAddressResolverGroup}.</li>
 *   <li>HTTPS 인증서 검증은 JVM 기본 트러스트스토어. SNI는 host로 자동 설정.</li>
 * </ul>
 */
public final class FetchWorkload {

    private static final int MAX_BODY_BYTES = 1 * 1024 * 1024;
    private static final int CONNECT_TIMEOUT_MS = 5_000;

    private static volatile SslContext SSL_CTX;

    private FetchWorkload() {}

    public record Result(int status, int bodyLen, String snippet) {}

    public static Future<Result> fetchAsync(EventLoop el, URI uri, Duration timeout) {
        Promise<Result> promise = el.newPromise();

        final boolean https = "https".equalsIgnoreCase(uri.getScheme());
        final String host = uri.getHost();
        if (host == null) {
            promise.setFailure(new IllegalArgumentException("uri has no host: " + uri));
            return promise;
        }
        final int port = uri.getPort() != -1 ? uri.getPort() : (https ? 443 : 80);

        String rawPath = (uri.getRawPath() == null || uri.getRawPath().isEmpty()) ? "/" : uri.getRawPath();
        if (uri.getRawQuery() != null) rawPath += "?" + uri.getRawQuery();
        final String httpPath = rawPath;

        // 전체 timeout(connect+transfer 합산)을 EL 타이머로 건다.
        ScheduledFuture<?> timeoutFuture = el.schedule(
                () -> promise.tryFailure(new TimeoutException("fetch timeout after " + timeout)),
                timeout.toMillis(),
                TimeUnit.MILLISECONDS);
        promise.addListener(f -> timeoutFuture.cancel(false));

        Bootstrap b = new Bootstrap()
                .group(el) // ★ 호출자(server 채널)와 동일 EventLoop 공유. 추가 스레드 0개.
                .channel(NioSocketChannel.class)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, CONNECT_TIMEOUT_MS)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        if (https) {
                            p.addLast(sslContext().newHandler(ch.alloc(), host, port));
                        }
                        p.addLast(new HttpClientCodec());
                        p.addLast(new HttpObjectAggregator(MAX_BODY_BYTES));
                        p.addLast(new ResponseHandler(promise));
                    }
                });

        b.connect(host, port).addListener((ChannelFutureListener) cf -> {
            if (!cf.isSuccess()) {
                promise.tryFailure(cf.cause());
                return;
            }
            HttpRequest req = new DefaultFullHttpRequest(
                    HttpVersion.HTTP_1_1, HttpMethod.GET, httpPath);
            req.headers().set(HttpHeaderNames.HOST, host);
            req.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
            req.headers().set(HttpHeaderNames.USER_AGENT, "async-cpu-demo");
            req.headers().set(HttpHeaderNames.ACCEPT, "*/*");
            cf.channel().writeAndFlush(req).addListener((ChannelFutureListener) wf -> {
                if (!wf.isSuccess()) promise.tryFailure(wf.cause());
            });
        });

        return promise;
    }

    private static SslContext sslContext() {
        SslContext c = SSL_CTX;
        if (c != null) return c;
        try {
            c = SslContextBuilder.forClient().build();
        } catch (SSLException e) {
            throw new IllegalStateException("SSL init failed", e);
        }
        SSL_CTX = c;
        return c;
    }

    private static final class ResponseHandler extends SimpleChannelInboundHandler<FullHttpResponse> {
        private final Promise<Result> promise;

        ResponseHandler(Promise<Result> promise) {
            this.promise = promise;
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, FullHttpResponse res) {
            String body = res.content().toString(CharsetUtil.UTF_8);
            String snippet = body.length() > 80 ? body.substring(0, 80) + "..." : body;
            snippet = snippet.replace('\n', ' ').replace('\r', ' ');
            promise.trySuccess(new Result(res.status().code(), body.length(), snippet));
            ctx.close();
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            promise.tryFailure(cause);
            ctx.close();
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            promise.tryFailure(new IOException("connection closed before response"));
        }
    }
}
