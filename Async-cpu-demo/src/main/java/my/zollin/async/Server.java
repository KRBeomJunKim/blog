package my.zollin.async;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Server {

    private static final Logger log = LoggerFactory.getLogger(Server.class);

    private static final int PORT = 8080;

    public static void main(String[] args) throws InterruptedException {
        // -Dworkers=N 으로 워커 수 지정. 미지정 시 Netty 기본값
        int workersArg = Integer.getInteger("workers", 0);

        // boss: accept 전담 (1 스레드면 충분)
        EventLoopGroup bossGroup = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        MultiThreadIoEventLoopGroup workerGroup = (workersArg > 0)
                ? new MultiThreadIoEventLoopGroup(workersArg, NioIoHandler.newFactory())
                : new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory());

        log.info("workers={}", workerGroup.executorCount());

        try {
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ch.pipeline()
                                    .addLast(new HttpServerCodec())
                                    .addLast(new HttpObjectAggregator(64 * 1024))
                                    .addLast(new DemoHandler());
                        }
                    });

            ChannelFuture f = b.bind(PORT).sync();
            log.info("Server started on http://localhost:{}", PORT);
            log.info("Try: curl 'http://localhost:{}/sum?n=5000000000'", PORT);
            log.info("     curl 'http://localhost:{}/mem?n=10000000'", PORT);
            log.info("     curl 'http://localhost:{}/fetch?delay=2'", PORT);
            log.info("     curl 'http://localhost:{}/fetch?id=1'", PORT);
            f.channel().closeFuture().sync();
        } finally {
            workerGroup.shutdownGracefully();
            bossGroup.shutdownGracefully();
        }
    }
}
