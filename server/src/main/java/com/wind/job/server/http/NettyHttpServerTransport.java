package com.wind.job.server.http;

import com.wind.job.core.protocol.WindTransportAuthenticator;
import com.wind.job.core.protocol.enums.ProtocolErrorCode;
import com.wind.job.server.ServerOptions;
import com.wind.job.server.clock.WindAuthoritativeClock;
import com.wind.job.server.observability.ServerMetrics;
import com.wind.job.server.service.Scheduler;
import com.wind.job.server.service.WindJobLongPollBroker;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.ChannelPromise;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.SocketProtocolFamily;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpDecoderConfig;
import io.netty.handler.codec.http.HttpMessage;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;
import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.channels.spi.SelectorProvider;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * 单副本 HTTP 宿主。EventLoop 只处理网络事件，业务和鉴权在受限虚拟线程中执行。
 * 长轮询登记后立即释放请求许可，直到异步写回或断连才结束本次交换。
 */
@NullMarked
public final class NettyHttpServerTransport implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(NettyHttpServerTransport.class);
    private static final int MAX_BODY_BYTES = 1024 * 1024;
    private static final int MAX_REQUEST_LINE = 16 * 1024;
    private static final int DRAIN_SECONDS = 5;

    private final @Nullable String requestedHost;
    private final int requestedPort;
    private final int maxRequests;
    private final long idleSeconds;
    private final WindJobLongPollBroker broker;
    private final ServerMetrics metrics;
    private final HttpJson json;
    private final HttpEndpoints endpoints;
    private final Semaphore slots;
    private final Set<ChannelPromise> pending = ConcurrentHashMap.newKeySet();
    private final ExecutorService requests = Executors.newVirtualThreadPerTaskExecutor();
    private final EventLoopGroup acceptors = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
    private final EventLoopGroup workers = new MultiThreadIoEventLoopGroup(Runtime.getRuntime().availableProcessors(),
            NioIoHandler.newFactory());

    private @Nullable Channel listener;
    private volatile boolean closed;

    /**
     * 将同一副本的协议、数据源和轮询队列绑定到 HTTP 宿主，数据源仍由调用方持有。
     *
     * @param options 监听端口和最长轮询时间
     * @param scheduler 当前副本的用例及等待队列
     * @param mapper 调度协议编解码器
     * @param authenticator Worker 和管理接口共用的鉴权扩展
     * @param dataSource 健康探测使用的调度库
     * @param maxRequests 并发处理请求数，按连接池容量设定
     * @param allowedOrigin 管理接口允许的浏览器来源，未配置时不开放跨域
     */
    public NettyHttpServerTransport(ServerOptions options, Scheduler scheduler, JsonMapper mapper,
                                    WindTransportAuthenticator authenticator, DataSource dataSource,
                                    int maxRequests, @Nullable String allowedOrigin) {
        this(options, scheduler, mapper, authenticator, dataSource, maxRequests, allowedOrigin, java.time.Instant::now);
    }

    public NettyHttpServerTransport(ServerOptions options, Scheduler scheduler, JsonMapper mapper,
                                    WindTransportAuthenticator authenticator, DataSource dataSource,
                                    int maxRequests, @Nullable String allowedOrigin,
                                    WindAuthoritativeClock clock) {
        this.requestedHost = options.host();
        this.requestedPort = options.port();
        this.maxRequests = maxRequests;
        this.idleSeconds = Math.max(60, options.settings().maxPollWait().toSeconds() + DRAIN_SECONDS);
        this.broker = scheduler.broker();
        this.metrics = scheduler.metrics();
        this.json = new HttpJson(mapper);
        this.slots = new Semaphore(maxRequests);
        this.endpoints = new HttpEndpoints(options, scheduler, json, authenticator,
                options.metricsAuthenticator(authenticator), dataSource, allowedOrigin,
                () -> Math.max(0, this.maxRequests - this.slots.availablePermits()), clock);
    }

    public synchronized void start() throws IOException {
        if (closed || listener != null) {
            throw new IllegalStateException("传输宿主只能启动一次");
        }
        ServerBootstrap bootstrap = new ServerBootstrap().group(acceptors, workers)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        // 每条连接依次处理请求，等待异步响应时仍能及时感知对端断开。
                        channel.pipeline().addLast(new IdleStateHandler(0, 0, idleSeconds, TimeUnit.SECONDS),
                                new HttpServerCodec(new HttpDecoderConfig().setMaxInitialLineLength(MAX_REQUEST_LINE), 1),
                                new RequestAggregator(), new RequestHandler());
                    }
                });
        String bindHost = resolveBindHost();
        ChannelFuture binding;
        if (bindHost != null) {
            InetAddress address = InetAddress.getByName(bindHost);
            SocketProtocolFamily family = address instanceof Inet4Address
                    ? SocketProtocolFamily.INET
                    : SocketProtocolFamily.INET6;
            boolean reuseAddress = requestedPort != 0 && !address.isLoopbackAddress();
            binding = bootstrap.channelFactory(() -> new NioServerSocketChannel(SelectorProvider.provider(), family))
                    .option(ChannelOption.SO_REUSEADDR, reuseAddress)
                    .bind(new InetSocketAddress(address, requestedPort))
                    .awaitUninterruptibly();
        } else {
            binding = bootstrap.channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_REUSEADDR, true)
                    .bind(requestedPort)
                    .awaitUninterruptibly();
        }
        if (!binding.isSuccess()) {
            throw new IOException("无法绑定 HTTP 端口 " + requestedPort, binding.cause());
        }
        listener = binding.channel();
    }

    private @Nullable String resolveBindHost() {
        if (requestedHost != null) {
            return requestedHost;
        }
        return requestedPort == 0 ? "127.0.0.1" : null;
    }

    public synchronized int getPort() {
        if (listener == null) {
            throw new IllegalStateException("传输宿主尚未启动");
        }
        return ((InetSocketAddress) listener.localAddress()).getPort();
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (listener != null) {
            listener.close().awaitUninterruptibly();
        }
        broker.close();
        requests.close();
        // Future 完成只表示已产生结果。网络写入完成前关闭 EventLoop 会丢失滚动停机的空响应。
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DRAIN_SECONDS);
        for (ChannelPromise reply : pending) {
            if (!reply.awaitUninterruptibly(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                LOG.warn("HTTP 写回排空超时，剩余请求数 {}", pending.size());
                break;
            }
        }
        acceptors.shutdownGracefully(0, DRAIN_SECONDS, TimeUnit.SECONDS);
        workers.shutdownGracefully(0, DRAIN_SECONDS, TimeUnit.SECONDS).awaitUninterruptibly();
        acceptors.terminationFuture().awaitUninterruptibly();
    }

    /**
     * 将定长、分块及带 Expect 的超限请求统一映射成协议错误，避免默认聚合器返回空的 413。
     */
    private final class RequestAggregator extends HttpObjectAggregator {

        private RequestAggregator() {
            super(MAX_BODY_BYTES);
        }

        @Override
        protected @Nullable Object newContinueResponse(HttpMessage start, int maxContentLength, ChannelPipeline pipeline) {
            if (isContentLengthInvalid(start, maxContentLength)) {
                return null;
            }
            return super.newContinueResponse(start, maxContentLength, pipeline);
        }

        @Override
        protected void handleOversizedMessage(ChannelHandlerContext ctx, HttpMessage oversized) {
            HttpRequest request = (HttpRequest) oversized;
            metrics.recordHttpRejected(ServerMetrics.RejectReason.PAYLOAD_TOO_LARGE);
            FullHttpResponse response = json.error(ProtocolErrorCode.PAYLOAD_TOO_LARGE, "请求体超过 1 MiB");
            endpoints.applyCors(request, response);
            boolean keepAlive = HttpUtil.isKeepAlive(request) && !HttpUtil.is100ContinueExpected(request);
            HttpEndpoints.send(ctx.newPromise(), response, keepAlive);
        }
    }

    /**
     * 申请短事务许可后才转交请求缓冲区。拒绝和关闭路径均不得在 EventLoop 上等待许可。
     */
    private final class RequestHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) {
            ChannelPromise reply = ctx.newPromise();
            if (closed || !slots.tryAcquire()) {
                reject(request, reply);
                return;
            }
            pending.add(reply);
            reply.addListener(ignored -> pending.remove(reply));
            request.retain();
            try {
                requests.execute(() -> {
                    try {
                        endpoints.handle(request, reply);
                    } catch (RuntimeException | Error failure) {
                        // 鉴权扩展或编码器异常退出时，没有后续写操作可以完成这个请求。
                        reply.tryFailure(failure);
                        ctx.close();
                        throw failure;
                    } finally {
                        request.release();
                        slots.release();
                    }
                });
            } catch (RejectedExecutionException stopping) {
                request.release();
                slots.release();
                reject(request, reply);
            }
        }

        private void reject(FullHttpRequest request, ChannelPromise reply) {
            FullHttpResponse response;
            if (closed) {
                metrics.recordHttpRejected(ServerMetrics.RejectReason.UNAVAILABLE);
                response = json.error(ProtocolErrorCode.UNAVAILABLE, "服务正在停止");
            } else {
                metrics.recordHttpRejected(ServerMetrics.RejectReason.SERVER_BUSY);
                response = json.error(ProtocolErrorCode.SERVER_BUSY, "请求过多，请稍后重试");
            }
            endpoints.applyCors(request, response);
            HttpEndpoints.send(reply, response, !closed && HttpUtil.isKeepAlive(request));
        }

        @Override
        public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
            if (event instanceof IdleStateEvent) {
                ctx.close();
            } else {
                ctx.fireUserEventTriggered(event);
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            LOG.debug("HTTP 连接终止", cause);
            ctx.close();
        }
    }
}
