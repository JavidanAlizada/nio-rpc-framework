package dev.rpc.core;

import dev.rpc.transport.NioTransport;
import dev.rpc.transport.ReconnectingConnection;
import dev.rpc.transport.TransportConfig;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;

/** Real servers and clients on localhost, closed in reverse order after each test. */
public abstract class RpcTestSupport {

    protected static final Duration WAIT = Duration.ofSeconds(10);

    /** A blocking service method; tests implement it with a lambda. */
    public interface Work {
        String run(String in) throws Exception;
    }

    /** The same with a future, so a test can hold or cancel the call. The method body may still block. */
    public interface AsyncWork {
        CompletableFuture<String> run(String in) throws Exception;
    }

    private final List<AutoCloseable> resources = new ArrayList<>();

    @AfterEach
    void closeAll() throws Exception {
        for (int i = resources.size() - 1; i >= 0; i--) {
            resources.get(i).close();
        }
    }

    protected final <T extends AutoCloseable> T track(T resource) {
        resources.add(resource);
        return resource;
    }

    protected final NioTransport transport() {
        return track(new NioTransport(TransportConfig.builder()
                .ioThreads(1)
                .reconnectDelays(Duration.ofMillis(20), Duration.ofMillis(200))
                .build()));
    }

    protected final <T> RpcServer serve(Class<T> type, T impl) {
        return serve(type, impl, b -> b);
    }

    protected final <T> RpcServer serve(Class<T> type, T impl, UnaryOperator<RpcServer.Builder> options) {
        return serveAt(new InetSocketAddress("127.0.0.1", 0), type, impl, options);
    }

    protected final <T> RpcServer serveAt(SocketAddress address, Class<T> type, T impl,
            UnaryOperator<RpcServer.Builder> options) {
        return track(options.apply(RpcServer.builder(transport()).register(type, impl)).bind(address));
    }

    protected final RpcClient connect(RpcServer... servers) throws InterruptedException {
        return connect(b -> b, servers);
    }

    /** A client with every endpoint already connected. */
    protected final RpcClient connect(UnaryOperator<RpcClient.Builder> options, RpcServer... servers)
            throws InterruptedException {
        List<SocketAddress> addresses = Arrays.stream(servers).map(RpcServer::localAddress).toList();
        RpcClient client = track(options.apply(RpcClient.builder(transport(), addresses)).connect());
        for (Endpoint e : client.endpoints()) {
            await(e + " to connect", () -> e.connection().state() == ReconnectingConnection.State.CONNECTED);
        }
        return client;
    }

    protected static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long start = System.nanoTime();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - start > WAIT.toNanos()) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(2);
        }
    }

    protected static void await(CountDownLatch latch) throws InterruptedException {
        if (!latch.await(WAIT.toSeconds(), TimeUnit.SECONDS)) {
            throw new AssertionError("timed out waiting for a latch");
        }
    }

    protected static <T> T get(CompletableFuture<T> future) throws Exception {
        return future.get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    /** What future failed with, without the ExecutionException. */
    protected static Throwable failureOf(CompletableFuture<?> future) throws Exception {
        try {
            Object value = get(future);
            throw new AssertionError("expected a failure, got " + value);
        } catch (ExecutionException e) {
            return e.getCause();
        }
    }

    /** A method body that blocks until it's interrupted. */
    protected static final class Blocker {
        public final CountDownLatch started = new CountDownLatch(1);
        public final CountDownLatch interrupted = new CountDownLatch(1);

        public void block() throws InterruptedException {
            started.countDown();
            try {
                Thread.sleep(Duration.ofMinutes(1));
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw e;
            }
        }
    }
}
