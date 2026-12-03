package dev.rpc.demo;

import dev.rpc.core.ClientInterceptor;
import dev.rpc.core.Endpoint;
import dev.rpc.core.Idempotent;
import dev.rpc.core.LoadBalancer;
import dev.rpc.core.RpcClient;
import dev.rpc.core.RpcException;
import dev.rpc.core.RpcServer;
import dev.rpc.resilience.RetryInterceptor;
import dev.rpc.transport.NioTransport;
import dev.rpc.transport.ReconnectingConnection;
import dev.trafficcontrol.circuitbreaker.CircuitBreakerConfig;
import dev.trafficcontrol.circuitbreaker.CircuitBreakers;
import dev.trafficcontrol.retry.FullJitterBackoff;
import dev.trafficcontrol.retry.RetryConfig;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Three bank servers on localhost, one of them slow, and a client that copes with it. */
public final class Demo {

    record Balance(String account, long cents, String servedBy) { }

    interface Bank {
        @Idempotent
        Balance balance(String account);

        /** Fails on the server the first time it's called. */
        @Idempotent
        Balance flakyBalance(String account);

        CompletableFuture<String> statement(String account);
    }

    static final class BankServer implements Bank {

        // Shared by the three servers: whichever gets the first flaky call fails it.
        private static final AtomicInteger FLAKY_CALLS = new AtomicInteger();
        private static final CountDownLatch STATEMENT_STARTED = new CountDownLatch(1);
        private static final CountDownLatch STATEMENT_STOPPED = new CountDownLatch(1);

        private final String name;
        private final long delayMillis;

        BankServer(String name, long delayMillis) {
            this.name = name;
            this.delayMillis = delayMillis;
        }

        @Override
        public Balance balance(String account) {
            sleep(delayMillis);
            return new Balance(account, 12_50, name);
        }

        @Override
        public Balance flakyBalance(String account) {
            if (FLAKY_CALLS.incrementAndGet() == 1) {
                throw new AssertionError(name + " has a bug"); // an Error is answered as INTERNAL, which is retryable
            }
            return new Balance(account, 12_50, name);
        }

        @Override
        public CompletableFuture<String> statement(String account) {
            STATEMENT_STARTED.countDown();
            var statement = new CompletableFuture<String>();
            statement.whenComplete((s, e) -> STATEMENT_STOPPED.countDown());
            return statement;
        }

        private static void sleep(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                throw new IllegalStateException("gave up: the caller's deadline passed", e);
            }
        }
    }

    // Step 3 makes a server fail on purpose, which the server logs with a stack trace. Held so it isn't collected.
    private static final Logger RPC_LOG = Logger.getLogger("dev.rpc");

    private Demo() {
    }

    public static void main(String[] args) throws Exception {
        RPC_LOG.setLevel(Level.SEVERE);
        try (var transport = new NioTransport();
                RpcServer a = server(transport, "a", 0);
                RpcServer b = server(transport, "b", 0);
                RpcServer slow = server(transport, "slow", 1_000);
                var retries = new RetryInterceptor(RetryConfig.builder()
                        .maxAttempts(3)
                        .backoffStrategy(new FullJitterBackoff(Duration.ofMillis(20), Duration.ofMillis(200)))
                        .build());
                RpcClient client = RpcClient
                        .builder(transport, List.<SocketAddress>of(a.localAddress(), b.localAddress(),
                                slow.localAddress()))
                        .balancer(LoadBalancer.roundRobin())
                        .breakers(() -> CircuitBreakers.of(CircuitBreakerConfig.builder()
                                .slidingWindowSize(4)
                                .minimumNumberOfCalls(2)
                                .waitDurationInOpenState(Duration.ofSeconds(30))
                                .build()))
                        .intercept(retries)
                        .intercept(logAttempts())
                        .connect()) {
            awaitConnected(client);
            Bank bank = client.stub(Bank.class, Duration.ofMillis(200));

            System.out.println("1. Nine calls over three servers; calls to the slow one miss their 200 ms deadline");
            for (int i = 0; i < 9; i++) {
                try {
                    System.out.println("   served by " + bank.balance("alice").servedBy());
                } catch (RpcException e) {
                    System.out.println("   " + e.status());
                }
            }

            System.out.println("2. Two misses opened the slow server's breaker, so it was skipped after that");
            for (Endpoint e : client.endpoints()) {
                System.out.println("   " + e);
            }

            System.out.println("3. A call that fails once on the server and is retried on another");
            System.out.println("   served by " + bank.flakyBalance("bob").servedBy());

            System.out.println("4. A cancelled call stops on the server too");
            CompletableFuture<String> statement = client.stub(Bank.class).statement("carol");
            BankServer.STATEMENT_STARTED.await();
            statement.cancel(true);
            boolean stopped = BankServer.STATEMENT_STOPPED.await(5, TimeUnit.SECONDS);
            System.out.println("   server stopped: " + stopped);
        }
    }

    /** Below the retries, so it sees every attempt. */
    private static ClientInterceptor logAttempts() {
        return (call, args, next) -> next.proceed(call, args).whenComplete((result, e) -> {
            if (e != null && call.method().getName().equals("flakyBalance")) {
                System.out.println("   attempt failed: " + (e.getCause() == null ? e : e.getCause()).getMessage());
            }
        });
    }

    private static RpcServer server(NioTransport transport, String name, long delayMillis) {
        return RpcServer.builder(transport)
                .register(Bank.class, new BankServer(name, delayMillis))
                .bind(new InetSocketAddress("127.0.0.1", 0));
    }

    private static void awaitConnected(RpcClient client) throws InterruptedException {
        var waiting = new ArrayList<>(client.endpoints());
        long start = System.nanoTime();
        while (!waiting.isEmpty()) {
            waiting.removeIf(e -> e.toString().contains(ReconnectingConnection.State.CONNECTED.name()));
            if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(10)) {
                throw new IllegalStateException("not connected: " + waiting);
            }
            Thread.sleep(5);
        }
    }
}
