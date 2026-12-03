package dev.rpc.resilience;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.rpc.core.CallNotSentException;
import dev.rpc.core.ClientInterceptor;
import dev.rpc.core.Idempotent;
import dev.rpc.core.RemoteException;
import dev.rpc.core.RpcClient;
import dev.rpc.core.RpcException;
import dev.rpc.core.RpcServer;
import dev.rpc.core.RpcTestSupport;
import dev.rpc.protocol.Status;
import dev.rpc.transport.ConnectionClosedException;
import dev.trafficcontrol.circuitbreaker.CircuitBreaker;
import dev.trafficcontrol.circuitbreaker.CircuitBreakers;
import dev.trafficcontrol.retry.FixedDelayBackoff;
import dev.trafficcontrol.retry.RetryConfig;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RetryInterceptorTest extends RpcTestSupport {

    interface Jobs {
        CompletableFuture<String> once(String in);

        @Idempotent
        CompletableFuture<String> again(String in);
    }

    private RetryInterceptor retries(Duration delay, Predicate<Throwable> predicate) {
        return track(new RetryInterceptor(RetryConfig.builder()
                .maxAttempts(3)
                .backoffStrategy(new FixedDelayBackoff(delay))
                .retryPredicate(predicate)
                .build()));
    }

    private RetryInterceptor retries(Duration delay) {
        return retries(delay, e -> true);
    }

    /** Sits below the retries: counts attempts and answers each with whatever failure says. */
    private static ClientInterceptor failing(AtomicInteger attempts, Throwable failure) {
        return (call, args, next) -> {
            attempts.incrementAndGet();
            return CompletableFuture.failedFuture(failure);
        };
    }

    private Jobs jobs(Duration timeout, ClientInterceptor... interceptors) throws Exception {
        RpcServer server = serve(Work.class, in -> in); // never called: the last interceptor answers
        RpcClient client = connect(b -> {
            Arrays.stream(interceptors).forEach(b::intercept);
            return b;
        }, server);
        return client.stub(Jobs.class, timeout);
    }

    private static Throwable failure(String kind) {
        return switch (kind) {
            case "not sent" -> new CallNotSentException("not sent");
            case "lost" -> new ConnectionClosedException("lost");
            case "application" -> new RemoteException("java.lang.IllegalStateException", "no");
            default -> new RpcException(switch (kind) {
                case "overloaded" -> Status.OVERLOADED;
                case "internal" -> Status.INTERNAL;
                case "bad request" -> Status.BAD_REQUEST;
                case "unknown method" -> Status.UNKNOWN_METHOD;
                case "cancelled" -> Status.CANCELLED;
                case "deadline" -> Status.DEADLINE_EXCEEDED;
                default -> throw new IllegalArgumentException(kind);
            }, kind);
        };
    }

    @ParameterizedTest
    @CsvSource({
        // failure, attempts for a plain method, attempts for an @Idempotent one
        "not sent,       3, 3",
        "overloaded,     3, 3",
        "lost,           1, 3",
        "internal,       1, 3",
        "application,    1, 1",
        "bad request,    1, 1",
        "unknown method, 1, 1",
        "cancelled,      1, 1",
        "deadline,       1, 1",
    })
    void whatIsRetried(String kind, int plain, int idempotent) throws Exception {
        var attempts = new AtomicInteger();
        // The same exception every time, which can't be attached to itself as suppressed.
        Throwable failure = failure(kind);
        Jobs jobs = jobs(null, retries(Duration.ofMillis(1)), failing(attempts, failure));

        assertSame(failure, failureOf(jobs.once("")));
        assertEquals(plain, attempts.getAndSet(0));
        assertSame(failure, failureOf(jobs.again("")));
        assertEquals(idempotent, attempts.get());
    }

    @Test
    void aRetryReachesAServerThatRecovered() throws Exception {
        var attempts = new AtomicInteger();
        RpcServer server = serve(Jobs.class, new Jobs() {
            @Override
            public CompletableFuture<String> once(String in) {
                throw new AssertionError("not called");
            }

            @Override
            public CompletableFuture<String> again(String in) {
                if (attempts.incrementAndGet() < 3) {
                    throw new AssertionError("server bug");
                }
                return CompletableFuture.completedFuture("third time");
            }
        });
        Jobs jobs = connect(b -> b.intercept(retries(Duration.ofMillis(1))), server).stub(Jobs.class);

        assertEquals("third time", get(jobs.again("")));
    }

    @Test
    void theLastFailureCarriesTheEarlierOnes() throws Exception {
        var attempts = new AtomicInteger();
        Jobs jobs = jobs(null, retries(Duration.ofMillis(1)), (call, args, next) ->
                CompletableFuture.failedFuture(new CallNotSentException("try " + attempts.incrementAndGet())));

        Throwable e = failureOf(jobs.once(""));
        assertEquals("try 3", e.getMessage());
        assertEquals("[try 1, try 2]",
                Arrays.stream(e.getSuppressed()).map(Throwable::getMessage).toList().toString());
    }

    @Test
    void theDeadlineCutsABackoffShortAndKeepsTheEarlierFailure() throws Exception {
        var attempts = new AtomicInteger();
        Throwable refused = new CallNotSentException("refused");
        Jobs jobs = jobs(Duration.ofMillis(200), retries(Duration.ofSeconds(5)), failing(attempts, refused));

        long start = System.nanoTime();
        RpcException e = assertInstanceOf(RpcException.class, failureOf(jobs.once("")));
        long tookMs = (System.nanoTime() - start) / 1_000_000;
        assertEquals(Status.DEADLINE_EXCEEDED, e.status());
        assertTrue(tookMs < 4_000, "waited out the backoff: " + tookMs + " ms");
        assertEquals(1, attempts.get());
        assertEquals(1, e.getSuppressed().length);
        assertSame(refused, e.getSuppressed()[0]);
    }

    @Test
    void anAttemptInFlightEndsByItsOwnDeadline() throws Exception {
        CircuitBreaker breaker = CircuitBreakers.countBased(100, 100, Duration.ofSeconds(30));
        RpcServer server = serve(Work.class, in -> {
            Thread.sleep(Duration.ofMinutes(1));
            return in;
        });
        Duration timeout = Duration.ofMillis(95);
        Work work = connect(b -> b.breakers(() -> breaker).intercept(retries(Duration.ofMillis(1))), server)
                .stub(Work.class, timeout);

        // Several times, because the retry timer's 10 ms ticks decide how early it would fire.
        for (int i = 1; i <= 8; i++) {
            long start = System.nanoTime();
            RpcException e = assertThrows(RpcException.class, () -> work.run(""));
            assertEquals(Status.DEADLINE_EXCEEDED, e.status());
            assertTrue(System.nanoTime() - start >= timeout.toNanos(), "failed before the deadline");
            assertEquals(i, breaker.metrics().failedCalls(), "the breaker hears of it before the caller");
        }
    }

    @Test
    void cancellingDuringABackoffStopsTheRetries() throws Exception {
        var attempts = new AtomicInteger();
        Jobs jobs = jobs(null, retries(Duration.ofMillis(200)),
                failing(attempts, new CallNotSentException("refused")));

        CompletableFuture<String> call = jobs.once("");
        call.cancel(true);
        Thread.sleep(500); // well past the backoff
        assertEquals(1, attempts.get());
    }

    @Test
    void thePredicateNarrowsTheRulesButNeverWidensThem() throws Exception {
        var attempts = new AtomicInteger();
        Jobs none = jobs(null, retries(Duration.ofMillis(1), e -> false),
                failing(attempts, new CallNotSentException("refused")));
        failureOf(none.once(""));
        assertEquals(1, attempts.getAndSet(0));

        Jobs all = jobs(null, retries(Duration.ofMillis(1), e -> true), failing(attempts, failure("application")));
        failureOf(all.again(""));
        assertEquals(1, attempts.get());
    }

    @Test
    void aThrowingPredicateStopsTheRetries() throws Exception {
        var attempts = new AtomicInteger();
        Throwable refused = new CallNotSentException("refused");
        Jobs jobs = jobs(null, retries(Duration.ofMillis(1), e -> {
            throw new IllegalStateException("bad predicate");
        }), failing(attempts, refused));

        assertSame(refused, failureOf(jobs.once("")));
        assertEquals(1, attempts.get());
        assertEquals("bad predicate", refused.getSuppressed()[0].getMessage());
    }

    @Test
    void callbacksNeverRunOnTheRetryTimer() throws Exception {
        var attempts = new AtomicInteger();
        Jobs jobs = jobs(null, retries(Duration.ofMillis(50)),
                failing(attempts, new CallNotSentException("refused")));

        CompletableFuture<Boolean> virtual = jobs.once("").handle((r, e) -> Thread.currentThread().isVirtual());
        assertTrue(get(virtual), "a slow callback would hold up every other retry");
    }
}
