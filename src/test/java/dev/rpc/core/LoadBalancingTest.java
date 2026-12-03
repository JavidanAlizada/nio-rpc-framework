package dev.rpc.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.rpc.transport.ConnectionClosedException;
import dev.trafficcontrol.circuitbreaker.CallNotPermittedException;
import dev.trafficcontrol.circuitbreaker.CircuitBreaker;
import dev.trafficcontrol.circuitbreaker.CircuitBreakerConfig;
import dev.trafficcontrol.circuitbreaker.CircuitBreakerMetrics;
import dev.trafficcontrol.circuitbreaker.CircuitBreakers;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class LoadBalancingTest extends RpcTestSupport {

    private RpcServer counting(AtomicInteger calls) {
        return serve(Work.class, in -> {
            calls.incrementAndGet();
            return in;
        });
    }

    @Test
    void roundRobinSpreadsCallsEvenly() throws Exception {
        var counts = List.of(new AtomicInteger(), new AtomicInteger(), new AtomicInteger());
        Work work = connect(b -> b.balancer(LoadBalancer.roundRobin()),
                counts.stream().map(this::counting).toArray(RpcServer[]::new)).stub(Work.class);

        for (int i = 0; i < 300; i++) {
            work.run("");
        }
        assertEquals(List.of(100, 100, 100), counts.stream().map(AtomicInteger::get).toList());
    }

    @Test
    void powerOfTwoChoicesAvoidsABusyEndpoint() throws Exception {
        var busy = new AtomicBoolean(true);
        var release = new CountDownLatch(1);
        var onBusy = new AtomicInteger();
        var stuck = new AtomicInteger();
        // Whichever server takes the first calls holds them; the others answer at once.
        AsyncWork slow = in -> {
            onBusy.incrementAndGet();
            if (busy.get()) {
                stuck.incrementAndGet();
                await(release);
            }
            return CompletableFuture.completedFuture(in);
        };
        AsyncWork fast = CompletableFuture::completedFuture;
        RpcServer slowServer = serve(AsyncWork.class, slow);
        RpcClient client = connect(slowServer, serve(AsyncWork.class, fast), serve(AsyncWork.class, fast));
        AsyncWork work = client.stub(AsyncWork.class);

        // Idle endpoints tie, so the slow one is picked sooner or later.
        await("the slow endpoint to hold a call", () -> {
            try {
                work.run("");
                return stuck.get() > 0;
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        });
        await("the fast endpoints to go idle", () -> client.endpoints().stream()
                .filter(e -> !e.address().equals(slowServer.localAddress()))
                .allMatch(e -> e.outstandingCalls() == 0));
        int before = onBusy.get();
        for (int i = 0; i < 200; i++) {
            get(work.run(""));
        }
        // Sequential calls leave the fast endpoints idle, so the loaded one can never win a comparison.
        assertEquals(before, onBusy.get());
        release.countDown();
    }

    @Test
    void aStoppedEndpointGetsNoCallsWhileAnotherIsUp() throws Exception {
        var counts = List.of(new AtomicInteger(), new AtomicInteger());
        RpcServer stopped = counting(counts.get(0));
        RpcClient client = connect(stopped, counting(counts.get(1)));
        Work work = client.stub(Work.class);
        for (int i = 0; i < 20; i++) {
            work.run("");
        }

        stopped.close();
        await("the drop", () -> client.endpoints().get(0).connection().current() == null);
        int before = counts.get(1).get();
        for (int i = 0; i < 100; i++) {
            work.run("");
        }
        assertEquals(before + 100, counts.get(1).get());
    }

    @Test
    void withEveryEndpointDownCallsAreNeverSent() throws Exception {
        RpcServer server = serve(Work.class, in -> in);
        RpcClient client = connect(server);
        Work work = client.stub(Work.class);
        work.run("");

        server.close();
        await("the drop", () -> client.endpoints().get(0).connection().current() == null);
        ConnectionClosedException e = assertThrows(ConnectionClosedException.class, () -> work.run(""));
        assertInstanceOf(CallNotSentException.class, e);
    }

    @ParameterizedTest
    @CsvSource({
        // outcome, calls counted, failures counted
        "ok,          1, 0",
        "throws,      1, 0",
        "late,        1, 1",
        "error,       1, 1",
        "lost,        1, 1",
        "cancelled,   0, 0",
    })
    void whatEachOutcomeTellsTheBreaker(String outcome, int total, int failed) throws Exception {
        var breakers = new ArrayList<CircuitBreaker>();
        var running = new CountDownLatch(1);
        RpcServer server = serve(AsyncWork.class, in -> switch (in) {
            case "ok" -> CompletableFuture.completedFuture(in);
            case "throws" -> throw new IllegalStateException("app");
            case "error" -> throw new AssertionError("server bug");
            default -> {
                running.countDown();
                yield new CompletableFuture<>();
            }
        });
        RpcClient client = connect(b -> b.breakers(() -> {
            breakers.add(CircuitBreakers.countBased(10, 50, Duration.ofSeconds(30)));
            return breakers.get(0);
        }), server);
        AsyncWork work = client.stub(AsyncWork.class, outcome.equals("late") ? Duration.ofMillis(100) : null);

        CompletableFuture<String> call = work.run(outcome);
        if (outcome.equals("lost")) {
            await(running);
            server.close();
        } else if (outcome.equals("cancelled")) {
            await(running);
            call.cancel(true);
        }
        if (outcome.equals("ok")) {
            get(call);
        } else if (!outcome.equals("cancelled")) {
            failureOf(call);
        }
        await("the outcome to be recorded", () -> breakers.get(0).metrics().totalCalls() == total);
        CircuitBreakerMetrics metrics = breakers.get(0).metrics();
        assertEquals(failed, metrics.failedCalls());
    }

    @Test
    void aFailingEndpointIsEjectedAndComesBack() throws Exception {
        var broken = new AtomicBoolean(true);
        var onBroken = new AtomicInteger();
        RpcServer bad = serve(Work.class, in -> {
            onBroken.incrementAndGet();
            if (broken.get()) {
                throw new AssertionError("broken");
            }
            return in;
        });
        RpcClient client = connect(b -> b.balancer(LoadBalancer.roundRobin())
                .breakers(() -> breaker(Duration.ofMillis(500))), bad, serve(Work.class, in -> in));
        Work work = client.stub(Work.class);

        int failures = 0;
        while (client.endpoints().get(0).breakerState() == CircuitBreaker.State.CLOSED) {
            try {
                work.run("");
            } catch (RpcException e) {
                failures++;
            }
        }
        assertEquals(4, failures);
        for (int i = 0; i < 20; i++) {
            work.run(""); // ejected: the good endpoint takes everything
        }
        assertEquals(4, onBroken.get());

        broken.set(false);
        await("the endpoint to come back", () -> {
            try {
                work.run("");
            } catch (Exception e) {
                throw new AssertionError(e);
            }
            return client.endpoints().get(0).breakerState() == CircuitBreaker.State.CLOSED;
        });
        assertTrue(onBroken.get() > 4);
    }

    @Test
    void withEveryEndpointEjectedCallsAreNotPermitted() throws Exception {
        RpcServer server = serve(Work.class, in -> {
            throw new AssertionError("broken");
        });
        RpcClient client = connect(b -> b.breakers(() -> breaker(Duration.ofSeconds(30))), server);
        Work work = client.stub(Work.class);
        for (int i = 0; i < 4; i++) {
            assertThrows(RpcException.class, () -> work.run(""));
        }
        assertThrows(CallNotPermittedException.class, () -> work.run(""));
    }

    /** Opens after 4 failed calls out of 4. */
    private static CircuitBreaker breaker(Duration openFor) {
        return CircuitBreakers.of(CircuitBreakerConfig.builder()
                .slidingWindowSize(4)
                .minimumNumberOfCalls(4)
                .failureRateThreshold(100)
                .permittedCallsInHalfOpenState(2)
                .waitDurationInOpenState(openFor)
                .build());
    }

    @Test
    void oneBreakerForTwoEndpointsIsRejected() {
        CircuitBreaker shared = CircuitBreakers.ofDefaults();
        RpcServer a = serve(Work.class, in -> in);
        RpcServer b = serve(Work.class, in -> in);
        assertThrows(IllegalArgumentException.class, () -> RpcClient
                .builder(transport(), List.of(a.localAddress(), b.localAddress())).breakers(() -> shared).connect());
    }
}
