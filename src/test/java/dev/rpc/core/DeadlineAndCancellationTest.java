package dev.rpc.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.rpc.protocol.Frame;
import dev.rpc.protocol.Request;
import dev.rpc.protocol.Response;
import dev.rpc.protocol.Status;
import dev.rpc.serialization.RecordSerializer;
import dev.rpc.transport.Connection;
import dev.rpc.transport.ConnectionHandler;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class DeadlineAndCancellationTest extends RpcTestSupport {

    private static final Duration SHORT = Duration.ofMillis(150);

    @Test
    void withoutATimeoutASlowCallSucceeds() throws Exception {
        Work work = connect(serve(Work.class, in -> {
            assertNull(RpcContext.deadline());
            Thread.sleep(300);
            return in;
        })).stub(Work.class);

        assertEquals("slow", work.run("slow"));
    }

    @Test
    void theDeadlineFailsTheCallAndInterruptsTheServer() throws Exception {
        var blocker = new Blocker();
        Work work = connect(serve(Work.class, in -> {
            blocker.block();
            return in;
        })).stub(Work.class, SHORT);

        long start = System.nanoTime();
        RpcException e = assertThrows(RpcException.class, () -> work.run(""));
        assertEquals(Status.DEADLINE_EXCEEDED, e.status());
        assertTrue(System.nanoTime() - start >= SHORT.toNanos(), "failed before the deadline");
        await(blocker.interrupted);
    }

    @Test
    void theServerEnforcesTheDeadlineByItselfAndRepliesOnce() throws Exception {
        var blocker = new Blocker();
        RpcServer server = serve(Work.class, in -> {
            if (in.equals("block")) {
                blocker.block();
            }
            return in;
        });
        BlockingQueue<Frame> frames = new LinkedBlockingQueue<>();
        Connection raw = get(transport().connect(server.localAddress(), new ConnectionHandler() {
            @Override
            public void onFrame(Connection connection, Frame frame) {
                frames.add(frame);
            }

            @Override
            public void onClosed(Connection connection, Throwable cause) {
                // closed at the end of the test
            }
        }));
        MethodDescriptor run = ServiceDescriptor.of(Work.class).methods().iterator().next();
        var serializer = new RecordSerializer();

        // This client never sends a CANCEL.
        raw.write(new Request(1, run.id(), SHORT.toNanos(), Map.of(),
                serializer.serialize(run.parameterTypes(), new Object[] {"block"})));
        Response late = (Response) frames.poll(10, TimeUnit.SECONDS);
        assertEquals(Status.DEADLINE_EXCEEDED, late.status());
        await(blocker.interrupted);

        raw.write(new Request(2, run.id(), 0, Map.of(),
                serializer.serialize(run.parameterTypes(), new Object[] {"next"})));
        assertEquals(2, ((Response) frames.poll(10, TimeUnit.SECONDS)).requestId());
        assertNull(frames.poll(50, TimeUnit.MILLISECONDS));
    }

    @Test
    void aNestedCallInheritsWhatIsLeftOfTheDeadline() throws Exception {
        Work inner = connect(serve(Work.class,
                in -> "" + RpcContext.deadline().remainingNanos())).stub(Work.class);
        Work outer = connect(serve(Work.class, in -> {
            long mine = RpcContext.deadline().remainingNanos();
            return mine + ">" + inner.run("");
        })).stub(Work.class, Duration.ofSeconds(5));

        String[] left = outer.run("").split(">");
        long outerLeft = Long.parseLong(left[0]);
        long innerLeft = Long.parseLong(left[1]);
        assertTrue(innerLeft > 0 && innerLeft <= Duration.ofSeconds(5).toNanos(), innerLeft + " ns left");
        // Both run in this JVM, but the inner one restarts its clock on arrival, so allow the time on the wire.
        assertTrue(innerLeft <= outerLeft + Duration.ofMillis(500).toNanos(), outerLeft + " then " + innerLeft);
    }

    @Test
    void aNestedCallEndsWhenTheOuterDeadlinePasses() throws Exception {
        var blocker = new Blocker();
        Work inner = connect(serve(Work.class, in -> {
            blocker.block();
            return in;
        })).stub(Work.class); // no timeout of its own
        Work outer = connect(serve(Work.class, inner::run)).stub(Work.class, SHORT);

        assertEquals(Status.DEADLINE_EXCEEDED, assertThrows(RpcException.class, () -> outer.run("")).status());
        await(blocker.interrupted);
    }

    @Test
    void cancellingACallInterruptsTheMethodAndFreesItsSlot() throws Exception {
        var blocker = new Blocker();
        AsyncWork work = connect(serve(AsyncWork.class, in -> {
            if (in.equals("block")) {
                blocker.block();
            }
            return CompletableFuture.completedFuture(in);
        }, b -> b.maxConcurrentCallsPerConnection(1))).stub(AsyncWork.class);

        CompletableFuture<String> call = work.run("block");
        await(blocker.started);
        assertTrue(call.cancel(true));
        await(blocker.interrupted);
        awaitSlot(work);
    }

    @Test
    void cancellingACallCancelsTheServersFuture() throws Exception {
        var started = new CompletableFuture<CompletableFuture<String>>();
        AsyncWork work = connect(serve(AsyncWork.class, in -> {
            var future = new CompletableFuture<String>();
            started.complete(future);
            return future;
        })).stub(AsyncWork.class);

        CompletableFuture<String> call = work.run("");
        CompletableFuture<String> onServer = get(started);
        call.cancel(true);
        await("the server's future to be cancelled", onServer::isCancelled);
    }

    @Test
    void interruptingABlockedCallerCancelsTheCall() throws Exception {
        var blocker = new Blocker();
        Work work = connect(serve(Work.class, in -> {
            blocker.block();
            return in;
        })).stub(Work.class);
        var failure = new CompletableFuture<Throwable>();
        Thread caller = Thread.ofVirtual().start(() -> {
            try {
                work.run("");
                failure.complete(null);
            } catch (Throwable t) {
                failure.complete(t);
            }
        });

        await(blocker.started);
        caller.interrupt();
        assertEquals(Status.CANCELLED, assertInstanceOf(RpcException.class, get(failure)).status());
        await(blocker.interrupted);
    }

    @Test
    void cancelsRacingResponsesLeakNothing() throws Exception {
        RpcClient client = connect(serve(AsyncWork.class, CompletableFuture::completedFuture,
                b -> b.maxConcurrentCallsPerConnection(1)));
        AsyncWork work = client.stub(AsyncWork.class);

        int cancelled = 0;
        for (int i = 0; i < 1_000; i++) {
            CompletableFuture<String> call = work.run("x");
            long spinUntil = System.nanoTime() + ThreadLocalRandom.current().nextInt(200_000);
            while (System.nanoTime() < spinUntil) {
                Thread.onSpinWait();
            }
            if (call.cancel(true)) {
                cancelled++;
            }
        }
        assertTrue(cancelled > 0, "no cancel ever won the race");
        await("the call table to empty", () -> client.endpoints().get(0).outstandingCalls() == 0);
        awaitSlot(work); // one leaked slot would refuse this forever
    }

    // The slot is released just after the method ends, so the first tries may still be refused.
    private static void awaitSlot(AsyncWork work) throws Exception {
        await("a free slot", () -> {
            try {
                return get(work.run("free")).equals("free");
            } catch (Exception e) {
                if (e.getCause() instanceof RpcException r && r.status().equals(Status.OVERLOADED)) {
                    return false;
                }
                throw new AssertionError(e);
            }
        });
    }
}
