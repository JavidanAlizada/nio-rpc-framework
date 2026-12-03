package dev.rpc.core;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.rpc.protocol.Frame;
import dev.rpc.protocol.Request;
import dev.rpc.protocol.Response;
import dev.rpc.protocol.Status;
import dev.rpc.transport.Connection;
import dev.rpc.transport.ConnectionClosedException;
import dev.rpc.transport.ConnectionHandler;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class RpcCallTest extends RpcTestSupport {

    enum Side { BUY, SELL }

    record Order(String id, Side side, List<Integer> lots, Map<String, Long> tags, byte[] raw, String note) { }

    interface Orders {
        Order amend(Order order, int lot);

        CompletableFuture<Order> amendAsync(Order order, int lot);

        void drop(String id);
    }

    static final class OrdersImpl implements Orders {
        @Override
        public Order amend(Order o, int lot) {
            var lots = new ArrayList<>(o.lots());
            lots.add(lot);
            return new Order(o.id(), o.side(), lots, o.tags(), o.raw(), o.note());
        }

        @Override
        public CompletableFuture<Order> amendAsync(Order o, int lot) {
            return CompletableFuture.supplyAsync(() -> amend(o, lot));
        }

        @Override
        public void drop(String id) {
            throw new IllegalStateException("no order " + id);
        }
    }

    @Test
    void valuesSurviveTheRoundTripBlockingAndAsync() throws Exception {
        Orders orders = connect(serve(Orders.class, new OrdersImpl())).stub(Orders.class);
        var order = new Order("o-1", Side.SELL, List.of(1, 2), Map.of("k", 7L), new byte[] {1, -1}, null);

        for (Order got : List.of(orders.amend(order, 3), get(orders.amendAsync(order, 3)))) {
            assertEquals("o-1", got.id());
            assertEquals(Side.SELL, got.side());
            assertEquals(List.of(1, 2, 3), got.lots());
            assertEquals(Map.of("k", 7L), got.tags());
            assertArrayEquals(new byte[] {1, -1}, got.raw());
            assertNull(got.note());
        }
    }

    @Test
    void everyCallerGetsItsOwnAnswerOnOneConnection() throws Exception {
        Work work = connect(serve(Work.class, in -> {
            Thread.sleep(ThreadLocalRandom.current().nextInt(6)); // answers come back out of order
            return "re:" + in;
        })).stub(Work.class);

        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var done = new ArrayList<Future<?>>();
            for (int t = 0; t < 64; t++) {
                int caller = t;
                done.add(callers.submit(() -> {
                    for (int i = 0; i < 100; i++) {
                        assertEquals("re:" + caller + "/" + i, work.run(caller + "/" + i));
                    }
                    return null;
                }));
            }
            for (Future<?> f : done) {
                f.get(30, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void aRemoteExceptionKeepsItsTypeAndMessage() throws Exception {
        Orders orders = connect(serve(Orders.class, new OrdersImpl())).stub(Orders.class);

        RemoteException e = assertThrows(RemoteException.class, () -> orders.drop("o-9"));
        assertEquals(IllegalStateException.class.getName(), e.remoteType());
        assertEquals("no order o-9", e.remoteMessage());
        assertEquals(Status.APPLICATION_ERROR, e.status());
    }

    @Test
    void aHugeErrorMessageIsCutAtACharacterBoundary() throws Exception {
        String message = "é😀".repeat(50_000);
        Work work = connect(serve(Work.class, in -> {
            throw new IllegalStateException(message);
        })).stub(Work.class);

        String got = assertThrows(RemoteException.class, () -> work.run("")).remoteMessage();
        int bytes = got.getBytes(StandardCharsets.UTF_8).length;
        assertTrue(bytes <= 65_535 && bytes > 65_000, bytes + " bytes");
        assertTrue(got.endsWith("…"));
        assertTrue(message.startsWith(got.substring(0, got.length() - 1)));
    }

    @Test
    void aMethodTheServerDoesNotHaveIsUnknown() throws Exception {
        Orders orders = connect(serve(Work.class, in -> in)).stub(Orders.class);

        RpcException e = assertThrows(RpcException.class, () -> orders.drop("x"));
        assertEquals(Status.UNKNOWN_METHOD, e.status());
    }

    @Test
    void callsOverTheServersLimitAreRefused() throws Exception {
        var release = new CountDownLatch(1);
        AsyncWork work = connect(serve(AsyncWork.class, in -> {
            await(release);
            return CompletableFuture.completedFuture(in);
        }, b -> b.maxConcurrentCallsPerConnection(2))).stub(AsyncWork.class);

        CompletableFuture<String> a = work.run("a");
        CompletableFuture<String> b = work.run("b");
        RpcException refused = assertInstanceOf(RpcException.class, failureOf(work.run("c")));
        assertEquals(Status.OVERLOADED, refused.status());
        release.countDown();
        assertEquals("a", get(a));
        assertEquals("b", get(b));
    }

    @Test
    void callsOverTheClientsLimitAreRefusedWithoutBeingSent() throws Exception {
        var release = new CountDownLatch(1);
        AsyncWork work = connect(b -> b.maxInFlight(1), serve(AsyncWork.class, in -> {
            await(release);
            return CompletableFuture.completedFuture(in);
        })).stub(AsyncWork.class);

        CompletableFuture<String> a = work.run("a");
        assertEquals(Status.OVERLOADED, ((RpcException) failureOf(work.run("b"))).status());
        release.countDown();
        assertEquals("a", get(a));
    }

    @Test
    void asyncServerMethodsMayCompleteLaterOrFail() throws Exception {
        var later = new CompletableFuture<String>();
        AsyncWork work = connect(serve(AsyncWork.class, in -> switch (in) {
            case "later" -> later;
            case "fail" -> CompletableFuture.failedFuture(new IllegalArgumentException("bad"));
            default -> null;
        })).stub(AsyncWork.class);

        CompletableFuture<String> call = work.run("later");
        RemoteException failed = assertInstanceOf(RemoteException.class, failureOf(work.run("fail")));
        assertEquals(IllegalArgumentException.class.getName(), failed.remoteType());
        assertEquals(Status.INTERNAL, ((RpcException) failureOf(work.run("null"))).status());
        assertFalse(call.isDone());
        later.complete("done");
        assertEquals("done", get(call));
    }

    @Test
    void clientCallbacksNeverRunOnAnEventLoop() throws Exception {
        var release = new CountDownLatch(1);
        AsyncWork work = connect(serve(AsyncWork.class, in -> {
            await(release);
            return CompletableFuture.completedFuture(in);
        })).stub(AsyncWork.class);

        // Chained before the answer exists, so it runs on whichever thread completes the call.
        CompletableFuture<String> thread = work.run("").thenApply(r -> Thread.currentThread().getName());
        release.countDown();
        assertTrue(get(thread).startsWith("rpc-complete-"), thread.join());
    }

    @Test
    void losingTheConnectionFailsEveryPendingCall() throws Exception {
        var running = new CountDownLatch(100);
        RpcServer server = serve(AsyncWork.class, in -> {
            running.countDown();
            return new CompletableFuture<>();
        });
        AsyncWork work = connect(server).stub(AsyncWork.class);
        var calls = new ArrayList<CompletableFuture<String>>();
        for (int i = 0; i < 100; i++) {
            calls.add(work.run("" + i));
        }
        await(running);

        server.close();
        for (CompletableFuture<String> call : calls) {
            Throwable e = failureOf(call);
            assertInstanceOf(ConnectionClosedException.class, e);
            assertFalse(e instanceof CallNotSentException, "the server had these calls");
        }
    }

    @Test
    void callsFailFastWhileTheServerIsDownAndWorkOnceItIsBack() throws Exception {
        RpcServer server = serve(Work.class, in -> in);
        var address = (InetSocketAddress) server.localAddress();
        RpcClient client = connect(server);
        Work work = client.stub(Work.class);
        assertEquals("up", work.run("up"));

        server.close();
        await("the drop", () -> client.endpoints().get(0).connection().current() == null);
        assertThrows(CallNotSentException.class, () -> work.run("down"));

        serveAt(address, Work.class, in -> in, b -> b);
        await("the reconnect", () -> client.endpoints().get(0).connection().current() != null);
        assertEquals("back", work.run("back"));
    }

    @Test
    void aResponseSentToAServerClosesTheConnection() throws Exception {
        RpcServer server = serve(Work.class, in -> in);
        var closed = new CompletableFuture<Boolean>();
        Connection raw = get(transport().connect(server.localAddress(), new ConnectionHandler() {
            @Override
            public void onFrame(Connection connection, Frame frame) {
                closed.completeExceptionally(new AssertionError("unexpected " + frame));
            }

            @Override
            public void onClosed(Connection connection, Throwable cause) {
                closed.complete(true);
            }
        }));

        raw.write(Response.ok(1, new byte[0]));
        assertTrue(get(closed));
    }

    @Test
    void aRequestSentToAClientClosesTheConnection() throws Exception {
        var server = transport().bind(new InetSocketAddress("127.0.0.1", 0), new ConnectionHandler() {
            @Override
            public void onFrame(Connection connection, Frame frame) {
                connection.write(new Request(1, 1, 0, Map.of(), new byte[0]));
            }

            @Override
            public void onClosed(Connection connection, Throwable cause) {
                // the client hung up, as it should
            }
        });
        RpcClient client = track(RpcClient.connect(transport(), server.localAddress()));
        await("connect", () -> client.endpoints().get(0).connection().current() != null);

        assertThrows(ConnectionClosedException.class, () -> client.stub(Work.class).run("x"));
    }

    @Test
    void closingTheClientFailsPendingAndLaterCalls() throws Exception {
        var blocker = new Blocker();
        RpcClient client = connect(serve(AsyncWork.class, in -> {
            blocker.block();
            return null;
        }));
        AsyncWork work = client.stub(AsyncWork.class);
        CompletableFuture<String> pending = work.run("");
        await(blocker.started);

        client.close();
        assertInstanceOf(ConnectionClosedException.class, failureOf(pending));
        assertInstanceOf(ConnectionClosedException.class, failureOf(work.run("")));
        await(blocker.interrupted); // nobody is left to answer, so the server stops working on it
    }

    @Test
    void closingTheServerDropsClientsThatNeverCalled() throws Exception {
        RpcServer server = serve(Work.class, in -> in);
        RpcClient client = connect(server);

        server.close();
        await("the drop", () -> client.endpoints().get(0).connection().current() == null);
    }

    @Test
    void closingEverythingLeavesNoThreads() throws Exception {
        Work work = connect(serve(Work.class, in -> in)).stub(Work.class);
        assertEquals("x", work.run("x"));

        closeAll();
        await("rpc threads to end", () -> Thread.getAllStackTraces().keySet().stream()
                .noneMatch(t -> t.getName().startsWith("rpc-")));
    }
}
