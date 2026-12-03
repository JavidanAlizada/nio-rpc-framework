package dev.rpc.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class InterceptorTest extends RpcTestSupport {

    @Test
    void theFirstInterceptorAddedIsOutermostOnBothSides() throws Exception {
        List<String> order = new CopyOnWriteArrayList<>();
        RpcServer server = serve(Work.class, in -> {
            order.add("method");
            return in;
        }, b -> b.intercept(server(order, "s1")).intercept(server(order, "s2")));
        Work work = connect(b -> b.intercept(client(order, "c1")).intercept(client(order, "c2")), server)
                .stub(Work.class);

        work.run("");
        assertEquals(List.of("c1", "c2", "s1", "s2", "method", "s2 done", "s1 done", "c2 done", "c1 done"), order);
    }

    private static ClientInterceptor client(List<String> order, String name) {
        return (call, args, next) -> {
            order.add(name);
            return next.proceed(call, args).whenComplete((r, e) -> order.add(name + " done"));
        };
    }

    private static ServerInterceptor server(List<String> order, String name) {
        return (call, args, next) -> {
            order.add(name);
            try {
                return next.proceed(args);
            } finally {
                order.add(name + " done");
            }
        };
    }

    @Test
    void headersReachTheServer() throws Exception {
        RpcServer server = serve(Work.class, in -> RpcContext.current().headers().get("trace"),
                b -> b.intercept((call, args, next) -> next.proceed(args) + "/" + call.headers().get("trace")));
        Work work = connect(b -> b.intercept(
                (call, args, next) -> next.proceed(call.withHeader("trace", "t-1"), args)), server).stub(Work.class);

        assertEquals("t-1/t-1", work.run(""));
    }

    @Test
    void aClientInterceptorCanAnswerWithoutSending() throws Exception {
        var served = new AtomicInteger();
        RpcServer server = serve(Work.class, in -> "server " + served.incrementAndGet());
        Work work = connect(b -> b.intercept((call, args, next) -> args[0].equals("cached")
                ? CompletableFuture.completedFuture("cache") : next.proceed(call, args)), server).stub(Work.class);

        assertEquals("cache", work.run("cached"));
        assertEquals("server 1", work.run("other"));
    }

    @Test
    void aThrowingInterceptorFailsOnlyItsOwnCall() throws Exception {
        var boom = new IllegalStateException("client says no");
        RpcServer server = serve(Work.class, in -> in, b -> b.intercept((call, args, next) -> {
            if (args[0].equals("server")) {
                throw new IllegalArgumentException("server says no");
            }
            return next.proceed(args);
        }));
        Work work = connect(b -> b.intercept((call, args, next) -> {
            if (args[0].equals("client")) {
                throw boom;
            }
            return next.proceed(call, args);
        }), server).stub(Work.class);

        assertSame(boom, assertThrows(IllegalStateException.class, () -> work.run("client")));
        assertEquals("server says no", assertThrows(RemoteException.class, () -> work.run("server")).remoteMessage());
        assertEquals("fine", work.run("fine"));
    }
}
