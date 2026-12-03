package dev.rpc.resilience;

import static org.junit.jupiter.api.Assertions.assertEquals;

import dev.rpc.core.RpcException;
import dev.rpc.core.RpcServer;
import dev.rpc.core.RpcTestSupport;
import dev.rpc.protocol.Status;
import dev.trafficcontrol.ratelimiter.RateLimiters;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class RateLimitInterceptorTest extends RpcTestSupport {

    @Test
    void callsOverTheLimitFailWithoutBeingSent() throws Exception {
        var served = new AtomicInteger();
        RpcServer server = serve(Work.class, in -> "" + served.incrementAndGet());
        // Refills one permit every 1,000 seconds, so only the burst gets through.
        Work work = connect(b -> b.intercept(new RateLimitInterceptor(RateLimiters.tokenBucket(0.001, 5))), server)
                .stub(Work.class);

        int refused = 0;
        for (int i = 0; i < 10; i++) {
            try {
                work.run("");
            } catch (RpcException e) {
                assertEquals(Status.OVERLOADED, e.status());
                refused++;
            }
        }
        assertEquals(5, refused);
        assertEquals(5, served.get());
    }
}
