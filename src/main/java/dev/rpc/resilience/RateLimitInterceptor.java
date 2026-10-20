package dev.rpc.resilience;

import dev.rpc.core.ClientCall;
import dev.rpc.core.ClientInterceptor;
import dev.rpc.core.RpcException;
import dev.rpc.protocol.Status;
import dev.trafficcontrol.ratelimiter.RateLimiter;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Limits how fast a client sends, with one of Project 02's rate limiters. A call over the limit fails at once with
 * OVERLOADED and is never sent; nothing queues, as the limiters never block. Added after a RetryInterceptor (inner)
 * it limits every attempt, so retries draw from the same budget; added before it (outer) it limits calls.
 */
public final class RateLimitInterceptor implements ClientInterceptor {

    private final RateLimiter limiter;

    public RateLimitInterceptor(RateLimiter limiter) {
        this.limiter = Objects.requireNonNull(limiter, "limiter");
    }

    @Override
    public CompletableFuture<Object> intercept(ClientCall call, Object[] args, Next next) {
        if (!limiter.tryAcquire()) {
            return CompletableFuture.failedFuture(new RpcException(Status.OVERLOADED,
                    "client rate limit reached for " + call.method().getName()));
        }
        return next.proceed(call, args);
    }
}
