package dev.rpc.resilience;

import dev.rpc.core.CallNotSentException;
import dev.rpc.core.ClientCall;
import dev.rpc.core.ClientInterceptor;
import dev.rpc.core.Deadline;
import dev.rpc.core.Idempotent;
import dev.rpc.core.RemoteException;
import dev.rpc.core.RpcException;
import dev.rpc.protocol.Status;
import dev.rpc.transport.ConnectionClosedException;
import dev.trafficcontrol.circuitbreaker.CallNotPermittedException;
import dev.trafficcontrol.retry.RetryConfig;
import dev.trafficcontrol.retry.RetryExecutor;
import dev.trafficcontrol.retry.RetryExhaustedException;
import dev.trafficcontrol.timeout.Cancellable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Retries a call with Project 02's RetryExecutor, by the rules of at-least-once delivery:
 * <ul>
 * <li>always, when the call provably never ran: it was never sent (CallNotSentException), an endpoint's breaker
 * refused it, or a server refused it as OVERLOADED before starting it;</li>
 * <li>only for methods marked @Idempotent, when it may have run: the connection was lost after the request went out,
 * or the server failed with INTERNAL;</li>
 * <li>never for an application error, a bad request, an unknown method, a cancellation or the call's deadline.</li>
 * </ul>
 * Every attempt goes through the rest of the chain and the load balancer again, so it usually reaches another
 * endpoint. All attempts share the call's deadline: when it passes, even during a backoff wait, the call fails with
 * DEADLINE_EXCEEDED and no further attempt starts. Cancelling the call stops the retries too.
 *
 * The config's maxAttempts, backoff and scheduler are used as given, and its retryPredicate can narrow the rules
 * above but never widen them. A call that fails in the end carries its earlier attempts' failures as suppressed.
 *
 * Retries run on the scheduler's thread, and so do the interceptors added after this one, so those mustn't block.
 */
public final class RetryInterceptor implements ClientInterceptor, AutoCloseable {

    // Off the scheduler's thread: a caller's slow callback must not hold up everyone else's retries.
    private static final Executor COMPLETER = task -> Thread.ofVirtual().name("rpc-complete").start(task);

    private final RetryExecutor executor;
    private final RetryConfig config;

    public RetryInterceptor(RetryConfig config) {
        this.config = config;
        this.executor = new RetryExecutor(RetryConfig.builder()
                .maxAttempts(config.maxAttempts())
                .backoffStrategy(config.backoffStrategy())
                .scheduler(config.scheduler())
                .retryPredicate(failure -> !(failure instanceof DoNotRetry))
                .build());
    }

    @Override
    public CompletableFuture<Object> intercept(ClientCall call, Object[] args, Next next) {
        boolean idempotent = call.method().isAnnotationPresent(Idempotent.class);
        var failures = new ConcurrentLinkedQueue<Throwable>();
        var result = new CompletableFuture<Object>();
        // An attempt in flight ends by its own deadline timer. This one only covers the waits in between.
        var backoffTimer = new AtomicReference<Cancellable>(() -> { });
        CompletableFuture<Object> retried = executor.executeAsync(() -> {
            backoffTimer.get().cancel();
            return next.proceed(call, args).handle((value, e) -> {
                if (e == null) {
                    return CompletableFuture.completedFuture(value);
                }
                Throwable failure = unwrap(e);
                failures.add(failure);
                if (!retryable(failure, idempotent) || !allowedByConfig(failure)) {
                    return CompletableFuture.<Object>failedFuture(new DoNotRetry(failure));
                }
                if (call.deadline() != null) {
                    backoffTimer.set(expireDuringBackoff(call.deadline(), result, failures));
                }
                return CompletableFuture.<Object>failedFuture(failure);
            }).thenCompose(f -> f);
        });
        retried.whenCompleteAsync((value, e) -> {
            backoffTimer.get().cancel();
            if (e == null) {
                result.complete(value);
            } else {
                result.completeExceptionally(outcome(unwrap(e), failures));
            }
        }, COMPLETER);
        // Once the caller has its outcome (cancelled, or out of time) the executor must schedule no further attempt.
        result.whenComplete((value, e) -> retried.cancel(false));
        return result;
    }

    // Asked here, not by the executor: an exception thrown inside the executor would leave the call without an outcome.
    private boolean allowedByConfig(Throwable failure) {
        try {
            return config.retryPredicate().test(failure);
        } catch (RuntimeException e) {
            if (e != failure) {
                failure.addSuppressed(e);
            }
            return false;
        }
    }

    private Cancellable expireDuringBackoff(Deadline deadline, CompletableFuture<Object> result,
            Iterable<Throwable> failures) {
        var late = new RpcException(Status.DEADLINE_EXCEEDED, "deadline passed while waiting to retry");
        return config.scheduler().scheduleTimeout(Math.max(0, deadline.remainingNanos()),
                () -> COMPLETER.execute(() -> result.completeExceptionally(outcome(late, failures))));
    }

    static boolean retryable(Throwable failure, boolean idempotent) {
        if (failure instanceof CallNotSentException || failure instanceof CallNotPermittedException) {
            return true;
        }
        if (failure instanceof RemoteException) {
            return false; // the application threw: running it again gives the same answer, or worse
        }
        if (failure instanceof RpcException e) {
            Status status = e.status();
            if (status.equals(Status.OVERLOADED)) {
                return true; // refused before it ran
            }
            return status.equals(Status.INTERNAL) && idempotent;
        }
        // Lost after it went out: the server may or may not have run it.
        return failure instanceof ConnectionClosedException && idempotent;
    }

    // What the caller sees: the real failure, not the retry machinery's wrappers.
    private static Throwable outcome(Throwable failure, Iterable<Throwable> attempts) {
        boolean wrapper = failure instanceof DoNotRetry || failure instanceof RetryExhaustedException;
        Throwable real = wrapper ? failure.getCause() : failure;
        for (Throwable earlier : attempts) {
            if (earlier != real) { // addSuppressed throws on itself, and attempts may share one exception
                real.addSuppressed(earlier);
            }
        }
        return real;
    }

    private static Throwable unwrap(Throwable e) {
        return e instanceof CompletionException && e.getCause() != null ? e.getCause() : e;
    }

    /** Stops the retry executor's scheduler, if the config's scheduler belongs to it. */
    @Override
    public void close() {
        executor.close();
    }

    // Carries a failure the rules say not to retry past the executor's predicate.
    private static final class DoNotRetry extends RuntimeException {
        private static final long serialVersionUID = 1L;

        DoNotRetry(Throwable cause) {
            super(cause.getMessage(), cause, true, false);
        }
    }
}
