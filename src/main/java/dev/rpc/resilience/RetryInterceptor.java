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
 * above but never widen them. If retries run out, the call fails with the last attempt's failure, with the earlier
 * ones attached as suppressed.
 */
public final class RetryInterceptor implements ClientInterceptor, AutoCloseable {

    private final RetryExecutor executor;
    private final RetryConfig config;

    public RetryInterceptor(RetryConfig config) {
        this.config = config;
        this.executor = new RetryExecutor(RetryConfig.builder()
                .maxAttempts(config.maxAttempts())
                .backoffStrategy(config.backoffStrategy())
                .scheduler(config.scheduler())
                .retryPredicate(failure -> !(failure instanceof DoNotRetry) && config.retryPredicate().test(failure))
                .build());
    }

    @Override
    public CompletableFuture<Object> intercept(ClientCall call, Object[] args, Next next) {
        boolean idempotent = call.method().isAnnotationPresent(Idempotent.class);
        CompletableFuture<Object> retried = executor.executeAsync(() -> next.proceed(call, args).handle((value, e) -> {
            if (e == null) {
                return CompletableFuture.completedFuture(value);
            }
            Throwable failure = unwrap(e);
            return CompletableFuture.<Object>failedFuture(
                    retryable(failure, idempotent) ? failure : new DoNotRetry(failure));
        }).thenCompose(f -> f));

        CompletableFuture<Object> result = new CompletableFuture<>();
        Cancellable timer = deadlineTimer(call.deadline(), retried);
        retried.whenComplete((value, e) -> {
            if (timer != null) {
                timer.cancel();
            }
            if (e == null) {
                result.complete(value);
            } else {
                result.completeExceptionally(outcome(unwrap(e)));
            }
        });
        // Cancelling the call completes retried, so the executor schedules no further attempt.
        result.whenComplete((value, e) -> {
            if (result.isCancelled()) {
                retried.cancel(false);
            }
        });
        return result;
    }

    // The deadline also covers backoff waits, which no attempt's own timer sees.
    private Cancellable deadlineTimer(Deadline deadline, CompletableFuture<Object> retried) {
        if (deadline == null) {
            return null;
        }
        return config.scheduler().scheduleTimeout(Math.max(0, deadline.remainingNanos()),
                () -> retried.completeExceptionally(new RpcException(Status.DEADLINE_EXCEEDED,
                        "deadline passed while retrying")));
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
    private static Throwable outcome(Throwable failure) {
        if (failure instanceof DoNotRetry stop) {
            Throwable cause = stop.getCause();
            for (Throwable earlier : stop.getSuppressed()) {
                cause.addSuppressed(earlier);
            }
            return cause;
        }
        if (failure instanceof RetryExhaustedException exhausted && exhausted.getCause() != null) {
            Throwable last = exhausted.getCause();
            for (Throwable earlier : exhausted.getSuppressed()) {
                last.addSuppressed(earlier);
            }
            return last;
        }
        return failure;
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
