package dev.rpc.core;

import dev.rpc.protocol.Frame;
import dev.rpc.protocol.ProtocolException;
import dev.rpc.protocol.Response;
import dev.rpc.protocol.Status;
import dev.rpc.serialization.RecordSerializer;
import dev.rpc.serialization.Serializer;
import dev.rpc.transport.Connection;
import dev.rpc.transport.ConnectionClosedException;
import dev.rpc.transport.ConnectionHandler;
import dev.rpc.transport.NioTransport;
import dev.rpc.transport.ReconnectingConnection;
import dev.trafficcontrol.circuitbreaker.CallNotPermittedException;
import dev.trafficcontrol.circuitbreaker.CircuitBreaker;
import java.lang.reflect.Proxy;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Calls a service through stubs of its interfaces, on one or more endpoints that all serve it. Each endpoint has one
 * multiplexed connection that reconnects by itself. Every attempt of a call (a retrying interceptor makes several)
 * picks an endpoint among the connected ones with the LoadBalancer; with breakers, an endpoint whose breaker is open
 * is skipped until it lets trial calls through again. With no endpoint to send to, a call fails at once with
 * CallNotSentException (none connected) or CallNotPermittedException (every connected one's breaker refused it).
 *
 * <pre>
 * RpcClient client = RpcClient.builder(transport, List.of(a, b, c))
 *         .breakers(() -> CircuitBreakers.countBased(20, 50, Duration.ofSeconds(10)))
 *         .connect();
 * Greeter greeter = client.stub(Greeter.class);
 * </pre>
 */
public final class RpcClient implements AutoCloseable {

    public static final int DEFAULT_MAX_IN_FLIGHT = 1_024;

    private final Serializer serializer;
    private final int maxInFlight;
    private final Duration defaultTimeout;
    private final List<ClientInterceptor> interceptors;
    private final ScheduledExecutorService timers = Timers.create("rpc-client-deadlines");
    private final List<Endpoint> endpoints;
    private final LoadBalancer balancer;
    // One table per physical connection: a call must wait in the table of the connection it was written to.
    private final ConcurrentHashMap<Connection, CallTable> tables = new ConcurrentHashMap<>();
    private final Executor completer;
    private volatile boolean closed;

    private RpcClient(Builder builder) {
        this.serializer = builder.serializer;
        this.maxInFlight = builder.maxInFlight;
        this.defaultTimeout = builder.defaultTimeout;
        this.interceptors = List.copyOf(builder.interceptors);
        ThreadFactory threads = Thread.ofVirtual().name("rpc-complete-", 0).factory();
        this.completer = task -> threads.newThread(task).start();
        this.balancer = builder.balancer;
        // Copy-on-write, so a dynamic source could add or remove endpoints later without locking the send path.
        var list = new CopyOnWriteArrayList<Endpoint>();
        var handler = new Handler();
        var breakers = new IdentityHashMap<CircuitBreaker, Boolean>();
        for (SocketAddress address : builder.addresses) {
            CircuitBreaker breaker = null;
            if (builder.breakers != null) {
                breaker = Objects.requireNonNull(builder.breakers.get(), "breakers supplied null");
                if (breakers.put(breaker, true) != null) {
                    list.forEach(e -> e.connection().close());
                    throw new IllegalArgumentException("breakers must supply a new breaker for each endpoint");
                }
            }
            list.add(new Endpoint(builder.transport.reconnecting(address, handler), breaker, tables::get));
        }
        this.endpoints = list;
    }

    public static RpcClient connect(NioTransport transport, SocketAddress address) {
        return builder(transport, address).connect();
    }

    public static Builder builder(NioTransport transport, SocketAddress address) {
        return new Builder(transport, List.of(Objects.requireNonNull(address, "address")));
    }

    /** A client of a service served by every one of addresses. */
    public static Builder builder(NioTransport transport, List<? extends SocketAddress> addresses) {
        return new Builder(transport, addresses);
    }

    /** A stub for type with the client's default timeout. Fails here, not on its first call, if type can't be used. */
    public <T> T stub(Class<T> type) {
        return stub(type, defaultTimeout);
    }

    /** A stub for type whose calls each get timeout (null for none), or less if the calling server call has less. */
    public <T> T stub(Class<T> type, Duration timeout) {
        if (timeout != null && (timeout.isNegative() || timeout.isZero())) {
            throw new IllegalArgumentException("timeout must be positive: " + timeout);
        }
        ServiceDescriptor service = ServiceDescriptor.of(type);
        Object proxy = Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                new StubHandler(this, service, timeout));
        return type.cast(proxy);
    }

    /** CONNECTED if any endpoint is, otherwise the first endpoint's state. */
    public ReconnectingConnection.State state() {
        for (Endpoint e : endpoints) {
            if (e.connection().state() == ReconnectingConnection.State.CONNECTED) {
                return ReconnectingConnection.State.CONNECTED;
            }
        }
        return endpoints.get(0).connection().state();
    }

    /** The endpoints, in the order they were given. */
    public List<Endpoint> endpoints() {
        return Collections.unmodifiableList(endpoints);
    }

    /** Fails every pending call with ConnectionClosedException and closes the connections. Stubs fail afterwards. */
    @Override
    public void close() {
        closed = true;
        endpoints.forEach(e -> e.connection().close());
        tables.values().forEach(CallTable::close);
        timers.shutdownNow();
    }

    @Override
    public String toString() {
        return "RpcClient" + endpoints.stream().map(Endpoint::address).toList();
    }

    /** Runs one call through the interceptors. Never throws; every failure comes back through the future. */
    CompletableFuture<Object> invoke(MethodDescriptor method, ClientCall call, Object[] args) {
        // The request on the wire right now. An interceptor may retry, so cancelling the call cancels whichever
        // attempt is current, whatever future the chain handed back.
        var attempt = new AtomicReference<CompletableFuture<Object>>();
        CompletableFuture<Object> result = proceed(0, method, call, args, attempt);
        result.whenComplete((r, e) -> {
            CompletableFuture<Object> current = attempt.get();
            if (result.isCancelled() && current != null) {
                current.cancel(false);
            }
        });
        return result;
    }

    private CompletableFuture<Object> proceed(int index, MethodDescriptor method, ClientCall call, Object[] args,
            AtomicReference<CompletableFuture<Object>> attempt) {
        if (index == interceptors.size()) {
            CompletableFuture<Object> sent = send(method, args, call.deadline(), call.headers());
            attempt.set(sent);
            return sent;
        }
        try {
            CompletableFuture<Object> result = interceptors.get(index).intercept(call, args,
                    (c, a) -> proceed(index + 1, method, Objects.requireNonNull(c, "call"), a, attempt));
            return result != null ? result : CompletableFuture.failedFuture(
                    new NullPointerException(interceptors.get(index) + " returned null"));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    // One request on the wire; deadline may be null.
    private CompletableFuture<Object> send(MethodDescriptor method, Object[] args, Deadline deadline,
            Map<String, String> headers) {
        if (closed) {
            return CompletableFuture.failedFuture(new ConnectionClosedException("client closed"));
        }
        byte[] payload;
        try {
            payload = serializer.serialize(method.parameterTypes(), args == null ? new Object[0] : args);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
        long timeoutNanos = 0;
        if (deadline != null) {
            timeoutNanos = deadline.remainingNanos();
            if (timeoutNanos <= 0) {
                return CompletableFuture.failedFuture(deadlineExceeded(method));
            }
        }
        // The endpoint: connected ones only, then the balancer, then its breaker, which may refuse.
        List<Endpoint> candidates = new ArrayList<>(endpoints.size());
        for (Endpoint e : endpoints) {
            if (e.connection().current() != null) {
                candidates.add(e);
            }
        }
        if (candidates.isEmpty()) {
            return CompletableFuture.failedFuture(new CallNotSentException("no endpoint connected: " + endpoints));
        }
        CallNotPermittedException refused = null;
        while (!candidates.isEmpty()) {
            Endpoint chosen = balancer.pick(Collections.unmodifiableList(candidates));
            if (!candidates.remove(chosen)) {
                return CompletableFuture.failedFuture(new IllegalStateException(
                        balancer + " picked " + chosen + ", which wasn't a candidate"));
            }
            CircuitBreaker.Permit permit = null;
            if (chosen.breaker() != null) {
                try {
                    permit = chosen.breaker().acquirePermission();
                } catch (CallNotPermittedException e) {
                    refused = e;
                    continue;
                }
            }
            Connection physical = chosen.connection().current();
            if (physical == null) {
                if (permit != null) {
                    permit.release();
                }
                continue; // it dropped since the candidates were listed
            }
            return sendTo(chosen, physical, permit, method, payload, deadline, timeoutNanos, headers);
        }
        return CompletableFuture.failedFuture(refused != null ? refused
                : new CallNotSentException("no endpoint connected: " + endpoints));
    }

    private CompletableFuture<Object> sendTo(Endpoint endpoint, Connection physical, CircuitBreaker.Permit permit,
            MethodDescriptor method, byte[] payload, Deadline deadline, long timeoutNanos,
            Map<String, String> headers) {
        CallTable table = tables.computeIfAbsent(physical, c -> new CallTable(c, maxInFlight, completer));
        long started = System.nanoTime();
        CompletableFuture<Response> response = table.call(method.id(), timeoutNanos, headers, payload);
        // The result below hangs off this stage, so the breaker has recorded a call before its caller sees the outcome.
        CompletableFuture<Response> recorded = permit == null ? response
                : response.whenComplete((r, e) -> record(permit, System.nanoTime() - started, r, e));
        if (response.isCompletedExceptionally() && endpoint.connection().current() != physical) {
            // physical closed between current() and computeIfAbsent, so this table may have missed its sweep.
            tables.remove(physical, table);
            table.close();
        }
        if (deadline != null && !response.isDone()) {
            expireAt(response, method, timeoutNanos);
        }
        // Runs on the completer thread that completes response, so decoding stays off the event loop.
        CompletableFuture<Object> result = recorded.thenApply(r -> decode(method, r));
        result.whenComplete((r, e) -> {
            if (result.isCancelled()) {
                response.cancel(false); // frees the request id and sends the server a CANCEL
            }
        });
        return result;
    }

    // Failing the future takes the call out of its table, which sends the server a CANCEL.
    private void expireAt(CompletableFuture<Response> response, MethodDescriptor method, long nanos) {
        try {
            ScheduledFuture<?> timer = timers.schedule(
                    () -> completer.execute(() -> response.completeExceptionally(deadlineExceeded(method))),
                    nanos, TimeUnit.NANOSECONDS);
            response.whenComplete((r, e) -> timer.cancel(false));
        } catch (RejectedExecutionException e) {
            response.completeExceptionally(new ConnectionClosedException("client closed"));
        }
    }

    /**
     * What an attempt tells the endpoint's breaker. Any answer means the endpoint works, even an application error or
     * a bad request. Losing the connection, missing the deadline, and the server being overloaded or failing
     * internally count against it. A call that was cancelled, never sent, or refused by this client's own limits
     * says nothing about the endpoint.
     */
    private static void record(CircuitBreaker.Permit permit, long nanos, Response response, Throwable error) {
        if (response != null) {
            Status status = response.status();
            if (status.equals(Status.DEADLINE_EXCEEDED) || status.equals(Status.OVERLOADED)
                    || status.equals(Status.INTERNAL)) {
                permit.onFailure(nanos, new RpcException(status, response.message()));
            } else {
                permit.onSuccess(nanos);
            }
            return;
        }
        Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
        boolean endpointFailed = cause instanceof RpcException e && e.status().equals(Status.DEADLINE_EXCEEDED)
                || cause instanceof ConnectionClosedException && !(cause instanceof CallNotSentException);
        if (endpointFailed) {
            permit.onFailure(nanos, cause);
        } else {
            permit.release();
        }
    }

    private static RpcException deadlineExceeded(MethodDescriptor method) {
        return new RpcException(Status.DEADLINE_EXCEEDED, "deadline passed before " + method + " was answered");
    }

    private Object decode(MethodDescriptor method, Response response) {
        Status status = response.status();
        if (status.isOk()) {
            return method.resultTypes().length == 0
                    ? null : serializer.deserialize(method.resultTypes(), response.payload())[0];
        }
        if (status.equals(Status.APPLICATION_ERROR)) {
            throw new RemoteException(response.errorType(), response.message());
        }
        throw new RpcException(status, response.errorType() + ": " + response.message());
    }

    private final class Handler implements ConnectionHandler {

        @Override
        public void onFrame(Connection physical, Frame frame) {
            if (!(frame instanceof Response response)) {
                throw new ProtocolException("a client doesn't accept " + frame.getClass().getSimpleName());
            }
            CallTable table = tables.get(physical);
            if (table != null) {
                table.onResponse(response);
            }
        }

        @Override
        public void onClosed(Connection physical, Throwable cause) {
            CallTable table = tables.remove(physical);
            if (table != null) {
                table.close();
            }
        }
    }

    public static final class Builder {

        private final NioTransport transport;
        private final List<SocketAddress> addresses;
        private LoadBalancer balancer = LoadBalancer.powerOfTwoChoices();
        private Supplier<CircuitBreaker> breakers;
        private Serializer serializer = new RecordSerializer();
        private int maxInFlight = DEFAULT_MAX_IN_FLIGHT;
        private Duration defaultTimeout;
        private final List<ClientInterceptor> interceptors = new ArrayList<>();

        private Builder(NioTransport transport, List<? extends SocketAddress> addresses) {
            this.transport = Objects.requireNonNull(transport, "transport");
            this.addresses = List.copyOf(addresses);
            if (this.addresses.isEmpty()) {
                throw new IllegalArgumentException("no addresses");
            }
            if (new HashSet<>(this.addresses).size() != this.addresses.size()) {
                throw new IllegalArgumentException("duplicate addresses: " + this.addresses);
            }
        }

        /** How each attempt picks among connected endpoints. Power of two choices by default. */
        public Builder balancer(LoadBalancer balancer) {
            this.balancer = Objects.requireNonNull(balancer, "balancer");
            return this;
        }

        /**
         * Gives every endpoint its own circuit breaker, from breakers (called once per endpoint, and it must return a
         * new breaker each time). An endpoint whose breaker is open gets no calls until it lets trial calls through.
         * None by default.
         */
        public Builder breakers(Supplier<CircuitBreaker> breakers) {
            this.breakers = Objects.requireNonNull(breakers, "breakers");
            return this;
        }

        public Builder serializer(Serializer serializer) {
            this.serializer = Objects.requireNonNull(serializer, "serializer");
            return this;
        }

        /** Calls that may wait for a response at once; more fail with OVERLOADED without being sent. */
        public Builder maxInFlight(int max) {
            if (max < 1) {
                throw new IllegalArgumentException("max must be >= 1: " + max);
            }
            this.maxInFlight = max;
            return this;
        }

        /** The timeout of stubs created without one. None by default: such calls wait until answered or cancelled. */
        public Builder defaultTimeout(Duration timeout) {
            if (timeout.isNegative() || timeout.isZero()) {
                throw new IllegalArgumentException("timeout must be positive: " + timeout);
            }
            this.defaultTimeout = timeout;
            return this;
        }

        /** Adds an interceptor around every call. The first one added is the outermost. */
        public Builder intercept(ClientInterceptor interceptor) {
            interceptors.add(Objects.requireNonNull(interceptor, "interceptor"));
            return this;
        }

        /** Starts connecting and returns at once; state() shows when the connection is up. */
        public RpcClient connect() {
            return new RpcClient(this);
        }
    }
}
