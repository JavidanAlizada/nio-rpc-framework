package dev.rpc.core;

import dev.rpc.transport.Connection;
import dev.rpc.transport.ReconnectingConnection;
import dev.trafficcontrol.circuitbreaker.CircuitBreaker;
import java.net.SocketAddress;
import java.util.function.Function;

/**
 * One server a client can send to: its reconnecting connection and, if the client has them, its own circuit breaker.
 * What a LoadBalancer chooses between.
 */
public final class Endpoint {

    private final ReconnectingConnection connection;
    private final CircuitBreaker breaker; // null: no breaker
    private final Function<Connection, CallTable> tables;

    Endpoint(ReconnectingConnection connection, CircuitBreaker breaker, Function<Connection, CallTable> tables) {
        this.connection = connection;
        this.breaker = breaker;
        this.tables = tables;
    }

    public SocketAddress address() {
        return connection.remoteAddress();
    }

    public boolean isConnected() {
        return connection.current() != null;
    }

    /** Calls sent here that are still waiting for an answer. */
    public int outstandingCalls() {
        Connection physical = connection.current();
        CallTable table = physical == null ? null : tables.apply(physical);
        return table == null ? 0 : table.inFlight();
    }

    /** The breaker's state, or CLOSED if this client has no breakers. */
    public CircuitBreaker.State breakerState() {
        return breaker == null ? CircuitBreaker.State.CLOSED : breaker.state();
    }

    ReconnectingConnection connection() {
        return connection;
    }

    CircuitBreaker breaker() {
        return breaker;
    }

    @Override
    public String toString() {
        return "Endpoint[" + address() + ", " + connection.state() + ", breaker " + breakerState() + "]";
    }
}
