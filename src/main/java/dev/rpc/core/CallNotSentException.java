package dev.rpc.core;

import dev.rpc.transport.ConnectionClosedException;

/**
 * The call never reached a server: no endpoint was connected, or the connection closed before the request was queued
 * for writing. Retrying it is always safe, whatever the method does. It's a ConnectionClosedException, so code that
 * catches that still works.
 */
public final class CallNotSentException extends ConnectionClosedException {

    private static final long serialVersionUID = 1L;

    public CallNotSentException(String message) {
        super(message);
    }

    public CallNotSentException(String message, Throwable cause) {
        super(message, cause);
    }
}
