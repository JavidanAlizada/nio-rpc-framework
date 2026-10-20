package dev.rpc.core;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a service method that's safe to run more than once with the same arguments. A retrying interceptor may then
 * retry it even after a failure that leaves open whether the server ran it (the connection was lost after the
 * request went out, or the server failed internally). Without it, only calls that provably never ran are retried.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface Idempotent {
}
