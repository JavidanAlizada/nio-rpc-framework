/**
 * Client interceptors built on resilience-traffic-control (Project 02): retries with at-least-once rules and a client
 * rate limit. Per-endpoint circuit breakers are in the core, in RpcClient, since they act on endpoint choice.
 */
package dev.rpc.resilience;
