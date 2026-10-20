package dev.rpc.core;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Chooses the endpoint for each attempt of a call, among the connected ones. A retry chooses again, so it usually goes
 * somewhere else. Implementations must be thread-safe; pick runs on the calling thread.
 */
@FunctionalInterface
public interface LoadBalancer {

    /** One of candidates, which is never empty. */
    Endpoint pick(List<Endpoint> candidates);

    /** Each endpoint in turn. */
    static LoadBalancer roundRobin() {
        var next = new AtomicInteger();
        return candidates -> candidates.get(Math.floorMod(next.getAndIncrement(), candidates.size()));
    }

    /**
     * Two endpoints at random, then the one with fewer calls outstanding (the first on a tie). It steers away from slow
     * or busy endpoints without every client herding onto the single least-loaded one, and it costs O(1).
     */
    static LoadBalancer powerOfTwoChoices() {
        return candidates -> {
            int n = candidates.size();
            if (n == 1) {
                return candidates.get(0);
            }
            ThreadLocalRandom random = ThreadLocalRandom.current();
            int a = random.nextInt(n);
            int b = random.nextInt(n - 1);
            if (b >= a) {
                b++; // two distinct endpoints
            }
            Endpoint first = candidates.get(a);
            Endpoint second = candidates.get(b);
            return second.outstandingCalls() < first.outstandingCalls() ? second : first;
        };
    }
}
