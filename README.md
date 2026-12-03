# nio-rpc-framework

An RPC framework for the JVM, built from first principles: a client calls a
method on a plain Java interface, the call travels over TCP in a custom
binary protocol on a hand-rolled Java NIO event loop, and the server runs
it on a virtual thread and sends the result back.

The point isn't to rebuild gRPC. It's to build the parts that make RPC
hard (framing, multiplexing, correlation, the event loop, deadlines and
cancellation across a network, backpressure) without hiding them behind
Netty, and to write the reasoning down.

**Status:** complete for its planned scope: the wire protocol, the NIO
transport, the RPC core, deadlines and cancellation, interceptors, load
balancing, and retries, circuit breakers and rate limiting built on
[resilience-traffic-control](https://github.com/JavidanAlizada/resilience-traffic-control).
TLS, service discovery, retry budgets, hedged requests and benchmarks are
not built. See [Limitations](#limitations) and
[CHANGELOG.md](CHANGELOG.md).

**Performance:** this framework has not been measured. No benchmarking is
done in this project, as a deliberate scope decision, so this README makes
no performance claims. Where the design talks about copies or allocations,
that's reasoning about the code, not a measured result.

```java
interface Greeter {
    String greet(String name);
}

try (var transport = new NioTransport();
        RpcServer server = RpcServer.builder(transport)
                .register(Greeter.class, name -> "Hello, " + name)
                .bind(new InetSocketAddress("127.0.0.1", 9000));
        RpcClient client = RpcClient.connect(transport, server.localAddress())) {
    Greeter greeter = client.stub(Greeter.class, Duration.ofSeconds(1));
    greeter.greet("Ada");   // once client.state() is CONNECTED
}
```

`./gradlew demo` runs a bigger example: three servers, one of them slow,
with a breaker opening, a retry and a cancelled call.

## Layers

```
 interceptors, retries    ┐                   ┌  interceptors
 stub, load balancer      │                   │  dispatcher, virtual threads
 serialization            │                   │  serialization
 protocol: frames         │ ◀── TCP / NIO ──▶ │  protocol: frames
 transport: event loops   ┘                   └  transport: event loops
```

Four rules shape the code, and a Checkstyle `ImportControl` rule enforces them:

* **The protocol knows nothing about Java objects.** Frames carry a method
  id, headers and opaque payload bytes. Framing can therefore be tested
  without a network or a serializer.
* **Serialization knows nothing about frames.** The two packages meet only
  in the RPC core.
* **The transport knows frames, never payloads.**
* **The core never depends on the resilience interceptors.** They plug into
  it like anyone's interceptors.

## Protocol

Every frame is a fixed 12-byte header followed by a body. All integers are
big-endian and fixed width.

```
 0        1        2        3        4                 8                 12
 ┌────────┬────────┬────────┬────────┬─────────────────┬─────────────────┬──────────┐
 │version │ type   │ flags  │reserved│ requestId (u32) │ bodyLength (u32)│ body ... │
 └────────┴────────┴────────┴────────┴─────────────────┴─────────────────┴──────────┘
```

| Type | Body |
|---|---|
| REQUEST (1) | methodId i32 · timeoutNanos i64 · headerCount u16 · headers · payload |
| RESPONSE (2) | status u8 · then the payload if OK, otherwise errorType and message strings |
| CANCEL (3) | empty |
| PING (4) / PONG (5) | 8 opaque bytes; PONG echoes the PING |

* **requestId 0** is reserved for connection-level frames (PING/PONG).
  Every call frame uses a nonzero id.
* **timeoutNanos** is the time remaining, not a timestamp, because two
  machines' clocks can't be compared. 0 means no deadline.
* **Strings** are a u16 byte length followed by UTF-8. **Headers** are key
  and value strings; a duplicate key is an error.
* **Exceptions** cross the wire as a type name plus a message, never as
  serialized objects.
* **Frame size:** bodies are capped at 4 MiB by default (`ProtocolLimits`).
  The decoder checks the cap from the header, before it allocates
  anything.

### Compatibility rules

Every incompatibility must be detected and reported, never silently
misread.

| Situation | Behavior |
|---|---|
| Unknown version | Connection-fatal: nothing after byte 0 can be trusted |
| Unknown flag bit | Connection-fatal: a flag can change how the body is read |
| Unknown frame type | Skipped (the length is known) and counted |
| Unknown header | Passed through, for interceptors to use or ignore |
| Unknown status code | Kept as `Status.of(n)` with its number |
| Malformed body of a known type | Connection-fatal |

In short: tolerant at the points built for extension (frame types,
headers, status codes) and strict everywhere else. Any change that doesn't
fit one of those points bumps the version.

### Why it looks like this

* **Version first, no magic number.** The decoder rejects a different
  version on the very first byte, before it interprets a length. A magic
  number would mainly catch "something that isn't this protocol
  connected", and the version byte, type check and frame cap already catch
  that. An HTTP client's `GET ` fails on the `G`.
* **Fixed-width integers, no varints.** Varints save a few bytes per frame
  but add a decoding loop and edge cases (overlong encodings). With
  nothing measured, that complexity has no evidence to justify it.
* **32-bit request ids.** An id only repeats after 2^32 calls on one
  connection. 64-bit ids would add 4 bytes to every frame to guard against
  a case that's practically impossible.
* **A two-state decoder with exact-size bodies.** The decoder is a small
  state machine: read a header, then read a body. Once the header is
  valid, the body array is allocated at its exact size and filled across
  as many reads as it takes. The alternative, Netty-style, keeps appending
  input to a growing buffer and re-parses it. That copies bytes more than
  once and hides the partial-read problem this project is about. After a
  bad header the decoder fails for good, because the position in the byte
  stream can't be trusted any more and the only recovery is to close the
  connection.
* **An oversized frame closes the connection.** The alternative is to
  reply with an error and discard the body. That would mean reading up to
  4 GiB of garbage from a hostile peer just to keep the connection open.

## Serialization

`Serializer` is the plug-in point. `RecordSerializer` is the built-in
implementation:

* **Supported types:** primitives and their boxes, `String`, `byte[]`,
  enums (sent as their ordinal), `List`, `Map`, and records made of those.
  Recursive records such as `record Node(int v, Node next)` work.
* **Positional encoding.** No field names or type tags go on the wire;
  both sides take the types from the shared service interface.
  Reference-typed values carry a 1-byte null marker, and primitives don't.
* **Unsupported types** (`Object`, interfaces, `Set`, generic records,
  arrays other than `byte[]`) fail the first time the type is used, with
  the path to the bad component, e.g. `NestedBad.bad.value`. That holds
  even when the value at that path is null.
* **Hostile input:**
  * A collection's count is checked against the bytes left before
    anything is allocated.
  * Nesting is capped (64 levels by default), so deep input gets a
    `SerializationException` instead of a `StackOverflowError`.
  * UTF-8, booleans and null markers are checked strictly.

```java
Serializer serializer = new RecordSerializer();
record Point(int x, int y) { }

byte[] bytes = serializer.serialize(new Type[] {Point.class, String.class},
        new Object[] {new Point(1, 2), "hello"});
Object[] values = serializer.deserialize(new Type[] {Point.class, String.class}, bytes);
```

**The trade-off:** positional encoding is simple, but if one side adds a
record component, the other side misreads the bytes. Rather than making
the encoding tolerant (Protobuf-style tagged fields, planned with a
Protobuf adapter in Phase 2), the framework makes a mismatch impossible to
miss. `SchemaFingerprint.of(type)` hashes:
* component names, types and order;
* enum constant names;
* collection type arguments;
* whether a value is boxed or primitive.

The fingerprint is part of every method id, so a mismatched peer gets
`UNKNOWN_METHOD`. Type names are deliberately left out of the hash,
so renaming or moving a record stays compatible.

The nesting cap has a cost too: a legitimately deep structure, such as a
`Node` chain longer than the cap, is rejected. `new RecordSerializer(n)`
raises the cap.

## Transport

`dev.rpc.transport` moves frames between processes over TCP. It knows
frames, never payloads. The RPC core sees only this:

```java
try (var transport = new NioTransport()) {
    Server server = transport.bind(new InetSocketAddress(9000), serverHandler);
    Connection c = transport.connect(server.localAddress(), clientHandler).get();
    c.write(request);                 // any thread; encoded on the caller
}
```

`ConnectionHandler` gets `onOpened` (accepted connections), `onFrame`, `onWritabilityChanged` and
`onClosed`. `onClosed` runs exactly once per connection that opened, with
a `null` cause when the close was local. All three run on the
connection's event-loop thread, so a handler must not block.

### Threads and ownership

```
 acceptor thread (blocking accept) ──round robin──▶ ┌ event loop 0 ┐ selector, task queue, timers
                                                    ├ event loop 1 ┤   each connection is owned by
 client connect() ──────────────────round robin──▶  └ event loop N ┘   exactly one loop, for life
                                                          │
 any thread: connection.write(frame) ── encode on the caller ──▶ write queue ──▶ owning loop writes
```

* **Event loops:** each is one platform thread with a Selector, a task
  queue and a timer queue. Every iteration it selects (the timeout comes
  from the next timer), handles ready keys, runs queued tasks, then runs
  due timers. These are platform threads because a loop blocks in
  `select()` for its whole life, which virtual threads handle badly. The
  default is one loop per CPU. That's a starting point, not a tuned
  number.
* **Confinement is the core rule.** A connection's channel, selection
  key, decoder and read state are touched only by its owning loop. Other
  threads reach it in two ways only: the write queue, and tasks submitted
  to the loop. Channels are registered by the loop itself, never by the
  caller's thread. A key registered from another thread only takes effect
  at the selector's next selection. It would also be created on one
  thread and used on another.
* **Accepting:** each server has one thread blocking in `accept()`, which
  hands channels to the loops round robin. A Netty-style "boss" selector
  would be one more event loop to get right. `SO_REUSEPORT` with a
  listener per loop behaves differently on Linux and macOS. A blocking
  acceptor is the simplest correct option, and an accept storm can't take
  time from I/O. Over `maxConnections`, an extra connection is accepted and
  closed at once, because TCP has no way to refuse it earlier.
* **Reads** go into one 64 KiB buffer per loop, shared by its connections.
  This is safe because the decoder copies bytes out during the same read.
  A connection gets at most 16 reads per loop iteration, so one busy peer
  can't starve the others.

Compared with a textbook single-selector reactor, this design fixes four
things. It runs N loops instead of one. Registration happens on the loop
instead of from the caller's thread. The write queue is bounded instead of
unbounded. And a write that the socket only partly accepts is resumed
later instead of being dropped.

### Write path and backpressure

`write(frame)` encodes the frame on the caller's thread and adds the
buffer to a lock-free queue. Many threads can write; only the owning loop
drains it. Each frame is one buffer, and buffers go out in queue order.
So concurrent writers interleave whole frames, never bytes inside a frame,
and each thread's frames arrive in the order it wrote them.

* **When a flush runs:** the writer that flips a `flushPending` flag from
  false to true schedules it. The loop clears the flag before draining, so
  a buffer added during a drain is either seen by that drain or triggers
  the next one.
* **Partial writes:** a buffer the socket only partly takes stays at the
  head of the queue, with its position kept. OP_WRITE is on only while
  data is left over.

Queued bytes are compared with three thresholds:

| Threshold | Default | When crossed |
|---|---|---|
| high watermark | 1 MiB | `isWritable()` turns false and `onWritabilityChanged(false)` fires |
| low watermark | 256 KiB | Back below it: writable again, and the event fires |
| hard limit | 16 MiB | The connection closes with a "write queue overflow" cause |

On a **server** connection, the loop also stops reading from that peer
while it's above the high watermark. Every request read produces a
response to the same peer. If that peer isn't reading our responses,
reading more of its requests only grows the queue. When reads pause, our
receive buffer fills and TCP flow control stops the peer's sends, so the
slow reader is the one that waits. No new protocol messages are needed.

**Client** connections keep reading. A client's backlog is new calls, not
answers. In an early version both ends paused, and two connected peers
could deadlock with neither queue able to drain.

The hard limit exists because responses to calls already running are
still queued while reads are paused. Dropping them would silently lose
results. Past the limit, the peer is treated as stuck and closed.

### Liveness: PING/PONG, not TCP keepalive

A peer can be gone while TCP hasn't noticed. Examples: a pulled cable, a
frozen process whose kernel still ACKs, or an expired NAT entry. Calls on
that connection would then wait out their full deadlines.

* **Pinging:** after `idleTimeout / 2` (15 s by default) with nothing
  read, the connection sends a PING. After `idleTimeout` (30 s) with
  nothing read, it closes with an "idle timeout" cause.
* **Any inbound byte counts as life,** not just a PONG. So a busy
  connection is never pinged.
* **The transport answers PINGs itself.** PING and PONG never reach the
  handler, and both ends run the check.
* **While a server has paused reads,** it can't hear anything from the
  peer. Instead, our writes being accepted by the peer's socket count as
  life. A frozen peer's receive window stays full, so it is still closed.
  The catch is resolution. On macOS loopback, kernel buffers hid a slow
  reader from this signal for over 400 ms. With the 30 s default, any peer
  reading faster than about 20 KB/s counts as alive.

TCP keepalive was the alternative. Its OS default is two hours, and the
per-socket settings aren't supported everywhere. Above all, it only proves
the peer's *kernel* is alive: a process stuck in a deadlock still ACKs
keepalives but never answers a PING. The cost of the app-level check is a
20-byte PING and a 20-byte PONG per idle interval.

### Reconnecting

`transport.reconnecting(address, handler)` returns a
`ReconnectingConnection`, which keeps one connection open to an endpoint.

* **Its state** is CONNECTING, CONNECTED, BACKING_OFF or CLOSED, read with
  `state()`.
* **Backoff:** after a close or a failed connect, it waits with
  exponential backoff and full jitter (100 ms up to 10 s), then tries
  again. Full jitter spreads out clients that lost the same server at the
  same moment.
* **Retry timers** run on the transport's own loops. `Transport.close()`
  closes these connections too.
* **No queueing while disconnected:** `write()` throws
  `ConnectionClosedException` at once, so a dead endpoint can't build up a
  backlog.
* **Known limitation:** the attempt count resets on every successful
  connect. An endpoint that accepts and then drops connections at once is
  retried within 100 ms each time.

The backoff is `resilience-traffic-control`'s `FullJitterBackoff`.

### Closing

* **`close()` is immediate.** It works from any thread, is idempotent, and
  discards queued writes. A graceful drain needs a GOAWAY frame, which the
  protocol doesn't have yet.
* **`onClosed` fires exactly once.** Only the loop thread moves a
  connection to CLOSED, and it checks the state first. That holds however
  many of these race: concurrent `close()` calls, the peer's EOF or reset,
  a protocol error, an idle timeout, or a write-queue overflow.
* **A local close reports a `null` cause,** even if the peer's FIN is
  processed first, since that FIN is usually the peer reacting to our
  close. CI on Linux found this race; the Mac runs never hit it.
* **`Transport.close()`** stops the servers and closes every connection.
  It then joins the acceptors and loops, so no `rpc-` thread is left
  running when it returns.

### Memory bound

A connection in the middle of a large frame holds a body array of up to
`maxBodySize` (4 MiB). It can also have up to the hard limit queued for
writing. So the worst case is `maxConnections × (maxBodySize + hard
limit)`, which with the defaults is 1,000 × 20 MiB = **20 GiB**. In
practice frames are small and queues stay under the watermarks, but this
bound is what an operator has to size for. A shared memory budget across
connections is Phase 2 work.

### Defaults

`TransportConfig.builder()` validates every setting. For example, the
watermarks must be ordered, and the hard limit must hold at least one
largest legal frame. None of the defaults are tuned from measurements:

| Setting | Default | Why |
|---|---|---|
| `ioThreads` | CPU count | one loop per core is a reasoned start |
| `maxConnections` | 1,000 | sets the memory bound above |
| `acceptBacklog` | 1,024 (the OS clamps it) | Java's default of 50 reset connections in a 200-connection test burst |
| watermarks / hard limit | 256 KiB / 1 MiB / 16 MiB | see backpressure |
| `idleTimeout` | 30 s | PING after 15 s |
| `connectTimeout` | 5 s | |
| reconnect delays | 100 ms to 10 s | |
| `tcpNoDelay` | on | see below |

**TCP_NODELAY** is on because RPC sends small request and response frames.
That's the classic case where Nagle's algorithm, combined with delayed
ACKs, holds a small write back by one ACK delay. This is reasoning about
well-known TCP behavior, not a measurement.

## RPC core

`dev.rpc.core` turns calls on a Java interface into frames. A method that
returns `CompletableFuture` is async, and any other method blocks.

* **Method ids** are the first 4 bytes of a SHA-256 over the interface
  name, the method name and the schema fingerprints of its types. There's
  nothing to number by hand, and a record that changed shape gives
  `UNKNOWN_METHOD` instead of misread data. The alternative, ids from an
  IDL and code generator as in gRPC, also works across languages, which
  this project doesn't need.
* **Multiplexing.** Calls share one connection per endpoint and are matched
  to answers by request id, in any order. Each call completes exactly once:
  whoever removes its id from the pending table (the response, the
  connection closing, or a cancel) owns the outcome.
* **Threads.** The server runs each call on its own virtual thread, so a
  service method may block. Client futures complete on virtual threads too,
  never on an event loop, so a slow callback can't stall other connections.
* **Limits.** 1,024 calls in flight per connection on the client, and 1,024
  running per connection on the server. More fail at once with OVERLOADED.
  Nothing queues, because a queue only hides overload until the deadlines
  pass.

| The call ended with | The caller gets |
|---|---|
| the method threw an `Exception` | `RemoteException`, with the remote class name and message |
| the method threw an `Error` | `RpcException` INTERNAL |
| unknown method, bad arguments, overload, deadline | `RpcException` with that status |
| no endpoint connected, or it closed before the request was queued | `CallNotSentException` |
| the connection lost after the request was queued | `ConnectionClosedException` |

Remote exceptions are never rebuilt by class name, because creating classes
that a peer names is how deserialization attacks work.

**Delivery:** without retries a call runs at most once, and an error doesn't
prove it didn't run. With retries it's at least once. Exactly-once isn't
offered, and the server doesn't remove duplicates.

### Deadlines and cancellation

* A deadline comes from `client.stub(Type, timeout)` or the builder's
  `defaultTimeout`. Without one, a call waits until it's answered or
  cancelled.
* The request carries the time left, and **both sides enforce it**. The
  client doesn't wait for the server to notice, and the server stops even
  if the client is gone.
* **Calls made inside a service method inherit its deadline** through
  `RpcContext`, so a chain of calls shares the first caller's deadline. It's
  a thread-local, so work handed to another thread has to pass the deadline
  on itself.
* **Cancelling** (`future.cancel`, an interrupted caller, a passed deadline)
  sends a CANCEL frame. The server interrupts the call's thread and cancels
  the future an async method returned. A method that ignores both keeps
  running, and keeps its slot in the server's limit until it ends.

### Interceptors

`ClientInterceptor` and `ServerInterceptor` wrap every call, with the first
one added outermost. They can change arguments, read and add headers, answer
without calling `next`, or (on the client) call `next` more than once. Logging,
tracing, metrics and authentication plug in here.

## Load balancing and resilience

```java
RpcClient client = RpcClient.builder(transport, List.of(a, b, c))
        .breakers(() -> CircuitBreakers.countBased(20, 50, Duration.ofSeconds(10)))
        .intercept(new RetryInterceptor(RetryConfig.builder().maxAttempts(3).build()))
        .intercept(new RateLimitInterceptor(RateLimiters.tokenBucket(500, 50)))
        .defaultTimeout(Duration.ofSeconds(2))
        .connect();
```

**Balancing** happens on every attempt, among the connected endpoints, so a
retry usually lands somewhere else. The default is power of two choices: pick
two endpoints at random and use the one with fewer calls outstanding. Always
picking the least loaded one would send every client to the same endpoint at
once. `LoadBalancer.roundRobin()` is the alternative.

**Each endpoint has its own circuit breaker.** A single breaker per client
would cut off three endpoints because one is failing, which is exactly what
the balancer should route around.

| An attempt that ended with | Counts as |
|---|---|
| any answer, even an application error | success: the endpoint works |
| connection lost, DEADLINE_EXCEEDED, OVERLOADED, INTERNAL | failure |
| cancelled, or never sent | nothing |

**Retries** depend on whether the call may already have run:

| Failure | Retried |
|---|---|
| never sent, refused by a breaker, OVERLOADED | always: it didn't run |
| connection lost, INTERNAL | only for methods marked `@Idempotent` |
| application error, bad request, unknown method, cancelled, deadline | never |

All attempts share the call's deadline, which also cuts backoff waits short.
A call that fails in the end carries its earlier failures as suppressed
exceptions.

## Concurrency

* `FrameDecoder` is **not** thread-safe. Each connection gets its own, and
  only that connection's event-loop thread uses it, so it needs no
  locking.
* `FrameEncoder`, `RecordSerializer` and `SchemaFingerprint` are
  thread-safe.
* Codecs are cached per class in a `ClassValue`. Two threads may build the
  same codec at once. That's harmless, because the build has no side
  effects and one result simply wins.
* Frames take ownership of their payload array, and nobody may change it
  afterwards. Because records have final fields, Java guarantees the array
  contents are visible to any thread that sees the frame, even without
  explicit synchronization.
* **Transport hand-offs between threads:**

  | Hand-off | Mechanism |
  |---|---|
  | Caller → loop: a frame to write | `ConcurrentLinkedQueue` offer → poll |
  | Caller → loop: a task (flush, close, register) | the same, plus `selector.wakeup()` |
  | Loop → caller: `isWritable()` | a volatile flag, written only by the loop |
  | Any thread → loop: `close()` | a volatile `closing` flag, then a close task |
  | Loop / connect future / caller → `ReconnectingConnection` | one lock, and a per-attempt object that discards stale callbacks |

  **RPC core hand-offs:**

  | Hand-off | Mechanism |
  |---|---|
  | Caller → response: the pending call | registered in a `ConcurrentHashMap` before the request is written |
  | New call vs. connection closing | one lock, so a call is either failed by the sweep or refused |
  | Result vs. cancel vs. deadline on the server | one compare-and-set decides who replies |
  | Cancel vs. the call's thread starting | each writes its own volatile field, then reads the other's |

  Wakeups are never lost: the Selector contract says a `wakeup()` that
  lands before `select()` makes the next select return at once. A task
  submitted while a loop shuts down either runs or is rejected, never
  silently dropped.

## Design patterns

Each pattern below has a real caller in the code.

* **Strategy:** `Serializer`, with `RecordSerializer` as the built-in.
* **Composite:** the codec tree. Record codecs hold their components'
  codecs; list and map codecs hold their element codecs.
* **Value Object:** the frame records and `Status`.
* **Tolerant Reader:** unknown frame types, headers and status codes,
  limited to those points.
* **Registry:** the `ClassValue` codec cache.
* **Reactor:** the event loop, with selector-based demultiplexing and
  ready keys dispatched to the owning connection.
* **Producer-Consumer:** the per-connection write queue.
* **Backpressure:** the watermarks, paused reads and the hard limit.
* **Health Check:** PING/PONG liveness and `ReconnectingConnection`'s
  state.
* **Builder:** `TransportConfig`, with cross-field validation.
* **Facade:** `NioTransport` keeps selectors, keys, loops, acceptors and
  timers behind `bind` and `connect`.
* **Half-Sync/Half-Async:** the loops are the async half, the virtual
  threads that run calls are the sync half, and `ConnectionHandler` is the
  boundary.
* **Proxy:** the client stubs.
* **Chain of Responsibility:** the interceptors on both sides.
* **Strategy:** `LoadBalancer`, with round robin and power of two choices.
* **Adapter:** `RetryInterceptor` and `RateLimitInterceptor` fit
  `resilience-traffic-control`'s executor and limiters to the interceptor
  interface.
* **Circuit Breaker** and **Retry,** per endpoint and per call.
* **Deadline Propagation:** `RpcContext`.

Considered and rejected:
* **State objects for the decoder and the connection lifecycles.** A few
  states are clearer as an enum and a switch.
* **Observer for `ConnectionHandler`.** There's one handler per
  connection, chosen when it opens. That's a callback, not a subscription
  list.
* **Strategy for the transport.** It has one implementation. The `Transport` interface exists so that a Netty
  transport could be swapped in for comparison later.
* **Visitor over frames.** `Frame` is a sealed interface, so a
  pattern-matching `switch` is checked by the compiler and needs no
  accept/visit boilerplate.

## Security

* **Plaintext with no authentication. Use it only on trusted networks.**
  TLS on raw NIO means driving `SSLEngine` by hand, and it isn't built.
  Interceptors and headers are where authentication would plug in.
* The decoders are the attack surface, and both treat input as hostile:
  * frame cap and count checks run before allocating;
  * nesting depth is capped;
  * text and markers are parsed strictly;
  * there's no Java deserialization anywhere.
* What one peer can cost is bounded by `maxConnections`, the write-queue
  limit, idle closes, and the limit on running calls per connection.
  `RateLimitInterceptor` limits what a client sends, but nothing on the
  server limits how fast a hostile client can open connections.
* **The one runtime dependency,** `resilience-traffic-control`, is pinned to
  a commit, and JitPack may serve only that group. Dependency review runs on
  pull requests only, so for direct pushes to `main` the pin is the real
  control.

## Build & test

Requires JDK 21.

```bash
./gradlew check     # compile, tests, Checkstyle, SpotBugs, coverage minimums
./gradlew demo      # three local servers, one of them slow
```

The tests cover:
* golden bytes for every frame type and for the codec;
* the decoder fed every single split point and every pair of split points,
  1-byte chunks, and 1,000 seeded random chunkings;
* hostile and malformed input;
* fingerprint stability, with the golden values computed outside Java;
* a 16-thread codec concurrency test;
* the transport on real localhost sockets:
  * echo, 200 connections across all loops, partial writes of frames near
    the size cap, and 64 concurrent writers to one connection;
  * backpressure against a peer that stops reading, and the hard limit;
  * PING/PONG liveness and idle closes on both ends;
  * reconnects across a server restart on the same port;
  * mid-frame FIN and RST, garbage input, throwing handlers, and the
    exactly-once close race with 32 threads;
  * shutdown that leaves no transport thread behind;
* remote calls on real localhost sockets:
  * 64 concurrent callers on one connection, with answers out of order;
  * remote errors, what each outcome tells a breaker, and what is retried;
  * deadlines enforced by each side alone, and passed on to nested calls;
  * 1,000 cancels racing their responses, with no slot or id leaked;
  * server restarts, and clients routing around a stopped or failing server.

The tests wait on latches and polling helpers with timeouts. Fixed sleeps
appear only where a test shows that something does *not* happen. Some backpressure timing depends on the OS's
kernel buffer sizes, so those tests only check lower bounds.

## CI

`.github/workflows/pr.yml` runs on every push and pull request to `main`:
* compile and run the tests;
* Checkstyle and SpotBugs;
* JaCoCo, with a minimum line coverage for each package. One total would let
  a well-tested package hide an untested one;
* the demo, start to finish;
* packaging (`jar`/`sourcesJar`);
* GitHub dependency review (pull requests only).

`.github/workflows/repeat.yml` runs the concurrency-heavy suites five times
every week, because one run per push can miss a race.

## Containers

There's no Dockerfile, on purpose. This is a library, and an image for its
demo would add container and SBOM upkeep without anything real to deploy.

## Limitations

* **No graceful drain.** Closing a server fails the calls it's running. A
  drain needs a GOAWAY frame, which the protocol doesn't have.
* **No TLS, no authentication** (see Security).
* **Endpoints are a fixed list.** There's no service discovery.
* **Retries have no budget.** At most `maxAttempts` requests per call, with
  jittered backoff, but in a wide outage every client still retries.
* **Retries run on the retry scheduler's thread,** including the interceptors
  added after `RetryInterceptor`, so those mustn't block.
* **Metrics are do-it-yourself.** Interceptors see every call, and
  `client.endpoints()` shows connections, outstanding calls and breaker
  states. Write-queue depth isn't exposed.
* **Not published** to a Maven repository. Build it from source.

## License

MIT, see [LICENSE](LICENSE).
