# efftor

> A minimal, effect-based actor system for Java 21+, built on [roux](https://github.com/CajunSystems/roux).

efftor is a clean-slate actor system where **every actor is a (queue + effect)**. The public semantics mirror [cajun](https://github.com/CajunSystems/cajun) — handlers, stateful actors, ask/tell, supervision — but the entire runtime is built on roux's algebraic effect model. The result is a small, composable core with no accidental complexity.

---

## Core Concept

```
Actor<M> = Mailbox<M>  ×  Effect<E, Unit>
```

- **`Mailbox<M>`** — a bounded blocking queue of messages.
- **`Effect<E, Unit>`** — a roux `Effect` that loops: dequeue → run handler → repeat.

Everything else (lifecycle, supervision, ask/reply, capability injection) is composition on top of that pair. There is no magic scheduler, no hidden thread pool per actor, no reflection. The roux runtime drives the effect loops on virtual threads.

```java
// Conceptual internal loop
Effect<Throwable, Unit> actorLoop(Mailbox<M> mailbox, Handler<M> handler, ActorContext ctx) {
    return Effect.generate(genCtx -> {
        M msg = genCtx.call(mailbox::take);          // blocking dequeue
        genCtx.yield(handler.receive(msg, ctx));     // run handler as effect
    });
}
```

---

## Module Breakdown

```
efftor/
├── efftor-core      # Pure abstractions: Pid, Mailbox, Handler interfaces, ActorContext
└── efftor-effect    # Roux-backed runtime: ActorEffect, EfftorRuntime, ActorSystem, builders
```

### `efftor-core`

Zero runtime dependencies (other than roux types). Contains:

| Type | Role |
|---|---|
| `Pid` | Lightweight, typed actor handle |
| `Mailbox<M>` | Bounded blocking queue (wraps `LinkedBlockingQueue`) |
| `ActorContext` | Context available during message handling |
| `Handler<M>` | Stateless actor interface — returns `Effect<E, Unit>` |
| `StatefulHandler<S, M>` | Stateful actor interface — returns `Effect<E, S>` |
| `SupervisionStrategy` | `RESUME` / `RESTART` / `STOP` |

### `efftor-effect`

Depends on `efftor-core` and `roux`. Contains:

| Type | Role |
|---|---|
| `ActorEffect<M>` | The `Mailbox<M> + Effect` pair; the fundamental actor unit |
| `EfftorRuntime` | Wraps `roux.DefaultEffectRuntime`; drives actor loops |
| `ActorSystem` | Entry point — spawns actors, routes messages, manages shutdown |
| `ActorBuilder<M>` | Fluent builder for stateless actors |
| `StatefulActorBuilder<S, M>` | Fluent builder for stateful actors |

---

## API Reference

### `ActorSystem`

```java
// Create
ActorSystem system = ActorSystem.create();
ActorSystem system = ActorSystem.create(EfftorConfig config);

// Spawn actors
ActorBuilder<M>           actorOf(Handler<M> handler);
StatefulActorBuilder<S,M> actorOf(StatefulHandler<S,M> handler, S initialState);

// Lookup
Optional<Pid> lookup(String id);

// Shutdown
void             shutdown();      // graceful: drain mailboxes then stop
void             shutdownNow();   // immediate
Effect<Throwable, Unit> awaitTermination();
```

### `Pid`

```java
public final class Pid {
    String id();

    // Fire-and-forget
    <M> void tell(M message);

    // Request-reply (returns an Effect, does not block the caller's thread)
    <M, R> Effect<Throwable, R> ask(M message, Duration timeout);

    static Pid of(String id, ActorSystem system);
}
```

### `ActorContext`

Available as a parameter in every handler call. Provides access to actor infrastructure without coupling handlers to the runtime.

```java
public interface ActorContext {
    Pid                self();
    Optional<Pid>      sender();               // set when message arrived via ask()

    // Messaging
    void               tell(Pid target, Object message);
    <R> Effect<Throwable, R> ask(Pid target, Object message, Duration timeout);

    // Lifecycle
    Pid                spawn(Handler<?> handler);
    Pid                spawn(Handler<?> handler, String id);
    <S> Pid            spawn(StatefulHandler<S, ?> handler, S initialState);
    <S> Pid            spawn(StatefulHandler<S, ?> handler, S initialState, String id);
    void               stop(Pid target);

    // Capabilities
    CapabilityHandler<Capability<?>> capabilities();
}
```

### `Handler<M>`

The stateless actor interface. Handlers must be pure functions of the message and context — side effects are expressed as roux `Effect` values.

```java
public interface Handler<M> {

    Effect<Throwable, Unit> receive(M message, ActorContext ctx);

    default Effect<Throwable, Unit> preStart(ActorContext ctx) {
        return Effect.pure(Unit.INSTANCE);
    }

    default Effect<Throwable, Unit> postStop(ActorContext ctx) {
        return Effect.pure(Unit.INSTANCE);
    }

    // Return false to suppress the default RESUME/RESTART/STOP escalation.
    default boolean onError(M message, Throwable error, ActorContext ctx) {
        return true;
    }
}
```

### `StatefulHandler<S, M>`

The stateful actor interface. `receive` returns the *new* state as an effect. State is immutable between calls; the runtime applies the returned value.

```java
public interface StatefulHandler<S, M> {

    Effect<Throwable, S> receive(M message, S state, ActorContext ctx);

    default Effect<Throwable, S> preStart(S initial, ActorContext ctx) {
        return Effect.pure(initial);
    }

    default Effect<Throwable, Unit> postStop(S state, ActorContext ctx) {
        return Effect.pure(Unit.INSTANCE);
    }

    default boolean onError(M message, S state, Throwable error, ActorContext ctx) {
        return true;
    }
}
```

### `ActorBuilder<M>` / `StatefulActorBuilder<S, M>`

```java
// Stateless
Pid pid = system.actorOf(new MyHandler())
    .withId("greeter")
    .withMailboxCapacity(1024)
    .withSupervision(SupervisionStrategy.RESTART)
    .withCapabilities(myCapabilityHandler)
    .spawn();

// Stateful
Pid pid = system.actorOf(new MyStatefulHandler(), initialState)
    .withId("counter")
    .withMailboxCapacity(512)
    .withSupervision(SupervisionStrategy.RESUME)
    .spawn();
```

### `SupervisionStrategy`

```java
public enum SupervisionStrategy {
    RESUME,   // log the error, discard the failing message, continue the loop
    RESTART,  // re-run preStart, reset state (stateful: back to initial), replay loop
    STOP      // run postStop, terminate the actor
}
```

### `Mailbox<M>`

```java
public final class Mailbox<M> {
    static <M> Mailbox<M> bounded(int capacity);
    static <M> Mailbox<M> unbounded();

    void    put(M message) throws InterruptedException;
    M       take()         throws InterruptedException;
    int     size();
    boolean isEmpty();
    void    drain();        // discard all pending messages
}
```

### `ActorEffect<M>` _(efftor-effect)_

This is the internal representation of a live actor. Exposed for advanced use cases (e.g. building custom schedulers, testing internals).

```java
public final class ActorEffect<M> {
    Mailbox<M>           mailbox();
    Effect<Throwable, Unit> loop();   // the roux effect driving this actor
    Fiber<Throwable, Unit>  fiber();  // the running fiber; present after spawn
}
```

---

## Quick Start

### Dependency

```xml
<!-- efftor-effect pulls in efftor-core and roux transitively -->
<dependency>
    <groupId>com.cajunsystems</groupId>
    <artifactId>efftor-effect</artifactId>
    <version>0.1.0</version>
</dependency>
```

### Basic Actor

```java
sealed interface Greeting {
    record Hello(String name) implements Greeting {}
    record Goodbye(String name) implements Greeting {}
}

class GreetingHandler implements Handler<Greeting> {

    @Override
    public Effect<Throwable, Unit> receive(Greeting msg, ActorContext ctx) {
        return switch (msg) {
            case Greeting.Hello(var name)   -> Effect.suspend(() -> { System.out.println("Hello, " + name); return Unit.INSTANCE; });
            case Greeting.Goodbye(var name) -> Effect.suspend(() -> { System.out.println("Goodbye, " + name); return Unit.INSTANCE; });
        };
    }
}

// Usage
ActorSystem system = ActorSystem.create();
Pid greeter = system.actorOf(new GreetingHandler())
    .withId("greeter")
    .spawn();

greeter.tell(new Greeting.Hello("world"));
greeter.tell(new Greeting.Goodbye("world"));

system.shutdown();
```

### Stateful Actor

```java
sealed interface Counter {
    record Increment(int by)     implements Counter {}
    record GetCount(Pid replyTo) implements Counter {}
}

class CounterHandler implements StatefulHandler<Integer, Counter> {

    @Override
    public Effect<Throwable, Integer> receive(Counter msg, Integer count, ActorContext ctx) {
        return switch (msg) {
            case Counter.Increment(var n)        -> Effect.pure(count + n);
            case Counter.GetCount(var replyTo)   -> Effect.suspend(() -> {
                replyTo.tell(count);
                return count;       // state unchanged
            });
        };
    }
}

// Usage
ActorSystem system = ActorSystem.create();
Pid counter = system.actorOf(new CounterHandler(), 0)
    .withId("counter")
    .spawn();

counter.tell(new Counter.Increment(5));
counter.tell(new Counter.Increment(3));
```

### Ask Pattern

```java
sealed interface KV {
    record Put(String key, String value)     implements KV {}
    record Get(String key)                   implements KV {}
    record Value(String key, String value)   implements KV {}
}

// In a handler — ask returns an Effect, no blocking
Effect<Throwable, Unit> receive(KV msg, ActorContext ctx) {
    return switch (msg) {
        case KV.Get(var key) -> {
            Effect<Throwable, KV.Value> reply =
                ctx.ask(storePid, new KV.Get(key), Duration.ofSeconds(5));
            yield reply.flatMap(v ->
                Effect.suspend(() -> { System.out.println(v.value()); return Unit.INSTANCE; })
            );
        }
        default -> Effect.pure(Unit.INSTANCE);
    };
}

// From outside the actor system (e.g. integration tests, entrypoints)
KV.Value result = system.runtime()
    .unsafeRun(kvActor.ask(new KV.Get("foo"), Duration.ofSeconds(5)));
```

### Effect Capabilities in Handlers

Because handlers return roux `Effect` values, they can perform any user-defined capability:

```java
sealed interface LogCapability<R> extends Capability<R> {
    record Info(String msg) implements LogCapability<Unit> {}
}

class LoggingHandler implements Handler<String> {

    @Override
    public Effect<Throwable, Unit> receive(String msg, ActorContext ctx) {
        // Perform the LogCapability effect; handler stays pure
        return new LogCapability.Info("received: " + msg)
            .<Throwable>toEffect()
            .flatMap(ignored -> Effect.pure(Unit.INSTANCE));
    }
}

// Wire the handler at spawn time
Pid pid = system.actorOf(new LoggingHandler())
    .withCapabilities(
        CapabilityHandler.builder()
            .on(LogCapability.Info.class, cap -> { logger.info(cap.msg()); return Unit.INSTANCE; })
            .build()
    )
    .spawn();
```

### Building an Actor from a Lambda

For simple cases, `Handler` and `StatefulHandler` are functional and can be supplied as lambdas or method references:

```java
Pid echo = system.actorOf(
    (String msg, ActorContext ctx) ->
        Effect.suspend(() -> { ctx.sender().ifPresent(s -> s.tell(msg)); return Unit.INSTANCE; })
).withId("echo").spawn();
```

---

## Comparison with Cajun

| Aspect | cajun | efftor |
|---|---|---|
| Core abstraction | `Actor<M>` (abstract class) | `Mailbox<M> + Effect<E, Unit>` |
| Handler return type | `void` / `State` | `Effect<E, Unit>` / `Effect<E, S>` |
| Side effects in handlers | Direct (call anything) | Expressed as roux `Effect` values |
| Runtime | Internal thread pool per actor | roux `DefaultEffectRuntime` (virtual threads) |
| Supervision | `SupervisionStrategy` enum | Same enum, implemented via `Effect.catchAll` |
| Ask pattern | `CompletableFuture`-backed | Returns `Effect<Throwable, R>` |
| Persistence | `cajun-persistence` module | Not in scope for v1 |
| Cluster | `cajun-cluster` module | Not in scope for v1 |
| Backpressure | `BackpressureManager` | Bounded `Mailbox` + optional operator |
| Modules | Monolithic lib + optional modules | `efftor-core` + `efftor-effect` |

The semantics you know from cajun — `tell`, `ask`, `spawn`, `stop`, `preStart`, `postStop`, supervision — are all present. The difference is that the handler's work is _described_ as an effect tree and _run_ by the roux runtime, rather than executed eagerly on a dedicated thread.

---

## Design Goals

- **Actor = queue + effect.** No more, no less.
- **Handlers are effect-returning functions.** Side effects are explicit and composable.
- **One runtime.** The roux `DefaultEffectRuntime` drives everything. No hidden executors.
- **Two modules.** `efftor-core` for abstractions, `efftor-effect` for the runtime. Optional modules may follow but are not bundled.
- **Same public semantics as cajun.** Existing cajun knowledge transfers; only the internals differ.

## Non-Goals (v1)

- Persistence / event sourcing
- Clustering / distributed actors
- Backpressure strategies beyond bounded mailboxes
- Stash / behavior switching (`become`)
- Typed channels beyond the `Handler` interface
