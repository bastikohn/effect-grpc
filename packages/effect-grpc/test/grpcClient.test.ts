import { createContextKey } from "@connectrpc/connect";
import type { Transport } from "@connectrpc/connect";
import { Code, ConnectError } from "@connectrpc/connect";
import {
  Channel,
  Context,
  Deferred,
  Effect,
  Fiber,
  Layer,
  Ref,
  Scope,
  Stream,
} from "effect";
import { describe, expect, it } from "vitest";

import * as GrpcClient from "../src/GrpcClient.js";
import type * as GrpcServer from "../src/GrpcServer.js";
import type * as GrpcStatusError from "../src/GrpcStatusError.js";
import {
  failureOfEveryShape,
  type Implementation,
  TestClient,
  type TestService,
} from "./support/testService.js";

type Client = GrpcClient.Client<typeof TestService>;

/** Runs `body` against `implementation` over `TestClient.layerTest`. */
const withClient = <A, E>(
  implementation: Implementation,
  body: (client: Client) => Effect.Effect<A, E>,
): Effect.Effect<A, E> =>
  TestClient.use(body).pipe(
    Effect.provide(TestClient.layerTest(implementation)),
  );

const run = <A, E>(
  implementation: Implementation,
  body: (client: Client) => Effect.Effect<A, E>,
): Promise<A> => Effect.runPromise(withClient(implementation, body));

const counter = () => {
  const counter = {
    count: 0,
    increment: Effect.sync(() => {
      counter.count += 1;
    }),
  };
  return counter;
};

describe("GrpcClient.layerTest", () => {
  it("round trips all four call shapes with domain values", async () => {
    const result = await run(
      {
        get: (request) => Effect.succeed(`echo:${request}`),
        watch: (request) => Stream.make(request, request),
        upload: (requests) =>
          Stream.runCollect(requests).pipe(
            Effect.map((values) => values.join(",")),
          ),
        chat: (requests) =>
          Stream.map(requests, (value) => value.toUpperCase()),
      },
      (client) =>
        Effect.all({
          get: client.get("hi"),
          watch: Stream.runCollect(client.watch("s")),
          upload: client.upload(Stream.make("1", "2", "3")),
          chat: Stream.runCollect(client.chat(Stream.make("a", "b"))),
        }),
    );

    expect(result).toEqual({
      get: "echo:hi",
      watch: ["s", "s"],
      upload: "1,2,3",
      chat: ["A", "B"],
    });
  });

  it("hands the handler the call context a server would", async () => {
    const key = createContextKey("default");
    let seen: GrpcServer.CallContext | undefined;
    await run(
      {
        get: (request, context) =>
          Effect.sync(() => {
            seen = context;
            return request;
          }),
      },
      (client) =>
        client.get("x", {
          metadata: [
            ["X-Test", "42"],
            ["x-test-bin", new Uint8Array([1])],
          ],
          timeoutMs: 5000,
        }),
    );

    expect(seen?.method).toEqual({
      name: "test.v1.TestService/Get",
      kind: "unary",
    });
    expect(seen?.metadata).toEqual([
      ["x-test", "42"],
      ["x-test-bin", new Uint8Array([1])],
    ]);
    expect(seen?.remainingTimeoutMs()).toBeGreaterThan(4000);
    expect(seen?.remainingTimeoutMs()).toBeLessThanOrEqual(5000);
    expect(seen?.signal.aborted).toBe(false);
    expect(seen?.getContextValue(key)).toBe("default");
  });

  // As on a server, handlers run with the services their layer was given —
  // even where the caller holds its own — while the caller's span stays
  // current, as trace propagation would make it on the wire.
  class Greeting extends Context.Service<Greeting, string>()("test/Greeting") {}
  const greetingHandlers = TestClient.layerTest({
    get: () =>
      Effect.all([
        Effect.service(Greeting),
        Effect.currentSpan.pipe(
          Effect.map((span) => span.name),
          Effect.orElseSucceed(() => "no span"),
        ),
      ]).pipe(Effect.map((parts) => parts.join(" in "))),
  }).pipe(Layer.provide(Layer.succeed(Greeting, "layer")));

  it("provides handler requirements from the layer and keeps the caller's span", async () => {
    const result = await Effect.runPromise(
      TestClient.use((client) => client.get("x")).pipe(
        Effect.provideService(Greeting, "caller"),
        Effect.withSpan("caller"),
        Effect.provide(greetingHandlers),
        Effect.withSpan("layer build"),
      ),
    );

    expect(result).toBe("layer in caller");
  });

  it("bounds all four call shapes with deadline_exceeded", async () => {
    const errors = await run(
      {
        get: () => Effect.never,
        watch: () => Stream.never,
        upload: () => Effect.never,
        chat: () => Stream.never,
      },
      (client) => failureOfEveryShape(client, { timeoutMs: 20 }),
    );

    expect(errors.map((error) => [error.code, error.message])).toEqual(
      Array(4).fill(["deadline_exceeded", "RPC deadline exceeded"]),
    );
  });

  // A gRPC deadline is `call start + timeoutMs`, not an inactivity window: a
  // stream that keeps emitting faster than the deadline must still be cut off
  // at the deadline. `Stream.timeout` resets per pull and would never fire.
  it("measures a streaming deadline from call start, not from the last item", async () => {
    const received = counter();
    const error = await run(
      { watch: () => Stream.tick(5).pipe(Stream.as("tick")) },
      (client) =>
        Effect.flip(
          Stream.runForEach(
            client.watch("x", { timeoutMs: 60 }),
            () => received.increment,
          ),
        ),
    );

    expect(received.count).toBeGreaterThan(0);
    expect(error).toMatchObject({ code: "deadline_exceeded" });
  });

  // A bidi call has two live stream lifetimes; the deadline must end both.
  it("finalizes the handler stream, and a bidi request stream, when the deadline expires", async () => {
    const responses = counter();
    const requests = counter();
    const errors = await run(
      {
        watch: () => Stream.never.pipe(Stream.ensuring(responses.increment)),
        chat: (requests) => requests.pipe(Stream.ensuring(responses.increment)),
      },
      (client) =>
        Effect.all([
          Effect.flip(Stream.runDrain(client.watch("x", { timeoutMs: 20 }))),
          Effect.flip(
            Stream.runDrain(
              client.chat(
                Stream.never.pipe(Stream.ensuring(requests.increment)),
                {
                  timeoutMs: 20,
                },
              ),
            ),
          ),
        ]),
    );

    expect(errors.map((error) => error.code)).toEqual([
      "deadline_exceeded",
      "deadline_exceeded",
    ]);
    expect([responses.count, requests.count]).toEqual([2, 1]);
  });

  // A pull-based consumer may hold the stream open without pulling — e.g.
  // while it processes the previous response. The deadline must still tear
  // the producers down at expiry, not at the consumer's next pull.
  it.each([
    {
      shape: "server-streaming",
      call: (client: Client, _requests: Stream.Stream<string>) =>
        client.watch("first", { timeoutMs: 30 }),
    },
    {
      shape: "bidi-streaming",
      call: (client: Client, requests: Stream.Stream<string>) =>
        client.chat(requests, { timeoutMs: 30 }),
    },
  ])(
    "interrupts a $shape producer at the deadline while the consumer is not pulling",
    async ({ shape, call }) => {
      const responses = counter();
      const requests = counter();
      const result = await run(
        {
          watch: (request) =>
            Stream.make(request).pipe(
              Stream.concat(Stream.never),
              Stream.ensuring(responses.increment),
            ),
          chat: (requests) =>
            requests.pipe(Stream.ensuring(responses.increment)),
        },
        (client) =>
          Effect.scoped(
            Effect.gen(function* () {
              const pull = yield* Stream.toPull(
                call(
                  client,
                  Stream.make("first").pipe(
                    Stream.concat(Stream.never),
                    Stream.ensuring(requests.increment),
                  ),
                ),
              );
              const first = yield* pull;
              yield* Effect.sleep(100);
              const finalizedBeforeNextPull = [responses.count, requests.count];
              const error = yield* Effect.flip(pull);
              return { first, finalizedBeforeNextPull, error };
            }),
          ),
      );

      expect(result.first).toEqual(["first"]);
      // A server-streaming call has no request stream to finalize.
      const expected = shape === "bidi-streaming" ? [1, 1] : [1, 0];
      expect(result.finalizedBeforeNextPull).toEqual(expected);
      expect(result.error).toMatchObject({ code: "deadline_exceeded" });
    },
  );

  for (const shape of ["server-streaming", "bidi-streaming"] as const) {
    for (const phase of [
      "pull",
      "delayed setup",
      "never-ending setup",
    ] as const) {
      it(`awaits asynchronous ${shape} cleanup during ${phase} before returning the deadline failure`, async () => {
        const started = counter();
        const completed = counter();
        const handler = () =>
          Stream.fromChannel(
            Channel.fromTransform((_upstream, scope) =>
              Effect.gen(function* () {
                yield* Scope.addFinalizer(
                  scope,
                  started.increment.pipe(
                    Effect.andThen(Effect.sleep(80)),
                    Effect.andThen(completed.increment),
                  ),
                );
                if (phase === "delayed setup") yield* Effect.sleep(200);
                if (phase === "never-ending setup") yield* Effect.never;
                return Effect.never;
              }),
            ),
          );
        const error = await run({ watch: handler, chat: handler }, (client) =>
          Effect.flip(
            Stream.runDrain(
              shape === "server-streaming"
                ? client.watch("x", { timeoutMs: 20 })
                : client.chat(Stream.empty, { timeoutMs: 20 }),
            ),
          ),
        );

        expect(error).toMatchObject({ code: "deadline_exceeded" });
        expect([started.count, completed.count]).toEqual([1, 1]);
      });
    }
  }

  // A stream's setup (`Stream.fromPull`'s effect, the acquisition behind
  // `Stream.toPull`) can itself be slow or block forever. The deadline is
  // measured from call start, so it must cover setup as well as pulls: a
  // handler whose setup outlives the deadline emits nothing, and the setup
  // work it started is interrupted rather than left to finish.
  describe("bounds stream setup by the deadline", () => {
    // Independent of the deadline under test, so a regression that leaves
    // setup unbounded fails the test instead of hanging the suite.
    const watchdog = <A, E>(effect: Effect.Effect<A, E>) =>
      Effect.timeoutOrElse(effect, {
        duration: 2000,
        orElse: () =>
          Effect.die(new Error("test watchdog: call never expired")),
      });

    for (const [label, setup] of [
      ["delayed", Effect.sleep(200)],
      ["never-completing", Effect.never],
    ] as const) {
      it(`fails server-streaming and bidi calls with ${label} setup with deadline_exceeded`, async () => {
        const interrupted = counter();
        const requests = counter();
        const handler = () =>
          Stream.fromPull(
            setup.pipe(
              Effect.onInterrupt(() => interrupted.increment),
              Effect.as(Effect.succeed(["late"] as const)),
            ),
          );
        const errors = await run({ watch: handler, chat: handler }, (client) =>
          watchdog(
            Effect.all([
              Effect.flip(
                Stream.runDrain(
                  client.watch("x", { timeoutMs: 20 }).pipe(Stream.take(1)),
                ),
              ),
              Effect.flip(
                Stream.runDrain(
                  client
                    .chat(
                      Stream.make("x").pipe(
                        Stream.concat(Stream.never),
                        Stream.ensuring(requests.increment),
                      ),
                      { timeoutMs: 20 },
                    )
                    .pipe(Stream.take(1)),
                ),
              ),
            ]),
          ),
        );

        expect(errors.map((error) => error.code)).toEqual([
          "deadline_exceeded",
          "deadline_exceeded",
        ]);
        expect(interrupted.count).toBe(2);
        // The handler never pulled the request stream, so nothing there was
        // ever started; the deadline must not leave it dangling either.
        expect(requests.count).toBe(0);
      });
    }
  });

  // Once the caller's request stream has failed, that failure owns the call:
  // neither a deadline expiring while the handler recovers from the resulting
  // `cancelled`, nor one still pending, may displace it.
  it.each([
    {
      when: "expires while the handler recovers",
      chat: (
        requests: Stream.Stream<string, GrpcStatusError.GrpcStatusError>,
      ) =>
        requests.pipe(
          Stream.catch(() =>
            Stream.fromEffect(Effect.sleep(1000)).pipe(Stream.drain),
          ),
        ),
      requests: Stream.fail(new Error("source boom")),
      timeoutMs: 30,
    },
    {
      when: "is still pending",
      chat: (
        requests: Stream.Stream<string, GrpcStatusError.GrpcStatusError>,
      ) => requests,
      requests: Stream.fromEffect(Effect.sleep(5)).pipe(
        Stream.drain,
        Stream.concat(Stream.fail(new Error("source boom"))),
      ),
      timeoutMs: 1000,
    },
  ])(
    "returns the caller's request-stream error when a bidi deadline $when",
    async ({ chat, requests, timeoutMs }) => {
      const error = await run({ chat }, (client) =>
        Effect.flip(Stream.runDrain(client.chat(requests, { timeoutMs }))),
      );

      expect(error).toEqual(new Error("source boom"));
    },
  );

  // `timeoutMs <= 0` uniformly means *no deadline* — the connect protocol
  // drops the option (see `protocolParity.test.ts`), so the in-memory one must
  // neither enforce it nor put it on the call context, or a zero would turn
  // every call into an instant `deadline_exceeded`.
  it("treats a non-positive timeoutMs as no deadline", async () => {
    const remaining: Array<number | undefined> = [];
    const observe = (context: GrpcServer.CallContext) =>
      Effect.sync(() => remaining.push(context.remainingTimeoutMs())).pipe(
        Effect.andThen(Effect.sleep(20)),
        Effect.as(context.method.kind),
      );
    const result = await run(
      {
        get: (_request, context) => observe(context),
        watch: (_request, context) => Stream.fromEffect(observe(context)),
        upload: (_requests, context) => observe(context),
        chat: (_requests, context) => Stream.fromEffect(observe(context)),
      },
      (client) =>
        Effect.all([
          client.get("x", { timeoutMs: 0 }),
          Stream.runCollect(client.watch("x", { timeoutMs: -1 })),
          client.upload(Stream.empty, { timeoutMs: 0 }),
          Stream.runCollect(client.chat(Stream.empty, { timeoutMs: 0 })),
        ]),
    );

    expect(result).toEqual([
      "unary",
      ["server_streaming"],
      "client_streaming",
      ["bidi_streaming"],
    ]);
    expect(remaining).toEqual([undefined, undefined, undefined, undefined]);
  });

  it("terminates the handler when the caller interrupts", async () => {
    const observed = await run({ get: () => Effect.never }, (client) =>
      Effect.gen(function* () {
        const interrupted = yield* Deferred.make<boolean>();
        const fiber = yield* client.get("x").pipe(
          Effect.onInterrupt(() => Deferred.succeed(interrupted, true)),
          Effect.forkChild,
        );
        yield* Effect.yieldNow;
        yield* Fiber.interrupt(fiber);
        return yield* Deferred.await(interrupted);
      }),
    );

    expect(observed).toBe(true);
  });

  it("replays the caller's original error while the handler observes cancelled", async () => {
    const boom = new Error("source boom");
    let handlerSaw: GrpcStatusError.GrpcStatusError | undefined;

    const error = await run(
      {
        upload: (requests) =>
          Stream.runDrain(requests).pipe(
            Effect.as("done"),
            Effect.tapError((error) =>
              Effect.sync(() => {
                handlerSaw = error;
              }),
            ),
          ),
      },
      (client) =>
        Effect.flip(
          client.upload(
            Stream.make("1").pipe(Stream.concat(Stream.fail(boom))),
          ),
        ),
    );

    expect(error).toBe(boom);
    expect(handlerSaw?.code).toBe("cancelled");
  });

  it("replays the caller's original error when streaming handlers recover", async () => {
    const boom = new Error("source boom");
    const failures = await run(
      {
        upload: (requests) =>
          Stream.runDrain(requests).pipe(
            Effect.as("done"),
            Effect.catch(() => Effect.succeed("recovered")),
          ),
        chat: (requests) =>
          requests.pipe(Stream.catch(() => Stream.make("recovered"))),
      },
      (client) =>
        Effect.all([
          Effect.flip(client.upload(Stream.fail(boom))),
          Effect.flip(Stream.runCollect(client.chat(Stream.fail(boom)))),
        ]),
    );

    expect(failures).toEqual([boom, boom]);
  });

  it("constructs handlers lazily, after metadata validation", async () => {
    const constructed = counter();
    const reserved = { metadata: [["x-effect-grpc-foo", "bar"]] as const };

    const result = await run(
      {
        get: () => {
          Effect.runSync(constructed.increment);
          return Effect.succeed("get");
        },
        watch: () => {
          Effect.runSync(constructed.increment);
          return Stream.make("watch");
        },
      },
      (client) => {
        const get = client.get("x", reserved);
        const watch = client.watch("x", reserved);
        const afterConstruction = constructed.count;
        return Effect.all([
          Effect.flip(get),
          Effect.flip(Stream.runDrain(watch)),
        ]).pipe(
          Effect.map((errors) => ({
            afterConstruction,
            afterValidation: constructed.count,
            codes: errors.map((error) => error.code),
          })),
        );
      },
    );

    expect(result).toEqual({
      afterConstruction: 0,
      afterValidation: 0,
      codes: ["invalid_argument", "invalid_argument"],
    });
  });

  it("keeps source-failure capture execution-local across re-runs", async () => {
    const boom = new Error("first-run boom");
    const runs = Effect.runSync(Ref.make(0));

    // One effect run twice: the request stream fails only on the first run.
    // A shared (non-execution-local) failure capture would poison the second.
    const call = withClient(
      {
        upload: (requests) => Stream.runDrain(requests).pipe(Effect.as("done")),
      },
      (client) =>
        client.upload(
          Stream.unwrap(
            Ref.updateAndGet(runs, (n) => n + 1).pipe(
              Effect.map((n) => (n === 1 ? Stream.fail(boom) : Stream.empty)),
            ),
          ),
        ),
    );

    expect(await Effect.runPromise(Effect.flip(call))).toBe(boom);
    expect(await Effect.runPromise(call)).toBe("done");
  });

  it("finalizes the handler stream when a bidi consumer stops early", async () => {
    const finalized = counter();
    const first = await run(
      {
        chat: () =>
          Stream.make("a").pipe(
            Stream.concat(Stream.never),
            Stream.ensuring(finalized.increment),
          ),
      },
      (client) =>
        Stream.runCollect(client.chat(Stream.empty).pipe(Stream.take(1))),
    );

    expect(first).toEqual(["a"]);
    expect(finalized.count).toBe(1);
  });
});

describe("GrpcClient.layerProtocolConnect", () => {
  it("maps synchronous server and bidi transport throws to typed status errors", async () => {
    const transport = {
      stream() {
        throw new ConnectError("transport unavailable", Code.Unavailable);
      },
    } as unknown as Transport;

    const errors = await Effect.runPromise(
      TestClient.use((client) =>
        Effect.all([
          Effect.flip(Stream.runDrain(client.watch("x"))),
          Effect.flip(Stream.runDrain(client.chat(Stream.empty))),
        ]),
      ).pipe(
        Effect.provide(
          TestClient.layer.pipe(
            Layer.provide(GrpcClient.layerProtocolConnect({ transport })),
          ),
        ),
      ),
    );

    expect(errors.map((error) => error.code)).toEqual([
      "unavailable",
      "unavailable",
    ]);
  });
});

describe("GrpcClient.metadataInterceptor", () => {
  it("adds metadata as defaults, lets per-call win, and re-reads per call", async () => {
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const token = yield* Ref.make("t1");
        const interceptor = yield* GrpcClient.metadataInterceptor(
          Ref.get(token).pipe(
            Effect.map((t) => [["authorization", `Bearer ${t}`]] as const),
          ),
        );

        const invoke = (header: Headers) =>
          Effect.promise(async () => {
            const next = ((req: { header: Headers }) =>
              Promise.resolve(req)) as unknown as Parameters<
              typeof interceptor
            >[0];
            await interceptor(next)({ header } as never);
            return header.get("authorization");
          });

        const fresh = yield* invoke(new Headers());
        const perCall = yield* invoke(
          new Headers({ authorization: "Bearer explicit" }),
        );
        yield* Ref.set(token, "t2");
        const rotated = yield* invoke(new Headers());
        return { fresh, perCall, rotated };
      }),
    );

    expect(result).toEqual({
      fresh: "Bearer t1",
      perCall: "Bearer explicit",
      rotated: "Bearer t2",
    });
  });

  it("fails a call whose resolved metadata is unsendable with invalid_argument", async () => {
    const interceptor = await Effect.runPromise(
      GrpcClient.metadataInterceptor(
        Effect.succeed([["x-effect-grpc-reserved", "v"]] as const),
      ),
    );
    const next = (() => Promise.reject(new Error("sent"))) as never;

    await expect(
      interceptor(next)({ header: new Headers() } as never),
    ).rejects.toMatchObject({ code: Code.InvalidArgument });
  });
});
