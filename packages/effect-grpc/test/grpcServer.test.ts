import {
  Cause,
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Scope,
  Stream,
} from "effect";
import { describe, expect, it } from "vitest";

import * as GrpcNodeClient from "../src/GrpcNodeClient.js";
import * as GrpcNodeServer from "../src/GrpcNodeServer.js";
import * as GrpcServer from "../src/GrpcServer.js";
import * as GrpcStatusError from "../src/GrpcStatusError.js";
import {
  handlerContext,
  messages,
  serverMethods,
  settle,
} from "./support/serverHarness.js";
import {
  type Implementation,
  TestClient,
  testHandlers,
} from "./support/testService.js";

/** Builds the routes of `implementation` and calls through them via `body`. */
const serve = <A>(
  implementation: Implementation,
  body: (
    methods: Effect.Success<ReturnType<typeof serverMethods>>,
  ) => Effect.Effect<A>,
): Promise<A> =>
  Effect.runPromise(
    serverMethods(testHandlers(implementation)).pipe(Effect.flatMap(body)),
  );

describe("GrpcServer.toRoutes", () => {
  it("completes unary calls with the decoded request and the call's metadata", async () => {
    const result = await serve(
      {
        get: (request, { metadata }) =>
          Effect.succeed(`${request}:${metadata[0]?.[1]}`),
      },
      ({ get }) =>
        settle(
          get({ value: "1" }, handlerContext({ headers: { "x-demo": "42" } })),
        ),
    );

    expect(result).toEqual({ values: [{ value: "1:42" }] });
  });

  it("maps a unary handler failure to its status", async () => {
    const result = await serve(
      { get: () => Effect.fail(GrpcStatusError.notFound("missing")) },
      ({ get }) => settle(get({ value: "1" }, handlerContext())),
    );

    expect(result.error).toMatchObject({
      code: "not_found",
      message: "missing",
    });
  });

  // The codec's error policy as connect sees it: a request it rejects is the
  // caller's fault, a response it rejects is ours. One row per place a
  // conversion happens; the codes per direction are pinned in
  // `grpcService.test.ts`.
  it.each([
    {
      name: "an undecodable request",
      method: "get",
      request: () => ({ value: 42 }),
      expected: {
        code: "invalid_argument",
        message: "Invalid gRPC request payload",
      },
    },
    {
      name: "an undecodable streamed request",
      method: "upload",
      request: () => messages(42),
      expected: {
        code: "invalid_argument",
        message: "Invalid gRPC request payload",
      },
    },
    {
      name: "an unencodable streamed response",
      method: "watch",
      request: () => ({ value: "1" }),
      expected: { code: "internal", message: "Invalid gRPC response payload" },
    },
  ])(
    "fails $name with a typed status",
    async ({ method, request, expected }) => {
      const result = await serve(
        {
          get: Effect.succeed,
          upload: (requests) =>
            Stream.runDrain(requests).pipe(Effect.as("done")),
          // The one way to hand the codec a value its schema rejects is to
          // break the handler's type.
          watch: () => Stream.make(42 as never),
        },
        (methods) => settle(methods[method]!(request(), handlerContext())),
      );

      expect(result.error).toMatchObject(expected);
    },
  );

  it("streams server-streaming responses, then a mid-stream failure", async () => {
    const result = await serve(
      {
        watch: (request) =>
          Stream.make(`${request}-1`, `${request}-2`).pipe(
            Stream.concat(
              Stream.fail(GrpcStatusError.unavailable("stream broke")),
            ),
          ),
      },
      ({ watch }) => settle(watch({ value: "7" }, handlerContext())),
    );

    expect(result.values).toEqual([{ value: "7-1" }, { value: "7-2" }]);
    expect(result.error).toMatchObject({
      code: "unavailable",
      message: "stream broke",
    });
  });

  it("interrupts the server-streaming handler when the call is aborted", async () => {
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const interrupted = yield* Deferred.make<boolean>();
        const { watch } = yield* serverMethods(
          testHandlers({
            watch: () =>
              Stream.make("1").pipe(
                Stream.concat(
                  Stream.fromEffect(
                    Effect.never.pipe(
                      Effect.onInterrupt(() =>
                        Deferred.succeed(interrupted, true),
                      ),
                    ),
                  ),
                ),
              ),
          }),
        );
        const abort = new AbortController();

        const received = yield* Effect.promise(async () => {
          const iterator = watch(
            { value: "x" },
            handlerContext({ signal: abort.signal }),
          )[Symbol.asyncIterator]();
          const first = await iterator.next();
          // Leave a pull pending on the never-ending handler, then abort the
          // call the way connect-node surfaces a client cancellation. The
          // pending pull must settle and the handler fiber be interrupted.
          const pending = iterator.next();
          await new Promise((resolve) => setTimeout(resolve, 10));
          abort.abort();
          const end = await pending;
          return { first: first.value, endDone: end.done };
        });
        return { received, interrupted: yield* Deferred.await(interrupted) };
      }),
    );

    expect(result).toEqual({
      received: { first: { value: "1" }, endDone: true },
      interrupted: true,
    });
  });

  it("bridges client-streaming requests to the handler", async () => {
    const result = await serve(
      {
        upload: (requests) =>
          Stream.runCollect(requests).pipe(
            Effect.map((values) => values.join(",")),
          ),
      },
      ({ upload }) => settle(upload(messages("1", "2"), handlerContext())),
    );

    expect(result).toEqual({ values: [{ value: "1,2" }] });
  });

  // Regression pin for the request-stream teardown hang: connect's request
  // iterable queues a `return()` issued while a `next()` is pending until
  // that pull settles. A handler that stops consuming mid-pull (here via
  // `Effect.timeoutOrElse`) while the client is connected but idle must still
  // complete — before the fix the call never settled and the server could not
  // enforce its own timeout.
  it("lets a handler abandon the request stream mid-pull while the client is idle", async () => {
    // connect's strict-queueing semantics for an idle client: the first
    // message arrives, the next pull stays pending forever, and a return()
    // issued behind it never settles.
    const idleRequests: AsyncIterable<unknown> = {
      [Symbol.asyncIterator]: () => {
        let first = true;
        return {
          next: () => {
            if (first) {
              first = false;
              return Promise.resolve({ done: false, value: { value: "1" } });
            }
            return new Promise<IteratorResult<unknown>>(() => {});
          },
          return: () => new Promise<IteratorResult<unknown>>(() => {}),
        };
      },
    };

    const result = await serve(
      {
        upload: (requests) =>
          Stream.runDrain(requests).pipe(
            Effect.as("drained"),
            Effect.timeoutOrElse({
              duration: 50,
              orElse: () => Effect.succeed("timed out"),
            }),
          ),
      },
      ({ upload }) => settle(upload(idleRequests, handlerContext())),
    );

    expect(result).toEqual({ values: [{ value: "timed out" }] });
  });

  it("bridges bidi streams and maps a mid-stream handler failure", async () => {
    const result = await serve(
      {
        chat: (requests) =>
          Stream.mapEffect(requests, (request) =>
            request === "boom"
              ? Effect.fail(GrpcStatusError.notFound("boom"))
              : Effect.succeed(request),
          ),
      },
      ({ chat }) => settle(chat(messages("1", "boom"), handlerContext())),
    );

    expect(result.values).toEqual([{ value: "1" }]);
    expect(result.error).toMatchObject({ code: "not_found", message: "boom" });
  });

  it("rejects two handlers for the same service", async () => {
    const exit = await Effect.runPromise(
      Effect.exit(GrpcServer.toRoutes([testHandlers({}), testHandlers({})])),
    );

    expect(Exit.isFailure(exit)).toBe(true);
    expect(String(exit)).toContain(
      "Duplicate gRPC service: test.v1.TestService",
    );
  });
});

describe("GrpcNodeServer.make", () => {
  interface Pool {
    released: boolean;
  }
  const Pool = Context.Service<Pool>("effect-grpc-test/Pool");

  // Handler requirements flow out of the server layer, so providing them to
  // it keeps them alive exactly as long as the server.
  it("keeps a dependency provided to the server live until shutdown", async () => {
    const events: Array<string> = [];
    const poolLayer = Layer.effect(
      Pool,
      Effect.acquireRelease(
        Effect.sync((): Pool => {
          events.push("acquire");
          return { released: false };
        }),
        (pool) =>
          Effect.sync(() => {
            pool.released = true;
            events.push("release");
          }),
      ),
    );

    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const { port } = yield* GrpcNodeServer.make({
          host: "127.0.0.1",
          port: 0,
          services: [
            testHandlers({
              get: () =>
                Effect.map(Effect.service(Pool), (pool) =>
                  pool.released ? "released" : "live",
                ),
            }),
          ],
        });
        const response = yield* TestClient.use((client) =>
          client.get("x"),
        ).pipe(
          Effect.provide(
            TestClient.layer.pipe(
              Layer.provide(
                GrpcNodeClient.layerProtocol({
                  baseUrl: `http://127.0.0.1:${port}`,
                }),
              ),
            ),
          ),
        );
        return { response, duringCall: [...events] };
      }).pipe(Effect.scoped, Effect.provide(poolLayer)),
    );

    expect(result).toEqual({ response: "live", duringCall: ["acquire"] });
    expect(events).toEqual(["acquire", "release"]);
  });

  it("releases the server when startup is interrupted", async () => {
    const exit = await Effect.runPromise(
      Effect.gen(function* () {
        const fiber = yield* GrpcNodeServer.make({
          host: "127.0.0.1",
          port: 0,
          services: [testHandlers({})],
        }).pipe(Effect.scoped, Effect.forkChild({ startImmediately: true }));
        yield* Fiber.interrupt(fiber);
        return yield* Fiber.await(fiber);
      }),
    );

    expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(
      true,
    );
  });

  it("ends calls still open when the shutdown timeout passes", async () => {
    const callFailed = await Effect.runPromise(
      Effect.gen(function* () {
        const started = yield* Deferred.make<void>();
        const finalized = yield* Deferred.make<void>();
        const scope = yield* Scope.make();
        const { port } = yield* GrpcNodeServer.make({
          host: "127.0.0.1",
          port: 0,
          shutdownTimeoutMs: 50,
          services: [
            testHandlers({
              watch: () =>
                Stream.unwrap(
                  Effect.as(Deferred.succeed(started, undefined), Stream.never),
                ).pipe(Stream.ensuring(Deferred.succeed(finalized, undefined))),
            }),
          ],
        }).pipe(Scope.provide(scope));
        const call = yield* TestClient.use((client) =>
          Stream.runDrain(client.watch("x")),
        ).pipe(
          Effect.provide(
            TestClient.layer.pipe(
              Layer.provide(
                GrpcNodeClient.layerProtocol({
                  baseUrl: `http://127.0.0.1:${port}`,
                }),
              ),
            ),
          ),
          Effect.exit,
          Effect.forkChild,
        );
        yield* Deferred.await(started);

        yield* Scope.close(scope, Exit.void);
        const exit = yield* Fiber.join(call).pipe(Effect.timeout("2 seconds"));
        yield* Deferred.await(finalized).pipe(Effect.timeout("2 seconds"));
        return Exit.isFailure(exit);
      }),
    );

    expect(callFailed).toBe(true);
  });
});
