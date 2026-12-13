import { createContextKey, createContextValues } from "@connectrpc/connect";
import type { HandlerContext } from "@connectrpc/connect";
import { Deferred, Effect, Layer, Result, Stream } from "effect";
import { describe, expect, it } from "vitest";

import * as GrpcClient from "../src/GrpcClient.js";
import * as GrpcServer from "../src/GrpcServer.js";
import type { MethodKind } from "../src/GrpcService.js";
import {
  handlerContext,
  messages,
  serverMethods,
  settle,
} from "./support/serverHarness.js";
import {
  TestClient,
  TestService,
  testHandlers,
} from "./support/testService.js";

const requestIdKey = createContextKey<string | undefined>(undefined, {
  description: "request id",
});

/**
 * Serves `method` with a handler that runs `observe` on its call context and
 * answers "ok", then returns a function making one call with a given connect
 * context — a message or a request stream, whichever the kind takes.
 */
const callWith = (
  method: keyof typeof TestService.methods,
  observe: (context: GrpcServer.CallContext) => Effect.Effect<void>,
) => {
  const ok = (context: GrpcServer.CallContext) =>
    observe(context).pipe(Effect.as("ok"));
  const kind: MethodKind = TestService.methods[method].kind;
  return serverMethods(
    testHandlers({
      get: (_request, context) => ok(context),
      watch: (_request, context) => Stream.fromEffect(ok(context)),
      upload: (_requests, context) => ok(context),
      chat: (_requests, context) => Stream.fromEffect(ok(context)),
    }),
  ).pipe(
    Effect.map(
      (methods) => (context: HandlerContext) =>
        settle(
          methods[method]!(
            kind === "unary" || kind === "server_streaming"
              ? { value: "1" }
              : messages("1"),
            context,
          ),
        ),
    ),
  );
};

describe("GrpcServer.CallContext", () => {
  it.each(["get", "watch", "upload", "chat"] as const)(
    "delivers method identity, metadata, the call signal and typed values to %s",
    async (name) => {
      const context = handlerContext({
        headers: new Headers({ "X-Demo": "42" }),
        values: createContextValues().set(requestIdKey, "req-1"),
      });

      const seen = await Effect.runPromise(
        Effect.gen(function* () {
          const seen = yield* Deferred.make<GrpcServer.CallContext>();
          const call = yield* callWith(name, (context) =>
            Deferred.succeed(seen, context),
          );
          yield* call(context);
          return yield* Deferred.await(seen);
        }),
      );

      const { kind, name: fullName } = TestService.methods[name];
      expect(seen.method).toEqual({ name: fullName, kind });
      expect(seen.metadata).toEqual([["x-demo", "42"]]);
      expect(seen.signal).toBe(context.signal);
      expect(seen.getContextValue(requestIdKey)).toBe("req-1");
    },
  );

  it("reads the remaining deadline live, clamping an elapsed budget to zero", async () => {
    let remaining: number | undefined = 1_000;
    const reads: Array<number | undefined> = [];

    await Effect.runPromise(
      Effect.gen(function* () {
        const call = yield* callWith("get", (context) =>
          Effect.sync(() => {
            reads.push(context.remainingTimeoutMs());
            remaining = 250;
            reads.push(context.remainingTimeoutMs());
            remaining = -5;
            reads.push(context.remainingTimeoutMs());
          }),
        );
        yield* call(handlerContext({ timeoutMs: () => remaining }));
        yield* call(handlerContext());
      }),
    );

    expect(reads).toEqual([1_000, 250, 0, undefined, undefined, undefined]);
  });

  it("answers an unset key with its default and keeps same-description keys apart", async () => {
    const keyA = createContextKey("a-default", { description: "shared" });
    const keyB = createContextKey("b-default", { description: "shared" });
    let read: unknown;

    await Effect.runPromise(
      Effect.gen(function* () {
        const call = yield* callWith("get", (context) =>
          Effect.sync(() => {
            read = {
              a: context.getContextValue(keyA),
              b: context.getContextValue(keyB),
              requestId: context.getContextValue(requestIdKey),
            };
          }),
        );
        yield* call(
          handlerContext({ values: createContextValues().set(keyA, "a-set") }),
        );
      }),
    );

    expect(read).toEqual({ a: "a-set", b: "b-default", requestId: undefined });
  });

  it("keeps concurrent calls' stores, signals, metadata and budgets apart", async () => {
    const first = handlerContext({
      headers: { "x-call": "first" },
      timeoutMs: () => 100,
      values: createContextValues().set(requestIdKey, "req-first"),
    });
    const second = handlerContext({
      headers: { "x-call": "second" },
      timeoutMs: () => 200,
      values: createContextValues().set(requestIdKey, "req-second"),
    });
    const contexts: Array<GrpcServer.CallContext> = [];

    await Effect.runPromise(
      Effect.gen(function* () {
        // Both handlers observe their context, then wait for each other
        // before completing, so the two calls are provably in flight at once.
        const arrived = yield* Deferred.make<void>();
        const call = yield* callWith("watch", (context) =>
          Effect.gen(function* () {
            if (contexts.push(context) === 2) {
              yield* Deferred.succeed(arrived, undefined);
            }
            yield* Deferred.await(arrived);
          }),
        );
        yield* Effect.all([call(first), call(second)], {
          concurrency: "unbounded",
        });
      }),
    );

    const byId = (id: string) =>
      contexts.find((context) => context.getContextValue(requestIdKey) === id)!;
    expect(byId("req-first").signal).toBe(first.signal);
    expect(byId("req-second").signal).toBe(second.signal);
    expect(byId("req-first").metadata).toEqual([["x-call", "first"]]);
    expect(byId("req-second").metadata).toEqual([["x-call", "second"]]);
    expect(byId("req-first").remainingTimeoutMs()).toBe(100);
    expect(byId("req-second").remainingTimeoutMs()).toBe(200);
  });

  it("lets nothing survive from one call into the next", async () => {
    const reads: Array<unknown> = [];

    await Effect.runPromise(
      Effect.gen(function* () {
        const call = yield* callWith("get", (context) =>
          Effect.sync(() => {
            reads.push({
              requestId: context.getContextValue(requestIdKey),
              metadata: context.metadata,
              remaining: context.remainingTimeoutMs(),
            });
          }),
        );
        yield* call(
          handlerContext({
            headers: { "x-call": "primed" },
            timeoutMs: () => 50,
            values: createContextValues().set(requestIdKey, "req-primed"),
          }),
        );
        yield* call(handlerContext());
      }),
    );

    expect(reads).toEqual([
      {
        requestId: "req-primed",
        metadata: [["x-call", "primed"]],
        remaining: 50,
      },
      { requestId: undefined, metadata: [], remaining: undefined },
    ]);
  });
});

describe("GrpcServer.forwardDeadline", () => {
  const forward = (
    remaining: number | undefined,
    options?: Parameters<typeof GrpcServer.forwardDeadline>[1],
  ) =>
    Effect.runPromise(
      Effect.result(
        GrpcServer.forwardDeadline(
          { remainingTimeoutMs: () => remaining },
          options,
        ),
      ),
    );

  it.each([
    ["passes options through when the call has no deadline", undefined, 0, 0],
    ["bounds a call that set no timeout", 400, undefined, 400],
    ["bounds a call that asked for no deadline", 400, 0, 400],
    ["caps a looser timeout", 400, 1_000, 400],
    ["keeps a tighter timeout", 400, 150, 150],
  ])("%s", async (_name, remaining, timeoutMs, expected) => {
    const metadata = [["x-demo", "1"]] as const;
    const result = await forward(
      remaining,
      timeoutMs === undefined ? { metadata } : { metadata, timeoutMs },
    );

    expect(result).toEqual(
      Result.succeed(
        expected === undefined
          ? { metadata }
          : { metadata, timeoutMs: expected },
      ),
    );
  });

  it("returns empty options for a call without a deadline or options", async () => {
    expect(await forward(undefined)).toEqual(Result.succeed({}));
  });

  it.each([0, -5])(
    "fails with deadline_exceeded once %d ms remain",
    async (remaining) => {
      const result = await forward(remaining, { timeoutMs: 1_000 });

      expect(Result.isFailure(result) && result.failure.code).toBe(
        "deadline_exceeded",
      );
    },
  );

  it("reads the remaining time each time it runs", async () => {
    let remaining = 300;
    const options = GrpcServer.forwardDeadline({
      remainingTimeoutMs: () => remaining,
    });

    const first = await Effect.runPromise(options);
    remaining = 120;
    const second = await Effect.runPromise(options);

    expect([first.timeoutMs, second.timeoutMs]).toEqual([300, 120]);
  });

  it("bounds a downstream call by the deadline of the call being served", async () => {
    // The downstream service answers with the deadline it was called under.
    const downstream = TestClient.layerTest({
      get: (_request, context) =>
        Effect.succeed(String(context.remainingTimeoutMs())),
    });
    const upstream = GrpcClient.layerProtocolInMemory(
      testHandlers({
        get: (request, context) =>
          GrpcServer.forwardDeadline(context).pipe(
            Effect.flatMap((options) =>
              TestClient.use((client) => client.get(request, options)),
            ),
          ),
      }),
    ).pipe(Layer.provide(downstream));

    const [bounded, unbounded] = await Effect.runPromise(
      GrpcClient.make(TestService).pipe(
        Effect.flatMap((client) =>
          Effect.all([client.get("x", { timeoutMs: 5_000 }), client.get("x")]),
        ),
        Effect.provide(upstream),
      ),
    );

    expect(Number(bounded)).toBeGreaterThan(0);
    expect(Number(bounded)).toBeLessThanOrEqual(5_000);
    expect(unbounded).toBe("undefined");
  });
});
