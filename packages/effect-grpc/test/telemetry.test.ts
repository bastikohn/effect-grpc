import type { Transport } from "@connectrpc/connect";
import { Code, ConnectError } from "@connectrpc/connect";
import {
  Cause,
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Metric,
  Option,
  Stream,
} from "effect";
import * as Tracer from "effect/Tracer";
import { describe, expect, it } from "vitest";

import * as GrpcClient from "../src/GrpcClient.js";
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
  TestService,
  testHandlers,
} from "./support/testService.js";

const TRACEPARENT_PATTERN = /^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$/;

/** Span names and `rpc.method` are the method's full name. */
const GET = TestService.methods.get.name;
const WATCH = TestService.methods.watch.name;
const UPLOAD = TestService.methods.upload.name;
const CHAT = TestService.methods.chat.name;

type Call = (
  client: GrpcClient.Client<typeof TestService>,
) => Effect.Effect<unknown, GrpcStatusError.GrpcStatusError>;

const externalParent = Tracer.externalSpan({
  traceId: "0123456789abcdef0123456789abcdef",
  spanId: "0123456789abcdef",
  sampled: true,
});

describe("client telemetry", () => {
  it("records semconv span attributes, injects trace headers, and observes duration on unary success", async () => {
    const telemetry = makeTestTelemetry();
    const { transport, headers } = fakeTransport({ unary: () => "ok" });

    const result = await Effect.runPromise(
      telemetry.provide(
        Effect.gen(function* () {
          const response = yield* TestClient.use((client) => client.get("x"));
          const metrics = yield* Metric.snapshot;
          return { response, metrics };
        }).pipe(
          Effect.withParentSpan(externalParent),
          Effect.provide(clientLayer(transport)),
        ),
      ),
    );

    expect(result.response).toBe("ok");
    const span = telemetry.expectSpan(GET);
    expect(span.kind).toBe("client");
    expect(span.attributes.get("rpc.system.name")).toBe("grpc");
    expect(span.attributes.get("rpc.method")).toBe("test.v1.TestService/Get");
    expect(span.attributes.get("server.address")).toBe("api.example.com");
    expect(span.attributes.get("server.port")).toBe(8443);
    expect(span.attributes.get("rpc.response.status_code")).toBe("OK");
    expect(span.attributes.get("error.type")).toBeUndefined();
    expect(spanEndExit(span)._tag).toBe("Success");

    const traceparent = headers[0]?.get("traceparent");
    expect(traceparent).toBe(`00-${span.traceId}-${span.spanId}-01`);
    expect(span.traceId).toBe(externalParent.traceId);

    expectDuration(
      result.metrics,
      "rpc.client.call.duration",
      {
        unit: "s",
        "rpc.system.name": "grpc",
        "rpc.method": "test.v1.TestService/Get",
        "server.address": "api.example.com",
        "server.port": "8443",
        "rpc.response.status_code": "OK",
      },
      true,
    );
  });

  // Every streaming shape carries the same span, status, metrics and trace
  // headers as the unary shape above.
  it.each<{ name: string; call: Call; expected: unknown }>([
    {
      name: WATCH,
      call: (client) => Stream.runCollect(client.watch("x")),
      expected: ["1", "2"],
    },
    {
      name: UPLOAD,
      call: (client) => client.upload(Stream.make("1", "2")),
      expected: "2",
    },
    {
      name: CHAT,
      call: (client) => Stream.runCollect(client.chat(Stream.make("1", "2"))),
      expected: ["1", "2"],
    },
  ])(
    "forwards trace headers and records OK for $name",
    async ({ name, call, expected }) => {
      const telemetry = makeTestTelemetry();
      const { transport, headers } = fakeTransport({
        stream: async function* (input) {
          if (name === WATCH) {
            yield { value: "1" };
            yield { value: "2" };
          } else if (name === UPLOAD) {
            let count = 0;
            for await (const _ of input) count++;
            yield { value: String(count) };
          } else {
            for await (const request of input) yield request;
          }
        },
      });

      const result = await Effect.runPromise(
        telemetry.provide(
          Effect.gen(function* () {
            const response = yield* TestClient.use(call);
            const metrics = yield* Metric.snapshot;
            return { response, metrics };
          }).pipe(
            Effect.withParentSpan(externalParent),
            Effect.provide(clientLayer(transport)),
          ),
        ),
      );

      expect(result.response).toEqual(expected);
      expect(headers[0]?.get("traceparent")).toMatch(TRACEPARENT_PATTERN);
      const span = telemetry.expectSpan(name);
      expect(span.kind).toBe("client");
      expect(span.attributes.get("rpc.method")).toBe(name);
      expect(span.attributes.get("rpc.response.status_code")).toBe("OK");
      expectDuration(result.metrics, "rpc.client.call.duration", {
        "rpc.system.name": "grpc",
        "rpc.method": name,
        "rpc.response.status_code": "OK",
      });
    },
  );

  it.each([
    {
      shape: "unary",
      name: GET,
      transport: {
        unary: () => {
          throw new ConnectError("missing", Code.NotFound);
        },
      },
      call: (client: GrpcClient.Client<typeof TestService>) => client.get("x"),
    },
    {
      shape: "client-streaming",
      name: UPLOAD,
      transport: {
        stream: () => {
          throw new ConnectError("missing", Code.NotFound);
        },
      },
      call: (client: GrpcClient.Client<typeof TestService>) =>
        client.upload(Stream.make("1")),
    },
  ])(
    "records the status code and error.type on $shape failure",
    async ({ name, transport, call }) => {
      const telemetry = makeTestTelemetry();

      const result = await Effect.runPromise(
        telemetry.provide(
          Effect.gen(function* () {
            const error = yield* Effect.flip(TestClient.use(call));
            const metrics = yield* Metric.snapshot;
            return { error, metrics };
          }).pipe(
            Effect.provide(clientLayer(fakeTransport(transport).transport)),
          ),
        ),
      );

      expect(result.error).toMatchObject({ code: "not_found" });
      const span = telemetry.expectSpan(name);
      expect(span.attributes.get("rpc.response.status_code")).toBe("NOT_FOUND");
      expect(span.attributes.get("error.type")).toBe("NOT_FOUND");
      expect(spanEndExit(span)._tag).toBe("Failure");
      expectDuration(result.metrics, "rpc.client.call.duration", {
        "rpc.method": name,
        "rpc.response.status_code": "NOT_FOUND",
        "error.type": "NOT_FOUND",
      });
    },
  );

  it("ends the client span as an error when a unary call is interrupted", async () => {
    const telemetry = makeTestTelemetry();
    const { transport } = fakeTransport({
      unary: (_header, signal) =>
        new Promise((_resolve, reject) => {
          signal?.addEventListener(
            "abort",
            () => reject(new ConnectError("cancelled", Code.Canceled)),
            { once: true },
          );
        }),
    });

    await Effect.runPromise(
      telemetry.provide(
        Effect.gen(function* () {
          const fiber = yield* TestClient.use((client) => client.get("x")).pipe(
            Effect.forkChild,
          );
          // Let the call reach the in-flight transport request.
          yield* Effect.sleep(10);
          yield* Fiber.interrupt(fiber);
        }).pipe(Effect.provide(clientLayer(transport))),
      ),
    );

    const span = telemetry.expectSpan(GET);
    expect(span.attributes.get("rpc.response.status_code")).toBe("CANCELLED");
    expect(span.attributes.get("error.type")).toBe("CANCELLED");
    // Interruption must not end the span with an interrupt-only exit, which
    // exporters map to OK; per semconv a CANCELLED client span is an error.
    // An interrupted exit is also `Failure`, so assert the cause carries a
    // real failure — the distinction the OTLP exporter makes.
    const exit = spanEndExit(span);
    expect(exit._tag).toBe("Failure");
    if (exit._tag === "Failure") {
      expect(Cause.hasInterruptsOnly(exit.cause)).toBe(false);
    }
  });

  it("records CANCELLED when the consumer stops a bidi stream early", async () => {
    const telemetry = makeTestTelemetry();
    const { transport } = fakeTransport({
      stream: async function* (input) {
        for await (const request of input) yield request;
      },
    });

    const result = await Effect.runPromise(
      telemetry.provide(
        Effect.gen(function* () {
          const responses = yield* TestClient.use((client) =>
            client
              .chat(Stream.make("1", "2", "3"))
              .pipe(Stream.take(1), Stream.runCollect),
          );
          const metrics = yield* Metric.snapshot;
          return { responses, metrics };
        }).pipe(Effect.provide(clientLayer(transport))),
      ),
    );

    expect(result.responses).toEqual(["1"]);
    const span = telemetry.expectSpan(CHAT);
    expect(span.attributes.get("rpc.response.status_code")).toBe("CANCELLED");
    // The stream scope closes successfully on an early consumer close, but
    // per semconv the CANCELLED client span must still end as an error.
    expect(spanEndExit(span)._tag).toBe("Failure");
    expectDuration(result.metrics, "rpc.client.call.duration", {
      "rpc.method": CHAT,
      "rpc.response.status_code": "CANCELLED",
      "error.type": "CANCELLED",
    });
  });

  // `URL` normalizes a scheme's default port away, so `baseUrl` alone cannot
  // be trusted for `server.port` — it must fall back to the scheme.
  it.each([
    { address: "https://api.example.com:443", port: 443 },
    { address: "https://api.example.com", port: 443 },
    { address: "https://api.example.com:8443", port: 8443 },
    { address: "http://api.example.com", port: 80 },
  ])("reports server.port $port for $address", async ({ address, port }) => {
    const telemetry = makeTestTelemetry();
    const { transport } = fakeTransport({ unary: () => "ok" });

    const metrics = await Effect.runPromise(
      telemetry.provide(
        TestClient.use((client) => client.get("x")).pipe(
          Effect.andThen(Metric.snapshot),
          Effect.provide(clientLayer(transport, new URL(address))),
        ),
      ),
    );

    const span = telemetry.expectSpan(GET);
    expect(span.attributes.get("server.address")).toBe("api.example.com");
    expect(span.attributes.get("server.port")).toBe(port);
    expectDuration(metrics, "rpc.client.call.duration", {
      "server.address": "api.example.com",
      "server.port": String(port),
    });
  });

  // `serverAddress` is a telemetry-only override, unconstrained by scheme, and
  // `layerProtocolConnect` never sees a `baseUrl` at all — so the address can
  // be a non-special URL, whose `hostname` is `""`. Reporting that blank
  // would hand exporters a present-but-empty `server.address`.
  it("reports the whole URL as server.address for a scheme without a hostname", async () => {
    const telemetry = makeTestTelemetry();
    const { transport } = fakeTransport({ unary: () => "ok" });

    const metrics = await Effect.runPromise(
      telemetry.provide(
        TestClient.use((client) => client.get("x")).pipe(
          Effect.andThen(Metric.snapshot),
          Effect.provide(
            clientLayer(transport, new URL("unix:/var/run/grpc.sock")),
          ),
        ),
      ),
    );

    const span = telemetry.expectSpan(GET);
    expect(span.attributes.get("server.address")).toBe(
      "unix:/var/run/grpc.sock",
    );
    // No default port for a scheme `URL` does not special-case.
    expect(span.attributes.get("server.port")).toBeUndefined();
    const duration = expectDuration(metrics, "rpc.client.call.duration", {
      "server.address": "unix:/var/run/grpc.sock",
    });
    expect(duration.attributes?.["server.port"]).toBeUndefined();
  });

  it.each([
    ["traceparent", "00-11111111111111111111111111111111-2222222222222222-01"],
    ["b3", "11111111111111111111111111111111-2222222222222222-1"],
  ])("leaves caller-provided %s propagation alone", async (key, provided) => {
    const telemetry = makeTestTelemetry();
    const { transport, headers } = fakeTransport({ unary: () => "ok" });

    await Effect.runPromise(
      telemetry.provide(
        TestClient.use((client) =>
          client.get("x", { metadata: [[key, provided]] }),
        ).pipe(Effect.provide(clientLayer(transport))),
      ),
    );

    expect([headers[0]?.get("traceparent"), headers[0]?.get("b3")]).toEqual(
      key === "traceparent" ? [provided, null] : [null, provided],
    );
  });

  it("does not inject a traceparent for noop spans", async () => {
    const telemetry = makeTestTelemetry();
    const { transport, headers } = fakeTransport({ unary: () => "ok" });

    await Effect.runPromise(
      telemetry.provide(
        TestClient.use((client) => client.get("x")).pipe(
          Effect.provide(clientLayer(transport)),
          Effect.withTracerEnabled(false),
        ),
      ),
    );

    expect(headers[0]?.get("traceparent")).toBeNull();
  });
});

describe("server telemetry", () => {
  const traceId = "0af7651916cd43dd8448eb211c80319c";
  const parentSpanId = "b7ad6b7169203331";
  const incomingHeaders = { traceparent: `00-${traceId}-${parentSpanId}-01` };

  /** The connect methods serving `implementation`. */
  const serve = <R = never>(implementation: Implementation<R>) =>
    serverMethods(testHandlers(implementation));

  it("parents the unary span to the incoming traceparent and records duration", async () => {
    const telemetry = makeTestTelemetry();

    const result = await Effect.runPromise(
      telemetry.provide(
        Effect.gen(function* () {
          const { get } = yield* serve({ get: () => Effect.succeed("ok") });
          const response = yield* settle(
            get!({ value: "x" }, handlerContext({ headers: incomingHeaders })),
          );
          const metrics = yield* Metric.snapshot;
          return { response, metrics };
        }),
      ),
    );

    expect(result.response).toEqual({ values: [{ value: "ok" }] });
    const span = telemetry.expectSpan(GET);
    expect(span.kind).toBe("server");
    expect(span.attributes.get("rpc.system.name")).toBe("grpc");
    expect(span.attributes.get("rpc.method")).toBe("test.v1.TestService/Get");
    expect(span.attributes.get("rpc.response.status_code")).toBe("OK");
    expect(span.traceId).toBe(traceId);
    const parent = Option.getOrThrow(span.parent);
    expect(parent._tag).toBe("ExternalSpan");
    expect(parent.spanId).toBe(parentSpanId);

    expectDuration(
      result.metrics,
      "rpc.server.call.duration",
      {
        unit: "s",
        "rpc.system.name": "grpc",
        "rpc.method": "test.v1.TestService/Get",
        "rpc.response.status_code": "OK",
      },
      true,
    );
  });

  // Neither a missing nor a malformed parent may make the call join another
  // trace — in particular not the span current when the routes were built.
  it.each([
    { incoming: "no traceparent", headers: {} },
    {
      // Effect's propagator rejects non-lowercase hex ids.
      incoming: "a malformed traceparent",
      headers: {
        traceparent: `00-${traceId.toUpperCase()}-${parentSpanId}-01`,
      },
    },
  ])("starts a fresh trace for $incoming", async ({ headers }) => {
    const telemetry = makeTestTelemetry();

    await Effect.runPromise(
      telemetry.provide(
        Effect.gen(function* () {
          const { get } = yield* serve({
            get: () => Effect.succeed("ok"),
          }).pipe(Effect.withSpan("startup"));
          yield* settle(get!({ value: "x" }, handlerContext({ headers })));
        }),
      ),
    );

    const span = telemetry.expectSpan(GET);
    expect(span.traceId).not.toBe(traceId);
    expect(span.traceId).not.toBe(telemetry.expectSpan("startup").traceId);
    expect(Option.isNone(span.parent)).toBe(true);
  });

  it("parents downstream client calls made from a server-streaming handler", async () => {
    const telemetry = makeTestTelemetry();
    const { transport, headers } = fakeTransport({ unary: () => "ok" });

    const result = await Effect.runPromise(
      telemetry.provide(
        Effect.gen(function* () {
          const downstream = yield* Effect.provide(
            Effect.service(TestClient),
            clientLayer(transport),
          );
          // The handler fiber is spawned by the response pump; this pins the
          // pump context rehydration: the scoped server span parents the
          // downstream span.
          const { watch } = yield* serve({
            watch: () => Stream.fromEffect(downstream.get("x")),
          });
          return yield* settle(
            watch!(
              { value: "x" },
              handlerContext({ headers: incomingHeaders }),
            ),
          );
        }),
      ),
    );

    expect(result).toEqual({ values: [{ value: "ok" }] });
    expect(headers[0]?.get("traceparent")).toMatch(TRACEPARENT_PATTERN);
    const serverSpan = telemetry.expectSpan(WATCH);
    expect(serverSpan.kind).toBe("server");
    expect(serverSpan.traceId).toBe(traceId);
    const clientSpan = telemetry.expectSpan(GET);
    expect(clientSpan.kind).toBe("client");
    expect(Option.getOrThrow(clientSpan.parent).spanId).toBe(serverSpan.spanId);
  });

  // Per semconv, server spans mark only server-fault codes as errors, so the
  // failure status alone decides whether `error.type` is recorded.
  it.each([
    {
      status: "NOT_FOUND",
      errorType: undefined,
      failure: () => GrpcStatusError.notFound("missing"),
    },
    {
      status: "INTERNAL",
      errorType: "INTERNAL",
      failure: () => GrpcStatusError.internal("boom"),
    },
  ])(
    "records $status with error.type $errorType on unary failure",
    async ({ status, errorType, failure }) => {
      const telemetry = makeTestTelemetry();

      const result = await Effect.runPromise(
        telemetry.provide(
          Effect.gen(function* () {
            const { get } = yield* serve({ get: () => Effect.fail(failure()) });
            const { error } = yield* settle(
              get!({ value: "x" }, handlerContext()),
            );
            const metrics = yield* Metric.snapshot;
            return { error, metrics };
          }),
        ),
      );

      expect(result.error).toMatchObject({ message: failure().message });
      const span = telemetry.expectSpan(GET);
      expect(span.attributes.get("rpc.response.status_code")).toBe(status);
      expect(span.attributes.get("error.type")).toBe(errorType);
      const duration = expectDuration(
        result.metrics,
        "rpc.server.call.duration",
        { "rpc.method": GET, "rpc.response.status_code": status },
      );
      expect(duration.attributes?.["error.type"]).toBe(errorType);
    },
  );

  const expectCancelledSpanEnd = (
    telemetry: ReturnType<typeof makeTestTelemetry>,
    name: string,
  ) => {
    const span = telemetry.expectSpan(name);
    const end = telemetry.endState(span);
    // The status must already be on the span when it ends...
    expect(end.attributesAtEnd.get("rpc.response.status_code")).toBe(
      "CANCELLED",
    );
    // ...and nothing may be written after the end — post-end attributes are
    // exactly what real exporters drop.
    expect(end.attributesAfterEnd).toEqual([]);
    // Per semconv, `cancelled` is not a server fault.
    expect(end.attributesAtEnd.get("error.type")).toBeUndefined();
    // The span must close cleanly with the recorded status, not with an
    // interrupt-only exit (which exporters map to an attributeless close).
    expect(spanEndExit(span)._tag).toBe("Success");
  };

  // Regression pin for the client-abort span path: on abort, the connect
  // signal must interrupt only the handler body — the spanned effect has to
  // survive long enough to record `cancelled` while the span is open. The
  // OTLP exporter serializes a span inside `end()`, so a status attribute
  // written after an interrupt-torn span end never leaves the process.
  it.each([
    { name: GET, method: "get", request: () => ({ value: "1" }) },
    { name: UPLOAD, method: "upload", request: () => messages("1") },
  ] as const)(
    "records CANCELLED while the span is open when the client aborts $name",
    async ({ name, method, request }) => {
      const telemetry = makeTestTelemetry();

      const result = await Effect.runPromise(
        telemetry.provide(
          Effect.gen(function* () {
            const interrupted = yield* Deferred.make<boolean>();
            const never = () =>
              Effect.never.pipe(
                Effect.onInterrupt(() => Deferred.succeed(interrupted, true)),
              );
            const methods = yield* serve({ get: never, upload: never });
            const abort = new AbortController();
            const pending = settle(
              methods[method]!(
                request(),
                handlerContext({ signal: abort.signal }),
              ),
            );
            setTimeout(() => abort.abort(), 10);
            const { error } = yield* pending;
            const handlerInterrupted = yield* Deferred.await(interrupted);
            const metrics = yield* Metric.snapshot;
            return { error, handlerInterrupted, metrics };
          }),
        ),
      );

      expect(result.error).toMatchObject({ code: "cancelled" });
      expect(result.handlerInterrupted).toBe(true);
      expectCancelledSpanEnd(telemetry, name);
      const duration = expectDuration(
        result.metrics,
        "rpc.server.call.duration",
        { "rpc.method": name, "rpc.response.status_code": "CANCELLED" },
      );
      expect(duration.attributes?.["error.type"]).toBeUndefined();
    },
  );

  // Regression pin for the pump path: a handler stream failing with an
  // interrupt-only cause (the handler interrupting itself, not a client
  // abort) must map to CANCELLED like the effect-shaped calls do — before
  // the fix the pump squashed the cause into a generic error that mapped to
  // INTERNAL with an error span.
  it("maps a handler-side interrupt on a server stream to CANCELLED, not INTERNAL", async () => {
    const telemetry = makeTestTelemetry();

    const result = await Effect.runPromise(
      telemetry.provide(
        Effect.gen(function* () {
          const { watch } = yield* serve({
            watch: () =>
              Stream.make("1").pipe(
                Stream.concat(Stream.fromEffect(Effect.interrupt)),
              ),
          });
          const outcome = yield* settle(
            watch!({ value: "x" }, handlerContext()),
          );
          const metrics = yield* Metric.snapshot;
          return { outcome, metrics };
        }),
      ),
    );

    expect(result.outcome.values).toEqual([{ value: "1" }]);
    expect(result.outcome.error).toMatchObject({ code: "cancelled" });
    expectCancelledSpanEnd(telemetry, WATCH);
    const duration = expectDuration(
      result.metrics,
      "rpc.server.call.duration",
      { "rpc.method": WATCH, "rpc.response.status_code": "CANCELLED" },
    );
    expect(duration.attributes?.["error.type"]).toBeUndefined();
  });

  it("records mid-stream bidi failures with the failure status", async () => {
    const telemetry = makeTestTelemetry();

    const result = await Effect.runPromise(
      telemetry.provide(
        Effect.gen(function* () {
          const { chat } = yield* serve({
            chat: (requests) =>
              Stream.mapEffect(requests, (request) =>
                request === "boom"
                  ? Effect.fail(GrpcStatusError.notFound("boom"))
                  : Effect.succeed(request),
              ),
          });
          const { error } = yield* settle(
            chat!(
              messages("1", "boom"),
              handlerContext({ headers: incomingHeaders }),
            ),
          );
          const metrics = yield* Metric.snapshot;
          return { error, metrics };
        }),
      ),
    );

    expect(result.error).toMatchObject({ code: "not_found" });
    const span = telemetry.expectSpan(CHAT);
    expect(span.kind).toBe("server");
    expect(span.attributes.get("rpc.response.status_code")).toBe("NOT_FOUND");
    // Per semconv, server spans mark only server-fault codes as errors.
    expect(span.attributes.get("error.type")).toBeUndefined();
    expect(Option.getOrThrow(span.parent).traceId).toBe(traceId);
    const duration = expectDuration(
      result.metrics,
      "rpc.server.call.duration",
      { "rpc.method": CHAT, "rpc.response.status_code": "NOT_FOUND" },
    );
    expect(duration.attributes?.["error.type"]).toBeUndefined();
  });

  // `toRoutes` captures the context it is run in — typically during server
  // startup, under whatever span is current then. Handlers must still resolve
  // their build-time requirements from it, while their spans parent to the
  // per-call server span on the incoming trace, not to the startup span.
  it("keeps request-local tracing over the context captured at startup", async () => {
    const telemetry = makeTestTelemetry();
    class BuildDep extends Context.Service<BuildDep, string>()(
      "effect-grpc-test/BuildDep",
    ) {}

    const result = await Effect.runPromise(
      telemetry.provide(
        Effect.gen(function* () {
          const { get, watch } = yield* serve({
            get: () =>
              Effect.service(BuildDep).pipe(
                Effect.tap(Effect.void.pipe(Effect.withSpan("child-get"))),
              ),
            watch: () =>
              Stream.fromEffect(
                Effect.void.pipe(
                  Effect.withSpan("child-watch"),
                  Effect.as("ok"),
                ),
              ),
          }).pipe(
            Effect.withSpan("startup"),
            Effect.provideService(BuildDep, "build"),
          );
          const context = () => handlerContext({ headers: incomingHeaders });
          const response = yield* settle(get!({ value: "x" }, context()));
          yield* settle(watch!({ value: "x" }, context()));
          return response;
        }),
      ),
    );

    expect(result).toEqual({ values: [{ value: "build" }] });
    for (const [server, child] of [
      [GET, "child-get"],
      [WATCH, "child-watch"],
    ]) {
      const childSpan = telemetry.expectSpan(child!);
      expect(childSpan.traceId).toBe(traceId);
      expect(Option.getOrThrow(childSpan.parent).spanId).toBe(
        telemetry.expectSpan(server!).spanId,
      );
    }
  });

  // Regression pin for the stream-call boundary: connect invokes user
  // handler code eagerly, so a synchronous throw used to escape before the
  // try/finally that closes the span scope — surfacing as UNKNOWN to the
  // client and leaking the server span.
  it("maps a synchronously throwing bidi handler to INTERNAL and still closes the span", async () => {
    const telemetry = makeTestTelemetry();

    const result = await Effect.runPromise(
      telemetry.provide(
        Effect.gen(function* () {
          const { chat } = yield* serve({
            chat: () => {
              throw new Error("sync defect");
            },
          });
          const { error } = yield* settle(
            chat!(messages("1"), handlerContext()),
          );
          const metrics = yield* Metric.snapshot;
          return { error, metrics };
        }),
      ),
    );

    expect(result.error).toMatchObject({ code: "internal" });
    const span = telemetry.expectSpan(CHAT);
    // `endState` throws when the span never ended (the leaked-scope case).
    const end = telemetry.endState(span);
    expect(end.attributesAtEnd.get("rpc.response.status_code")).toBe(
      "INTERNAL",
    );
    expect(end.attributesAtEnd.get("error.type")).toBe("INTERNAL");
    expect(end.attributesAfterEnd).toEqual([]);
    // A server-fault code ends the span in an error state.
    expect(spanEndExit(span)._tag).toBe("Failure");
    expectDuration(result.metrics, "rpc.server.call.duration", {
      "rpc.method": CHAT,
      "rpc.response.status_code": "INTERNAL",
      "error.type": "INTERNAL",
    });
  });

  // connect-node enforces the incoming `grpc-timeout` by aborting the handler
  // signal with a deadline_exceeded ConnectError as the abort reason, while a
  // plain client cancel carries no such reason. Regression pins: the server
  // must surface DEADLINE_EXCEEDED — a server-fault status per the repo's
  // semconv subset — instead of collapsing every abort into CANCELLED.
  it.each([
    // The call rejects with the deadline status.
    { name: GET, method: "get", outcome: { code: "deadline_exceeded" } },
    // The pump closes the handler and the generator ends cleanly — connect
    // itself writes the deadline trailer.
    { name: WATCH, method: "watch", outcome: undefined },
  ] as const)(
    "records DEADLINE_EXCEEDED when connect's deadline aborts $name",
    async ({ name, method, outcome }) => {
      const telemetry = makeTestTelemetry();

      const result = await Effect.runPromise(
        telemetry.provide(
          Effect.gen(function* () {
            const methods = yield* serve({
              get: () => Effect.never,
              watch: () => Stream.never,
            });
            const controller = new AbortController();
            setTimeout(
              () =>
                controller.abort(
                  new ConnectError(
                    "the operation timed out",
                    Code.DeadlineExceeded,
                  ),
                ),
              10,
            );
            const settled = yield* settle(
              methods[method]!(
                { value: "x" },
                handlerContext({ signal: controller.signal }),
              ),
            );
            const metrics = yield* Metric.snapshot;
            return { settled, metrics };
          }),
        ),
      );

      expect(result.settled.error).toEqual(
        outcome && expect.objectContaining(outcome),
      );
      const span = telemetry.expectSpan(name);
      const end = telemetry.endState(span);
      expect(end.attributesAtEnd.get("rpc.response.status_code")).toBe(
        "DEADLINE_EXCEEDED",
      );
      expect(end.attributesAtEnd.get("error.type")).toBe("DEADLINE_EXCEEDED");
      expect(end.attributesAfterEnd).toEqual([]);
      // deadline_exceeded is a server fault: the span ends in an error state.
      expect(spanEndExit(span)._tag).toBe("Failure");
      expectDuration(result.metrics, "rpc.server.call.duration", {
        "rpc.method": name,
        "rpc.response.status_code": "DEADLINE_EXCEEDED",
        "error.type": "DEADLINE_EXCEEDED",
      });
    },
  );
});

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

/**
 * Attribute activity around a span's end. Real exporters (Effect's OTLP
 * tracer serializes the span inside `end()`) drop attributes written after
 * the span has ended, while Effect's in-memory span silently accepts them —
 * so status assertions must check `attributesAtEnd`, not `span.attributes`.
 */
interface SpanEndState {
  readonly attributesAtEnd: ReadonlyMap<string, unknown>;
  readonly attributesAfterEnd: ReadonlyArray<string>;
}

const makeTestTelemetry = () => {
  const spans: Array<Tracer.Span> = [];
  const endStates = new Map<
    Tracer.Span,
    {
      attributesAtEnd: ReadonlyMap<string, unknown> | undefined;
      readonly attributesAfterEnd: Array<string>;
    }
  >();
  const native = Context.get(Context.empty(), Tracer.Tracer);
  const tracer = Tracer.make({
    span(options) {
      const span = native.span(options);
      // Mirror what the OTLP exporter observes: snapshot the attributes at
      // the moment `end()` runs and record any attribute written afterwards.
      const state = {
        attributesAtEnd: undefined as ReadonlyMap<string, unknown> | undefined,
        attributesAfterEnd: [] as Array<string>,
      };
      endStates.set(span, state);
      const originalEnd = span.end.bind(span);
      const originalAttribute = span.attribute.bind(span);
      span.end = (endTime, exit) => {
        state.attributesAtEnd ??= new Map(span.attributes);
        originalEnd(endTime, exit);
      };
      span.attribute = (key, value) => {
        if (state.attributesAtEnd !== undefined) {
          state.attributesAfterEnd.push(key);
        }
        originalAttribute(key, value);
      };
      spans.push(span);
      return span;
    },
  });
  const registry = new Map<string, never>();
  const provide = <A, E, R>(
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E, R> =>
    effect.pipe(
      Effect.provideService(Tracer.Tracer, tracer),
      Effect.provideService(Metric.MetricRegistry, registry as never),
    );
  const expectSpan = (name: string): Tracer.Span => {
    const span = spans.find((candidate) => candidate.name === name);
    if (!span) {
      throw new Error(`Expected a span named ${name}`);
    }
    return span;
  };
  const endState = (span: Tracer.Span): SpanEndState => {
    const state = endStates.get(span);
    if (!state || state.attributesAtEnd === undefined) {
      throw new Error(`Expected span ${span.name} to be ended`);
    }
    return state as SpanEndState;
  };
  return { provide, expectSpan, endState };
};

/** The exit a span was ended with; throws when the span is still open. */
const spanEndExit = (span: Tracer.Span): Exit.Exit<unknown, unknown> => {
  const status = (
    span as unknown as {
      readonly status:
        | { readonly _tag: "Started" }
        | {
            readonly _tag: "Ended";
            readonly exit: Exit.Exit<unknown, unknown>;
          };
    }
  ).status;
  if (status._tag !== "Ended") {
    throw new Error(`Expected span ${span.name} to be ended`);
  }
  return status.exit;
};

type MetricSnapshot = ReadonlyArray<{
  readonly id: string;
  readonly attributes: Readonly<Record<string, string>> | undefined;
  readonly state: unknown;
}>;

/**
 * Asserts the single call-duration observation recorded under `id`: its
 * attributes contain `attributes` (or equal them when `exact`) and exactly one
 * call was counted. Returns the observation for the few call-shape-specific
 * assertions on top.
 */
const expectDuration = (
  metrics: MetricSnapshot,
  id: string,
  attributes: Readonly<Record<string, string>>,
  exact = false,
) => {
  const durations = metrics.filter((metric) => metric.id === id);
  expect(durations).toHaveLength(1);
  const duration = durations[0]!;
  if (exact) {
    expect(duration.attributes).toEqual(attributes);
  } else {
    expect(duration.attributes).toMatchObject(attributes);
  }
  expect((duration.state as { readonly count: number }).count).toBe(1);
  return duration;
};

/**
 * A connect `Transport` answering from `behavior`, capturing the request
 * headers of every call. `unary` returns the response's `StringValue` value.
 */
const fakeTransport = (behavior: {
  readonly unary?: (header: Headers, signal?: AbortSignal) => unknown;
  readonly stream?: (
    input: AsyncIterable<unknown>,
    header: Headers,
  ) => AsyncIterable<unknown>;
}): { transport: Transport; headers: Array<Headers> } => {
  const headers: Array<Headers> = [];
  const transport = {
    async unary(
      _method: unknown,
      signal: AbortSignal | undefined,
      _timeoutMs: number | undefined,
      header: ConstructorParameters<typeof Headers>[0],
    ) {
      const captured = new Headers(header);
      headers.push(captured);
      const value = await behavior.unary!(captured, signal);
      return {
        stream: false,
        message: { value },
        header: new Headers(),
        trailer: new Headers(),
      };
    },
    async stream(
      _method: unknown,
      _signal: AbortSignal | undefined,
      _timeoutMs: number | undefined,
      header: ConstructorParameters<typeof Headers>[0],
      input: AsyncIterable<unknown>,
    ) {
      const captured = new Headers(header);
      headers.push(captured);
      return {
        stream: true,
        message: behavior.stream!(input, captured),
        header: new Headers(),
        trailer: new Headers(),
      };
    },
  } as unknown as Transport;
  return { transport, headers };
};

/** `TestClient` over `transport`, reporting `serverAddress` in telemetry. */
const clientLayer = (
  transport: Transport,
  serverAddress = new URL("http://api.example.com:8443"),
) =>
  TestClient.layer.pipe(
    Layer.provide(
      GrpcClient.layerProtocolConnect({ transport, serverAddress }),
    ),
  );
