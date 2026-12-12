import {
  type ConnectRouter,
  createContextKey,
  type Interceptor,
} from "@connectrpc/connect";
import { Context, Effect, Layer, type Scope, Stream } from "effect";
import { describe, expect, it } from "tstyche";

import {
  GrpcAuth,
  GrpcClient,
  GrpcHealth,
  type GrpcMetadata,
  GrpcReflection,
  GrpcSchema,
  GrpcServer,
  GrpcService,
  GrpcStatusError,
  type GrpcStatusCode,
} from "@effect-grpc/effect-grpc";
import { GrpcNodeClient, GrpcNodeServer } from "@effect-grpc/effect-grpc/node";

import {
  TestClient,
  TestService,
  TestServiceDesc,
} from "./support/testService.js";

/*
 * `GrpcHealth` and `GrpcReflection` are built exactly as generated code is —
 * `GrpcService.make` plus a `Context.Service` client with `layer` and
 * `layerTest` — so together with the fixture service they stand in for it.
 */

type Test = typeof TestService;
type StatusError = GrpcStatusError.GrpcStatusError;

declare const client: GrpcClient.Client<Test>;
declare const context: GrpcServer.CallContext;
declare const metadata: GrpcMetadata.GrpcMetadata;

class Users extends Context.Service<
  Users,
  { readonly find: (id: string) => Effect.Effect<string> }
>()("test/Users") {}

class SourceError {
  readonly _tag = "SourceError";
}

const implementation: GrpcServer.Implementation<Test> = {
  get: (request) => Effect.succeed(request),
  watch: (request) => Stream.make(request),
  upload: (requests) => Stream.runDrain(requests).pipe(Effect.as("done")),
  chat: (requests) => requests,
};

const usersHandlers = GrpcServer.handlers(TestService, {
  get: (request) => Users.use((users) => users.find(request)),
  watch: (request) => Stream.make(request),
  upload: (requests) => Stream.runDrain(requests).pipe(Effect.as("done")),
  chat: (requests) => requests,
});

const text = { input: GrpcSchema.StringValue, output: GrpcSchema.StringValue };

describe("GrpcService", () => {
  it("types each method from the descriptor's kind and the message schemas", () => {
    expect(TestService.methods.get).type.toBe<
      GrpcService.Method<"unary", string, string>
    >();
    expect(TestService.methods.chat).type.toBe<
      GrpcService.Method<"bidi_streaming", string, string>
    >();
    expect(GrpcHealth.Health.methods.watch).type.toBe<
      GrpcService.Method<
        "server_streaming",
        GrpcHealth.HealthCheckRequest,
        GrpcHealth.HealthCheckResponse
      >
    >();
  });

  it("requires a schema pair for every method", () => {
    expect(GrpcService.make).type.not.toBeCallableWith(TestServiceDesc, {
      get: text,
      watch: text,
      upload: text,
    });
    expect(GrpcService.make).type.not.toBeCallableWith(TestServiceDesc, {
      get: text,
      watch: text,
      upload: text,
      chat: { input: GrpcSchema.StringValue },
    });
  });
});

describe("GrpcClient", () => {
  it("shapes one client method per call kind", () => {
    expect(client.get).type.toBe<
      (
        request: string,
        options?: GrpcClient.CallOptions,
      ) => Effect.Effect<string, StatusError>
    >();
    expect(client.watch).type.toBe<
      (
        request: string,
        options?: GrpcClient.CallOptions,
      ) => Stream.Stream<string, StatusError>
    >();
    expect(client.get).type.not.toBeCallableWith(42);
    expect(client.upload).type.not.toBeCallableWith(Stream.make(42));
  });

  it("lets a request stream's error flow into the result", () => {
    const requests = Stream.fail(new SourceError()).pipe(
      Stream.concat(Stream.make("x")),
    );

    expect(client.upload(requests)).type.toBe<
      Effect.Effect<string, StatusError | SourceError>
    >();
    expect(client.chat(requests)).type.toBe<
      Stream.Stream<string, StatusError | SourceError>
    >();
    expect(client.upload(Stream.make("x"))).type.toBe<
      Effect.Effect<string, StatusError>
    >();
  });

  it("types the built-in clients from their services", () => {
    Effect.gen(function* () {
      const health = yield* GrpcHealth.HealthClient;
      expect(health.check({ service: "" })).type.toBe<
        Effect.Effect<GrpcHealth.HealthCheckResponse, StatusError>
      >();

      const reflection = yield* GrpcReflection.ReflectionClient;
      expect(
        reflection.serverReflectionInfo(
          Stream.make({
            host: "",
            messageRequest: { case: "listServices", value: "" },
          }),
        ),
      ).type.toBe<
        Stream.Stream<GrpcReflection.ServerReflectionResponse, StatusError>
      >();
    });
  });

  it("makes a client layer require only the protocol", () => {
    expect(TestClient.layer).type.toBe<
      Layer.Layer<TestClient, never, GrpcClient.Protocol>
    >();
    expect(GrpcHealth.HealthClient.layer).type.toBe<
      Layer.Layer<GrpcHealth.HealthClient, never, GrpcClient.Protocol>
    >();
    expect(GrpcReflection.ReflectionClient.layer).type.toBe<
      Layer.Layer<GrpcReflection.ReflectionClient, never, GrpcClient.Protocol>
    >();
    expect(
      GrpcNodeClient.layerProtocol({ baseUrl: "http://127.0.0.1:50051" }),
    ).type.toBe<Layer.Layer<GrpcClient.Protocol>>();
    expect(GrpcNodeClient.layerProtocol).type.toBeCallableWith({
      baseUrl: "https://127.0.0.1:50051",
      tls: { ca: "PEM", cert: "PEM", key: "PEM", rejectUnauthorized: false },
    });
  });

  it("carries handler requirements out of the in-memory layers", () => {
    expect(
      GrpcClient.layerProtocolInMemory(usersHandlers, GrpcHealth.handlers),
    ).type.toBe<
      Layer.Layer<GrpcClient.Protocol, never, Users | GrpcHealth.GrpcHealth>
    >();
    expect(
      TestClient.layerTest({
        get: (request) => Users.use((users) => users.find(request)),
      }),
    ).type.toBe<Layer.Layer<TestClient, never, Users>>();
    expect(
      TestClient.layerTest({
        get: (request) => Users.use((users) => users.find(request)),
        watch: (request) =>
          Stream.fromEffect(
            Effect.as(Effect.service(GrpcHealth.GrpcHealth), request),
          ),
      }),
    ).type.toBe<
      Layer.Layer<TestClient, never, Users | GrpcHealth.GrpcHealth>
    >();
    expect(
      GrpcHealth.HealthClient.layerTest({
        check: () => Effect.succeed({ status: "SERVING" }),
      }),
    ).type.toBe<Layer.Layer<GrpcHealth.HealthClient>>();
    // `layerTest` takes any subset of the methods, each still checked.
    expect(TestClient.layerTest).type.not.toBeCallableWith({
      get: () => Effect.succeed(42),
    });
    // A misspelt method would otherwise go unnoticed until its call fails.
    expect(TestClient.layerTest).type.not.toBeCallableWith({
      get: (request: string) => Effect.succeed(request),
      wacth: () => Stream.make("x"),
    });
  });

  it("adapts a metadata effect into an interceptor, keeping its requirements", () => {
    expect(
      GrpcClient.metadataInterceptor(
        Effect.map(Effect.service(Users), () => metadata),
      ),
    ).type.toBe<Effect.Effect<Interceptor, never, Users>>();
  });
});

describe("GrpcServer", () => {
  it("shapes one handler per call kind", () => {
    expect<GrpcServer.Handler<Test["methods"]["get"]>>().type.toBe<
      (
        request: string,
        context: GrpcServer.CallContext,
      ) => Effect.Effect<string, StatusError>
    >();
    expect<GrpcServer.Handler<Test["methods"]["watch"], Users>>().type.toBe<
      (
        request: string,
        context: GrpcServer.CallContext,
      ) => Stream.Stream<string, StatusError, Users>
    >();
    expect<GrpcServer.Handler<Test["methods"]["upload"]>>().type.toBe<
      (
        requests: Stream.Stream<string, StatusError>,
        context: GrpcServer.CallContext,
      ) => Effect.Effect<string, StatusError>
    >();
    expect<GrpcServer.Handler<Test["methods"]["chat"]>>().type.toBe<
      (
        requests: Stream.Stream<string, StatusError>,
        context: GrpcServer.CallContext,
      ) => Stream.Stream<string, StatusError>
    >();
  });

  it("requires every method, each in the shape of its kind", () => {
    const { chat: _, ...missing } = implementation;
    expect(GrpcServer.handlers).type.not.toBeCallableWith(TestService, missing);
    expect(GrpcServer.handlers).type.not.toBeCallableWith(TestService, {
      ...implementation,
      get: (request: string) => Stream.make(request),
    });
    expect(GrpcServer.handlers).type.not.toBeCallableWith(TestService, {
      ...implementation,
      watch: () => Stream.make(42),
    });
    expect(GrpcServer.handlers).type.not.toBeCallableWith(TestService, {
      ...implementation,
      get: () => Effect.fail(new SourceError()),
    });
  });

  it("infers handler requirements and carries them through the server", () => {
    expect(usersHandlers).type.toBe<GrpcServer.Handlers<Users>>();
    // A point-free handler that needs nothing says so.
    expect(
      GrpcServer.handlers(TestService, {
        ...implementation,
        chat: Stream.map((request: string) => request),
      }),
    ).type.toBe<GrpcServer.Handlers>();
    // One that needs a service hides it behind a generic signature: its
    // requirements surface as `unknown`, which no server accepts.
    expect(
      GrpcServer.handlers(TestService, {
        ...implementation,
        chat: Stream.mapEffect((request: string) =>
          Users.use((users) => users.find(request)),
        ),
      }),
    ).type.toBe<GrpcServer.Handlers<unknown>>();
    // The per-call scope is the server's to provide.
    expect(
      GrpcServer.handlers(TestService, {
        ...implementation,
        get: (request) =>
          Effect.acquireRelease(Effect.succeed(request), () => Effect.void),
      }),
    ).type.toBe<GrpcServer.Handlers>();
    expect(GrpcHealth.handlers).type.toBe<
      GrpcServer.Handlers<GrpcHealth.GrpcHealth>
    >();
    expect(
      GrpcReflection.handlers([usersHandlers]),
    ).type.toBe<GrpcServer.Handlers>();

    const services = [usersHandlers, GrpcHealth.handlers];
    expect(GrpcServer.toRoutes(services)).type.toBe<
      Effect.Effect<
        (router: ConnectRouter) => void,
        never,
        Users | GrpcHealth.GrpcHealth
      >
    >();
    expect(
      GrpcNodeServer.make({ host: "127.0.0.1", port: 0, services }),
    ).type.toBe<
      Effect.Effect<
        GrpcNodeServer.Server,
        never,
        Scope.Scope | Users | GrpcHealth.GrpcHealth
      >
    >();
    expect(
      GrpcNodeServer.layer({
        host: "127.0.0.1",
        port: 50051,
        services: [usersHandlers, GrpcHealth.handlers],
      }),
    ).type.toBe<Layer.Layer<never, never, Users | GrpcHealth.GrpcHealth>>();
    expect(
      GrpcNodeServer.layer({
        host: "127.0.0.1",
        port: 50051,
        services: [...services, GrpcReflection.handlers(services)],
      }),
    ).type.toBe<Layer.Layer<never, never, Users | GrpcHealth.GrpcHealth>>();
  });

  it("accepts only handlers as services, plus TLS and readonly interceptors", () => {
    const interceptors: ReadonlyArray<Interceptor> = [];
    expect(GrpcNodeServer.layer).type.toBeCallableWith({
      host: "127.0.0.1",
      port: 50051,
      tls: { key: "PEM", cert: "PEM", clientCa: "PEM" },
      interceptors,
      services: [usersHandlers],
    });
    // Regression pin: a wrong value — the health *state* layer instead of
    // its handlers — must not typecheck and then silently serve nothing.
    expect(GrpcNodeServer.layer).type.not.toBeCallableWith({
      host: "127.0.0.1",
      port: 50051,
      services: [GrpcHealth.layer],
    });
  });

  it("types the call context", () => {
    expect(context.method).type.toBe<
      Pick<GrpcService.Method, "name" | "kind">
    >();
    expect(context.method.kind).type.toBe<GrpcService.MethodKind>();
    expect(context.metadata).type.toBe<GrpcMetadata.GrpcMetadata>();
    expect(context.signal).type.toBe<AbortSignal>();
    expect(context.remainingTimeoutMs()).type.toBe<number | undefined>();
    expect(GrpcServer.forwardDeadline(context, { metadata })).type.toBe<
      Effect.Effect<GrpcClient.CallOptions, StatusError>
    >();
    // A typed value is exactly its key's type, defaults included — no
    // `unknown` to narrow and no cast to reach for.
    expect(
      context.getContextValue(createContextKey<string | undefined>(undefined)),
    ).type.toBe<string | undefined>();
    expect(context.getContextValue(createContextKey(0))).type.toBe<number>();
    // The context exposes a getter only: interceptors own the store.
    expect(context).type.not.toHaveProperty("setContextValue");
    expect(context).type.not.toHaveProperty("values");
  });

  it("discharges a call-scoped service per call while other requirements flow on", () => {
    class CurrentRequest extends Context.Service<
      CurrentRequest,
      { readonly requestId: string | undefined }
    >()("test/CurrentRequest") {}
    const requestIdKey = createContextKey<string | undefined>(undefined);
    const domain: Effect.Effect<string, never, CurrentRequest | Users> =
      Effect.gen(function* () {
        const { requestId } = yield* CurrentRequest;
        const users = yield* Users;
        return `${requestId}:${yield* users.find("1")}`;
      });

    expect(
      GrpcServer.handlers(TestService, {
        ...implementation,
        get: (_request, context) =>
          domain.pipe(
            Effect.provideService(CurrentRequest, {
              requestId: context.getContextValue(requestIdKey),
            }),
          ),
      }),
    ).type.toBe<GrpcServer.Handlers<Users>>();
  });
});

describe("GrpcHealth", () => {
  it("types the health state service", () => {
    expect(GrpcHealth.layer).type.toBe<Layer.Layer<GrpcHealth.GrpcHealth>>();
    Effect.gen(function* () {
      const health = yield* GrpcHealth.GrpcHealth;
      expect(health.check("demo.v1.UserService")).type.toBe<
        Effect.Effect<GrpcHealth.ServingStatus, StatusError>
      >();
      expect(health.watch("demo.v1.UserService")).type.toBe<
        Stream.Stream<GrpcHealth.ServingStatus>
      >();
    });
  });
});

describe("GrpcStatusError", () => {
  it("pins the status error to failure codes and one metadata channel", () => {
    expect(GrpcStatusError.make).type.toBeCallableWith({
      code: "unavailable",
      message: "down",
      metadata: [["x-demo", "1"]],
    });
    // Regression pin: `"ok"` is not a failure. An error carrying it recorded
    // success telemetry while the peer still saw the call fail as UNKNOWN.
    expect(GrpcStatusError.make).type.not.toBeCallableWith({
      code: "ok",
      message: "not a failure",
    });
    expect<
      StatusError["code"]
    >().type.toBe<GrpcStatusCode.GrpcErrorStatusCode>();
    // Regression pin: an error has exactly one metadata channel — connect
    // writes it to the response trailers — so `trailers` is gone.
    expect(GrpcStatusError.make).type.not.toBeCallableWith({
      code: "unavailable",
      message: "down",
      trailers: [["x-demo", "1"]],
    });
    expect<StatusError>().type.not.toHaveProperty("trailers");
  });
});

describe("GrpcAuth", () => {
  it("types the bearer token helpers", () => {
    expect(GrpcAuth.bearerMetadata).type.toBeCallableWith("token");
    expect(GrpcAuth.bearerInterceptor).type.toBe<
      Effect.Effect<Interceptor, never, GrpcAuth.BearerToken>
    >();
    expect(GrpcAuth.layerStaticToken("token")).type.toBe<
      Layer.Layer<GrpcAuth.BearerToken>
    >();
    expect(GrpcAuth.layerRefreshingToken).type.toBeCallableWith({
      acquire: Effect.succeed("token"),
      refresh: (current: string) => Effect.succeed(current),
      interval: "1 hour",
    });
  });
});
