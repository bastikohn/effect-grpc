import { Code, ConnectError } from "@connectrpc/connect";
import type { Interceptor, Transport } from "@connectrpc/connect";
import { Context, Effect, Layer } from "effect";
import type { Stream } from "effect";

import * as GrpcMetadata from "./GrpcMetadata.js";
import type * as GrpcServer from "./GrpcServer.js";
import type { GrpcService, Method } from "./GrpcService.js";
import type { GrpcStatusError } from "./GrpcStatusError.js";
import { metadataViolation } from "./internal/callOptions.js";
import { makeConnect } from "./internal/connectProtocol.js";
import { makeInMemory } from "./internal/inMemoryProtocol.js";

/** Per-call options every client method accepts as its last argument. */
export interface CallOptions {
  /**
   * Metadata sent with the call. `-bin` keys carry a `Uint8Array` (base64 on
   * the wire), every other key a `string`; anything else fails the call with
   * `invalid_argument` (see {@link GrpcMetadata.isBinaryKey}).
   */
  readonly metadata?: GrpcMetadata.GrpcMetadata;
  /**
   * Deadline for the call, in milliseconds. A non-positive value means the
   * call sets *no deadline* rather than one that has already expired, on
   * every protocol; a transport's `defaultTimeoutMs` then still applies.
   */
  readonly timeoutMs?: number;
}

/**
 * The typed client of a service: one method per RPC, shaped by its call
 * kind. A streaming request is any `Stream`; if it fails, the call is
 * cancelled and the caller gets its own error `E` back.
 */
export type Client<Service extends GrpcService> = {
  readonly [Name in keyof Service["methods"]]: ClientMethod<
    Service["methods"][Name]
  >;
};

/** The client method of one RPC. */
export type ClientMethod<M extends Method> =
  M extends Method<"unary", infer I, infer O>
    ? (request: I, options?: CallOptions) => Effect.Effect<O, GrpcStatusError>
    : M extends Method<"server_streaming", infer I, infer O>
      ? (request: I, options?: CallOptions) => Stream.Stream<O, GrpcStatusError>
      : M extends Method<"client_streaming", infer I, infer O>
        ? <E>(
            requests: Stream.Stream<I, E>,
            options?: CallOptions,
          ) => Effect.Effect<O, GrpcStatusError | E>
        : M extends Method<"bidi_streaming", infer I, infer O>
          ? <E>(
              requests: Stream.Stream<I, E>,
              options?: CallOptions,
            ) => Stream.Stream<O, GrpcStatusError | E>
          : never;

/** What a {@link Protocol} implements: one function per call shape. */
export interface ProtocolService {
  readonly unary: <I, O>(
    method: Method<"unary", I, O>,
    request: I,
    options?: CallOptions,
  ) => Effect.Effect<O, GrpcStatusError>;
  readonly serverStream: <I, O>(
    method: Method<"server_streaming", I, O>,
    request: I,
    options?: CallOptions,
  ) => Stream.Stream<O, GrpcStatusError>;
  readonly clientStream: <I, O, E>(
    method: Method<"client_streaming", I, O>,
    requests: Stream.Stream<I, E>,
    options?: CallOptions,
  ) => Effect.Effect<O, GrpcStatusError | E>;
  readonly bidiStream: <I, O, E>(
    method: Method<"bidi_streaming", I, O>,
    requests: Stream.Stream<I, E>,
    options?: CallOptions,
  ) => Stream.Stream<O, GrpcStatusError | E>;
}

/**
 * How calls leave the process. Clients built with {@link make} depend on
 * this alone, so swapping the layer swaps the transport —
 * {@link layerProtocolConnect} for the wire, {@link layerProtocolInMemory}
 * for tests. A protocol owns codecs, deadlines, status mapping and
 * telemetry; callers pass and receive domain values.
 */
export class Protocol extends Context.Service<Protocol, ProtocolService>()(
  "@effect-grpc/effect-grpc/GrpcClient/Protocol",
) {}

/**
 * Builds the typed client of a service over whichever {@link Protocol} is
 * provided. Generated code wraps this in a `Context.Service` per service:
 *
 * ```ts
 * const users = yield* UserServiceClient;
 * const { user } = yield* users.getUser({ id: "42" });
 * ```
 */
export const make = <Service extends GrpcService>(
  service: Service,
): Effect.Effect<Client<Service>, never, Protocol> =>
  Effect.map(Effect.service(Protocol), (protocol) => {
    const call = {
      unary: protocol.unary,
      server_streaming: protocol.serverStream,
      client_streaming: protocol.clientStream,
      bidi_streaming: protocol.bidiStream,
    } as Record<
      Method["kind"],
      (method: Method, input: unknown, options?: CallOptions) => unknown
    >;
    const client: Record<string, unknown> = {};
    for (const [name, method] of Object.entries(service.methods)) {
      client[name] = (input: unknown, options?: CallOptions) =>
        call[method.kind](method, input, options);
    }
    return client as Client<Service>;
  });

/**
 * The production protocol: calls go out over a connect `Transport` —
 * `GrpcNodeClient.makeTransport` for native gRPC, or any other (gRPC-web,
 * Connect, a router transport in tests).
 */
export const layerProtocolConnect = (options: {
  readonly transport: Transport;
  /** Address reported in client span attributes. Telemetry only. */
  readonly serverAddress?: URL | undefined;
}): Layer.Layer<Protocol> => Layer.effect(Protocol, makeConnect(options));

/**
 * The test protocol: calls are dispatched in-process to the same handlers a
 * server would run — no sockets, protobuf messages or HTTP/2. It keeps the
 * call semantics of the wire: unsendable metadata fails with
 * `invalid_argument` and arrives normalized, a positive `timeoutMs` bounds
 * the whole call with `deadline_exceeded`, a method without a handler fails
 * with `unimplemented`, and a failed request stream reaches the handler as
 * `cancelled` while the caller gets its own error back. Handlers run with
 * the services this layer was given, as a server's do.
 *
 * Three things differ from the wire. Values pass by reference, so the method
 * schemas never run and cannot reject a value. A handler defect reaches the
 * caller as that defect, where a server would answer `internal` — a broken
 * test handler fails the test instead of looking like a server error. And
 * the request stream is pulled only as the handler reads it, so a failure
 * the handler never reaches goes unnoticed, where the wire sends requests
 * ahead of the handler and cancels the call.
 */
export const layerProtocolInMemory = <
  Services extends ReadonlyArray<GrpcServer.Handlers<any>>,
>(
  ...services: Services
): Layer.Layer<Protocol, never, GrpcServer.Requirements<Services[number]>> =>
  Layer.effect(Protocol, makeInMemory(services));

/**
 * A layer factory for testing code that depends on a generated client: give
 * it handlers for the methods the test exercises and it provides the client,
 * running over {@link layerProtocolInMemory}. Generated clients expose it as
 * `layerTest`:
 *
 * ```ts
 * const UsersTest = UserServiceClient.layerTest({
 *   getUser: ({ id }) => Effect.succeed({ user: { id, name: "Ada" } }),
 * });
 * ```
 */
export const layerTest =
  <Id, Service extends GrpcService>(
    tag: Context.Key<Id, Client<Service>>,
    service: Service,
  ) =>
  <Impl extends TestImplementation<Service, any>>(
    // Inferring `Impl` as a whole skips the excess-property check, which is
    // what catches a misspelt method here, where every method is optional.
    implementation: Impl & {
      readonly [Name in Exclude<keyof Impl, keyof Service["methods"]>]: never;
    },
  ): Layer.Layer<Id, never, GrpcServer.ImplementationRequirements<Impl>> =>
    Layer.effect(tag, make(service)).pipe(
      Layer.provide(
        Layer.effect(Protocol, makeInMemory([{ service, implementation }])),
      ),
    );

/**
 * The handlers {@link layerTest} takes: any subset of a service's methods.
 * Named here so declarations of generated clients can refer to it through
 * `GrpcClient`, the module they already import.
 */
export type TestImplementation<Service extends GrpcService, R = never> = {
  readonly [Name in keyof Service["methods"]]?: GrpcServer.Handler<
    Service["methods"][Name],
    R
  >;
};

/**
 * Adapts an Effect that resolves gRPC metadata into a connect `Interceptor`,
 * so cross-cutting headers (e.g. `authorization: Bearer <token>`) can be
 * attached to every outgoing call while staying in Effect.
 *
 * `resolve` runs once per request against the context captured when the
 * interceptor is built, so reading a `Ref`/service yields the current value —
 * e.g. a token rotated by a background refresher. Its requirements `R` must be
 * satisfied where the interceptor is built (typically the same scope as the
 * service it reads).
 *
 * Resolved metadata is treated as defaults: a header already present on the
 * call — per-call {@link CallOptions.metadata}, or the injected `traceparent` —
 * is left untouched. Reserved `x-effect-grpc-*` keys, and values contradicting
 * their key's `-bin` suffix, fail the call with `invalid_argument` as on the
 * per-call path.
 *
 * Pass the result via `interceptors` when building the transport.
 */
export const metadataInterceptor = <R>(
  resolve: Effect.Effect<GrpcMetadata.GrpcMetadata, never, R>,
): Effect.Effect<Interceptor, never, R> =>
  Effect.map(Effect.context<R>(), (context): Interceptor => {
    const run = Effect.runPromiseWith(context);
    return (next) => async (req) => {
      const metadata = await run(resolve);
      const violation = metadataViolation(metadata);
      if (violation !== undefined) {
        throw new ConnectError(violation, Code.InvalidArgument);
      }
      const present = new Set<string>();
      req.header.forEach((_value, key) => present.add(key.toLowerCase()));
      GrpcMetadata.toHeaders(metadata).forEach((value, key) => {
        if (!present.has(key)) req.header.append(key, value);
      });
      return next(req);
    };
  });
