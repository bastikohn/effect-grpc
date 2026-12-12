import {
  Code,
  ConnectError,
  type ConnectRouter,
  type ContextKey,
  type HandlerContext,
} from "@connectrpc/connect";
import { Cause, Context, Effect, Exit, Option, Scope, Stream } from "effect";
import * as Tracer from "effect/Tracer";

import * as GrpcMetadata from "./GrpcMetadata.js";
import type { GrpcService, Method } from "./GrpcService.js";
import * as GrpcStatusError from "./GrpcStatusError.js";
import * as Codec from "./internal/codec.js";
import * as StreamBridge from "./internal/streamBridge.js";
import * as GrpcTracing from "./internal/tracing.js";

/**
 * A handler's view of the call it is serving, built fresh per RPC. Metadata
 * and method identity are snapshots; the signal, remaining time and context
 * values reflect the live call.
 */
export interface CallContext {
  /** Incoming metadata, normalized (lower-cased keys, `-bin` values decoded). */
  readonly metadata: GrpcMetadata.GrpcMetadata;
  /** The method being served: its full name (`pkg.Service/Method`) and kind. */
  readonly method: Pick<Method, "name" | "kind">;
  /**
   * The call's abort signal, for handing to external asynchronous work. It
   * aborts on client cancellation and deadline expiry — but also when the
   * call completes normally — so an abort is not by itself a cancellation.
   * The server already maps aborts to the right status; handlers need not.
   */
  readonly signal: AbortSignal;
  /**
   * The time left on the incoming deadline, read live on every call:
   * `undefined` when the call has no deadline, `0` once it has elapsed.
   * Observation only — the deadline is enforced by the server, not by this
   * value. Note that `0` here means *exhausted*, while `timeoutMs: 0` on an
   * outgoing `GrpcClient.CallOptions` means *no deadline*: never forward it
   * blindly.
   */
  readonly remainingTimeoutMs: () => number | undefined;
  /**
   * A typed value attached to this call by a server interceptor via
   * `request.contextValues.set(key, value)`; an unset key yields the key's
   * declared default. Keys are connect's `createContextKey`, so the same key
   * module serves interceptors and handlers alike.
   */
  readonly getContextValue: <T>(key: ContextKey<T>) => T;
}

/**
 * The handler of one RPC, shaped by its call kind: effect-shaped kinds
 * (unary, client-streaming) return an `Effect`, stream-shaped kinds
 * (server-streaming, bidi-streaming) a `Stream`. Requests and responses are
 * domain values — the server owns the codecs.
 */
export type Handler<M extends Method, R = never> =
  M extends Method<"unary", infer I, infer O>
    ? (
        request: I,
        context: CallContext,
      ) => Effect.Effect<O, GrpcStatusError.GrpcStatusError, R>
    : M extends Method<"server_streaming", infer I, infer O>
      ? (
          request: I,
          context: CallContext,
        ) => Stream.Stream<O, GrpcStatusError.GrpcStatusError, R>
      : M extends Method<"client_streaming", infer I, infer O>
        ? (
            requests: Stream.Stream<I, GrpcStatusError.GrpcStatusError>,
            context: CallContext,
          ) => Effect.Effect<O, GrpcStatusError.GrpcStatusError, R>
        : M extends Method<"bidi_streaming", infer I, infer O>
          ? (
              requests: Stream.Stream<I, GrpcStatusError.GrpcStatusError>,
              context: CallContext,
            ) => Stream.Stream<O, GrpcStatusError.GrpcStatusError, R>
          : never;

/** A complete implementation of a service: one {@link Handler} per method. */
export type Implementation<Service extends GrpcService, R = never> = {
  readonly [Name in keyof Service["methods"]]: Handler<
    Service["methods"][Name],
    R
  >;
};

/**
 * A service paired with the handlers that implement it — what a server
 * serves and what `GrpcClient.layerProtocolInMemory` dispatches to. A plain
 * value: the handlers' requirements `R` are resolved by whoever runs them.
 */
export interface Handlers<out R = never> {
  readonly service: GrpcService;
  /** Keyed by method name; a method without a handler is `unimplemented`. */
  readonly implementation: {
    readonly [name: string]: AnyHandler<R> | undefined;
  };
}

/**
 * What serving any of `H` requires: the union of their `R`s. Functions that
 * take several services infer `H` as the union of their types and read the
 * requirements off it, since a plain `ReadonlyArray<Handlers<R>>` cannot
 * infer `R` from services whose requirements differ.
 */
export type Requirements<H> = H extends Handlers<infer R> ? R : never;

type AnyHandler<R> = (
  input: never,
  context: CallContext,
) =>
  | Effect.Effect<unknown, GrpcStatusError.GrpcStatusError, R>
  | Stream.Stream<unknown, GrpcStatusError.GrpcStatusError, R>;

/**
 * Implements a service. Every method is required and checked against the
 * service's schemas:
 *
 * ```ts
 * const UserServiceLive = GrpcServer.handlers(UserService, {
 *   getUser: ({ id }) => Effect.succeed({ user: { id, name: "Ada" } }),
 *   watchUsers: ({ tenantId }) => userEvents(tenantId),
 * });
 * ```
 */
export const handlers = <
  Service extends GrpcService,
  Impl extends Implementation<Service, any>,
>(
  service: Service,
  implementation: Impl,
): Handlers<ImplementationRequirements<Impl>> => ({ service, implementation });

/*
 * `handlers` infers the implementation as a whole and reads `R` off it:
 * TypeScript cannot infer `R` through `Implementation<Service, R>` while
 * `Service` is itself being inferred, and would settle on `never`. A generic
 * point-free handler (`Stream.map(f)`) reads as `unknown`; it passes its
 * input's (empty) requirements through, so it counts as `never`.
 */
type ImplementationRequirements<Impl> = {
  [Name in keyof Impl]: Impl[Name] extends (
    ...args: never
  ) => Effect.Effect<any, any, infer R> | Stream.Stream<any, any, infer R>
    ? unknown extends R
      ? never
      : R
    : never;
}[keyof Impl];

/** Whether a call kind is carried by an `Effect` rather than a `Stream`. */
const isEffectKind = (kind: Method["kind"]): boolean =>
  kind === "unary" || kind === "client_streaming";

/**
 * Builds the connect routes serving `services`, for any connect server
 * adapter; `GrpcNodeServer` wires them into Node's HTTP/2 server. The
 * handlers run in the context this effect is run in, so provide their
 * requirements `R` to the program that owns the server.
 *
 * Dies when two entries implement the same service: composing services is
 * construction work, so a violated invariant is a wiring defect, not a typed
 * failure a caller is expected to recover from.
 */
export const toRoutes = <H extends Handlers<any>>(
  services: ReadonlyArray<H>,
): Effect.Effect<(router: ConnectRouter) => void, never, Requirements<H>> =>
  Effect.gen(function* () {
    const context = yield* Effect.context<Requirements<H>>();
    const run = Effect.runPromiseWith(context);
    const serverRecorder = (method: Method, span: Tracer.Span) =>
      GrpcTracing.serverCallRecorder({ method, span, context });

    /**
     * Execution template for effect-shaped calls (unary, client-streaming):
     * one server span, semconv status recording, and non-server-fault
     * failures carried as values so the span closes cleanly before the error
     * reaches connect. The connect `signal` interrupts only the handler body
     * (raced against {@link abortFailure}), never the surrounding spanned
     * effect: a signal abort must record its status while the
     * span is still open — exporters serialize a span when it ends, so
     * attributes written after an interrupt-torn span end are lost.
     */
    const handleEffectCall = async (
      method: Method,
      handlerContext: HandlerContext,
      body: (
        callContext: CallContext,
      ) => Effect.Effect<unknown, GrpcStatusError.GrpcStatusError>,
    ): Promise<unknown> => {
      const headers = Array.from(handlerContext.requestHeader.entries());
      let record: GrpcTracing.StatusRecorder | undefined;
      let outcome: ServerCallOutcome;
      try {
        outcome = await run(
          Effect.gen(function* () {
            const span = yield* Effect.currentSpan.pipe(Effect.orDie);
            const recordStatus = serverRecorder(method, span);
            record = recordStatus;
            const result = yield* Effect.raceFirst(
              body(makeCallContext(method, handlerContext)),
              abortFailure(handlerContext.signal),
            ).pipe(Effect.exit);
            if (result._tag === "Failure") {
              const error = causeError(result.cause);
              recordStatus(error.code);
              // Per semconv, only server-fault codes end the server span in
              // an error state.
              if (GrpcTracing.isServerError(error.code)) {
                return yield* Effect.fail(error);
              }
              return { ok: false, error } satisfies ServerCallOutcome;
            }
            recordStatus("ok");
            return {
              ok: true,
              value: result.value,
            } satisfies ServerCallOutcome;
          }).pipe(
            Effect.withSpan(
              method.name,
              GrpcTracing.serverSpanOptions(
                method,
                GrpcTracing.externalSpanFromHeaders(headers),
              ),
            ),
            Effect.catch((error) =>
              Effect.succeed<ServerCallOutcome>({ ok: false, error }),
            ),
          ),
        );
      } catch (cause) {
        const error = rejectionError(cause, handlerContext.signal);
        record?.(error.code);
        throw GrpcStatusError.toConnectError(error);
      }
      if (!outcome.ok) {
        throw GrpcStatusError.toConnectError(outcome.error);
      }
      return outcome.value;
    };

    /**
     * Execution template for stream-shaped calls (server-streaming,
     * bidi-streaming): a scoped server span, semconv status recording, and
     * the response stream pulled through `StreamBridge.responsePump` so
     * demand follows connect's iteration (HTTP/2 flow control) and the
     * handler fiber is interrupted when the client goes away.
     */
    const handleStreamCall = async function* (
      method: Method,
      handlerContext: HandlerContext,
      body: (
        callContext: CallContext,
      ) => Stream.Stream<unknown, GrpcStatusError.GrpcStatusError>,
    ): AsyncIterable<unknown> {
      const headers = Array.from(handlerContext.requestHeader.entries());
      const spanScope = await run(Scope.make());
      const span = await run(
        Effect.makeSpanScoped(
          method.name,
          GrpcTracing.serverSpanOptions(
            method,
            GrpcTracing.externalSpanFromHeaders(headers),
          ),
        ).pipe(Scope.provide(spanScope)),
      );
      const recordStatus = serverRecorder(method, span);
      let spanExit: Exit.Exit<void, GrpcStatusError.GrpcStatusError> =
        Exit.void;
      let completed = false;
      // The stream adapters invoke user handler code eagerly, so `body` can
      // throw synchronously. `Stream.suspend` moves that throw into the
      // stream's cause channel, where the pump normalizes it (-> INTERNAL)
      // and the `finally` below still closes the span scope.
      const responses = Stream.suspend(() =>
        body(makeCallContext(method, handlerContext)),
      );
      // The pump spawns the handler fiber with this context, so the scoped
      // span parents the handler's spans.
      const handlerFiberContext = Context.add(context, Tracer.ParentSpan, span);
      // Closing the pump interrupts the handler fiber, so a pending pull
      // settles when the client goes away mid-stream.
      const pump = StreamBridge.responsePump(
        responses,
        handlerFiberContext,
        handlerContext.signal,
      );

      // Records the status of a signal-aborted or abandoned call: a deadline
      // expiry is a server fault and must also end the span in an error
      // state, while a client cancellation closes it cleanly.
      const recordAbort = () => {
        const error = abortError(handlerContext.signal);
        recordStatus(error.code);
        if (GrpcTracing.isServerError(error.code)) {
          spanExit = Exit.fail(error);
        }
      };

      try {
        while (true) {
          const next = await pump.next();
          if (next.done) break;
          yield next.value;
        }
        completed = true;
        if (handlerContext.signal.aborted) {
          recordAbort();
        } else {
          recordStatus("ok");
        }
      } catch (cause) {
        completed = true;
        // The pump surfaces the handler stream's real `Cause` so the shared
        // mapper sees interrupts as interrupts (-> `cancelled`), not as a
        // squashed generic error (-> `internal`).
        const error =
          cause instanceof StreamBridge.PumpFailure
            ? causeError(cause.cause)
            : rejectionError(cause, handlerContext.signal);
        recordStatus(error.code);
        // Per semconv, only server-fault codes end the server span in an
        // error state; a cancelled or otherwise client-caused end closes
        // the span cleanly with the status attributes recorded.
        if (GrpcTracing.isServerError(error.code)) {
          spanExit = Exit.fail(error);
        }
        throw GrpcStatusError.toConnectError(error);
      } finally {
        if (!completed) {
          recordAbort();
        }
        try {
          await pump.close();
        } finally {
          await run(Scope.close(spanScope, spanExit));
        }
      }
    };

    // connect imposes four handler signatures, but the only real axis is how
    // the response is shaped (Promise vs async-generator); the request axis
    // is folded into {@link handlerInput}, which yields either the decoded
    // message or the decoded request stream.

    const effectImplementation =
      (method: Method, handler: EffectHandler) =>
      (request: unknown, handlerContext: HandlerContext) =>
        handleEffectCall(method, handlerContext, (callContext) =>
          handlerInput(method, request, handlerContext.signal).pipe(
            Effect.flatMap((input) => handler(input, callContext)),
            Effect.flatMap((value) => Codec.encodeOutput(method, value)),
          ),
        );

    const streamImplementation =
      (method: Method, handler: StreamHandler) =>
      (request: unknown, handlerContext: HandlerContext) =>
        handleStreamCall(method, handlerContext, (callContext) =>
          Stream.unwrap(
            handlerInput(method, request, handlerContext.signal).pipe(
              Effect.map((input) => handler(input, callContext)),
            ),
          ).pipe(
            Stream.mapEffect((value) => Codec.encodeOutput(method, value)),
          ),
        );

    const served = new Set<string>();
    for (const { service } of services) {
      if (served.has(service.desc.typeName)) {
        throw new Error(`Duplicate gRPC service: ${service.desc.typeName}`);
      }
      served.add(service.desc.typeName);
    }

    return (router) => {
      for (const { service, implementation } of services) {
        // A method left out is answered by connect itself, as `unimplemented`.
        const methods: Record<string, unknown> = {};
        for (const [name, method] of Object.entries(service.methods)) {
          const handler = implementation[name];
          if (handler === undefined) continue;
          // The cast re-attaches the `R` the run context already provides.
          methods[name] = isEffectKind(method.kind)
            ? effectImplementation(method, handler as EffectHandler)
            : streamImplementation(method, handler as StreamHandler);
        }
        router.service(service.desc, methods as never);
      }
    };
  });

/**
 * The handler's view of one call, built per RPC from connect's context (the
 * one interceptors have already run on). Metadata and method identity are
 * snapshots; the signal is connect's own, and the remaining time and typed
 * values are read from the call at the moment a handler asks.
 */
const makeCallContext = (
  method: Method,
  handlerContext: HandlerContext,
): CallContext => ({
  metadata: GrpcMetadata.fromHeaders(handlerContext.requestHeader),
  method: { name: method.name, kind: method.kind },
  signal: handlerContext.signal,
  remainingTimeoutMs: () => {
    const remaining = handlerContext.timeoutMs();
    return remaining === undefined ? undefined : Math.max(0, remaining);
  },
  getContextValue: (key) => handlerContext.values.get(key),
});

/**
 * Result of a spanned server call. Failures are carried as values so the
 * span can close cleanly for non-server-fault codes while the error is still
 * thrown to connect after the span has ended.
 */
type ServerCallOutcome =
  | { readonly ok: true; readonly value: unknown }
  | { readonly ok: false; readonly error: GrpcStatusError.GrpcStatusError };

type EffectHandler = (
  input: unknown,
  context: CallContext,
) => Effect.Effect<unknown, GrpcStatusError.GrpcStatusError>;

type StreamHandler = (
  input: unknown,
  context: CallContext,
) => Stream.Stream<unknown, GrpcStatusError.GrpcStatusError>;

/**
 * The value a handler is called with: message-request kinds get the decoded
 * request, stream-request kinds the decoded request stream.
 */
const handlerInput = (
  method: Method,
  request: unknown,
  signal: AbortSignal,
): Effect.Effect<unknown, GrpcStatusError.GrpcStatusError> =>
  method.kind === "unary" || method.kind === "server_streaming"
    ? Codec.decodeInput(method, request)
    : Effect.succeed(
        decodedRequestStream(method, request as AsyncIterable<unknown>, signal),
      );

const decodedRequestStream = (
  method: Method,
  requests: AsyncIterable<unknown>,
  signal: AbortSignal,
): Stream.Stream<unknown, GrpcStatusError.GrpcStatusError> =>
  StreamBridge.requestStream({
    requests,
    signal,
    onError: (cause) => GrpcStatusError.fromConnectError(cause),
    onCancelled: () => abortError(signal),
  }).pipe(Stream.mapEffect((message) => Codec.decodeInput(method, message)));

/**
 * The gRPC status for an aborted connect signal. connect-node enforces the
 * incoming `grpc-timeout` by aborting the handler signal with a
 * `deadline_exceeded` `ConnectError` as the abort reason; any other abort is
 * a client cancellation.
 */
const abortError = (
  signal: AbortSignal,
  cause?: unknown,
): GrpcStatusError.GrpcStatusError => {
  const reason: unknown = signal.reason;
  return reason instanceof ConnectError && reason.code === Code.DeadlineExceeded
    ? GrpcStatusError.deadlineExceeded("RPC deadline exceeded", cause ?? reason)
    : GrpcStatusError.cancelled("RPC cancelled", cause);
};

/**
 * Fails with the signal's abort status ({@link abortError}) when the connect
 * signal aborts, and never otherwise. Raced against the handler body in
 * `handleEffectCall` so a signal abort interrupts only the body fiber: the
 * surrounding spanned effect survives to record the status while the span is
 * still open and to close the span with the right exit instead of tearing it
 * down with an interrupt.
 */
const abortFailure = (
  signal: AbortSignal,
): Effect.Effect<never, GrpcStatusError.GrpcStatusError> =>
  Effect.callback((resume) => {
    const onAbort = () => resume(Effect.fail(abortError(signal)));
    if (signal.aborted) {
      onAbort();
      return;
    }
    signal.addEventListener("abort", onAbort, { once: true });
    return Effect.sync(() => signal.removeEventListener("abort", onAbort));
  });

/**
 * The single cause -> gRPC status mapper for every call shape: effect-shaped
 * calls run their handler's exit cause through it directly, and stream-shaped
 * calls feed it the cause surfaced by `StreamBridge.responsePump` (as a
 * {@link StreamBridge.PumpFailure}). An interrupt-only cause — a handler
 * interrupting itself — maps to `cancelled`, a `GrpcStatusError` failure
 * keeps its code, and everything else is a server fault (`internal`).
 */
const causeError = (
  cause: Cause.Cause<unknown>,
): GrpcStatusError.GrpcStatusError => {
  const failure = Option.getOrUndefined(Cause.findErrorOption(cause));
  if (failure !== undefined) {
    return failure instanceof GrpcStatusError.GrpcStatusError
      ? failure
      : GrpcStatusError.internal("RPC handler defect", failure);
  }
  return Cause.hasInterrupts(cause)
    ? GrpcStatusError.cancelled("RPC cancelled")
    : GrpcStatusError.internal("RPC handler defect", Cause.squash(cause));
};

const rejectionError = (
  cause: unknown,
  signal: AbortSignal,
): GrpcStatusError.GrpcStatusError =>
  cause instanceof GrpcStatusError.GrpcStatusError
    ? cause
    : signal.aborted
      ? abortError(signal, cause)
      : GrpcStatusError.internal("RPC handler defect", cause);
