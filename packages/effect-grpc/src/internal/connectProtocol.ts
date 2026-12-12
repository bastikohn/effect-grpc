import type { DescService } from "@bufbuild/protobuf";
import {
  createClient,
  type CallOptions as ConnectCallOptions,
  type Transport,
} from "@connectrpc/connect";
import { Cause, Effect, Exit, Option, Scope, Stream } from "effect";
import type * as Tracer from "effect/Tracer";

import type { CallOptions, ProtocolService } from "../GrpcClient.js";
import * as GrpcMetadata from "../GrpcMetadata.js";
import type { Method } from "../GrpcService.js";
import type { GrpcStatusCode } from "../GrpcStatusCode.js";
import * as GrpcStatusError from "../GrpcStatusError.js";
import { callTimeoutMs, validateCallMetadata } from "./callOptions.js";
import * as Codec from "./codec.js";
import * as StreamBridge from "./streamBridge.js";
import * as GrpcTracing from "./tracing.js";

/**
 * The connect {@link ProtocolService}: resolves the native connect client
 * method, translates normalized call options, delegates stream mechanics to
 * `streamBridge`, and maps connect failures to gRPC status. Tracing records
 * one semantic call outcome per invocation.
 */
export const makeConnect = Effect.fnUntraced(function* (options: {
  readonly transport: Transport;
  readonly serverAddress?: URL | undefined;
}): Effect.fn.Return<ProtocolService> {
  const context = yield* Effect.context<never>();

  // One connect client per service descriptor, built on first use.
  const clients = new Map<DescService, Record<string, ClientFn>>();

  const clientFn = (method: Method): ClientFn => {
    const service = method.desc.parent;
    let client = clients.get(service);
    if (!client) {
      client = createClient(service, options.transport) as Record<
        string,
        ClientFn
      >;
      clients.set(service, client);
    }
    return client[method.desc.localName] as ClientFn;
  };

  const openRequests = (
    method: Method,
    requests: Stream.Stream<unknown, unknown>,
    controller: AbortController,
  ) =>
    StreamBridge.requestPump(
      Stream.mapEffect(requests, (value) => Codec.encodeInput(method, value)),
      context,
      () => controller.abort(),
    );

  /**
   * Opens the client span of one call. `close` records the call's final
   * status and ends the span with an exit computed from it: per semconv
   * every non-OK client status is an error — including cancellation, which
   * surfaces as interruption or an early stream close, exits exporters
   * would otherwise map to OK. That is why the span is scope-managed
   * rather than an `Effect.withSpan`.
   */
  const openCallSpan = Effect.fnUntraced(function* (method: Method) {
    const scope = yield* Scope.make();
    const span = yield* Effect.makeSpanScoped(
      method.name,
      GrpcTracing.clientSpanOptions(method, options.serverAddress),
    ).pipe(Scope.provide(scope));
    const record = GrpcTracing.clientCallRecorder({
      method,
      span,
      context,
      serverAddress: options.serverAddress,
    });
    const close = (code: GrpcStatusCode | undefined) => {
      if (code !== undefined) record(code);
      return Scope.close(scope, GrpcTracing.clientSpanExit(code));
    };
    return { span, close };
  });

  /**
   * Runs an effect-shaped call (unary, client-streaming) inside its client
   * span. The status is read off the body's exit, so the body only makes
   * the call. Opening the span is uninterruptible so it cannot leak before
   * its close is registered.
   */
  const callEffect = <A, E>(
    method: Method,
    body: (span: Tracer.Span) => Effect.Effect<A, E>,
  ): Effect.Effect<A, E> =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const call = yield* openCallSpan(method);
        return yield* restore(
          body(call.span).pipe(Effect.withParentSpan(call.span)),
        ).pipe(Effect.onExit((exit) => call.close(exitStatus(exit))));
      }),
    );

  /**
   * Runs a stream-shaped call (server-streaming, bidi-streaming) inside
   * its client span, which closes with the stream's scope. The first
   * outcome is the call's status: a failed setup or response stream, a
   * natural end, or — when the scope closes on a live call before either,
   * because the consumer stopped early or was interrupted — `cancelled`.
   */
  const callStream = <E>(
    method: Method,
    body: (
      span: Tracer.Span,
    ) => Effect.Effect<Stream.Stream<unknown, E>, E, Scope.Scope>,
  ): Stream.Stream<unknown, E> =>
    Stream.unwrap(
      Effect.uninterruptible(
        Effect.gen(function* () {
          let status: GrpcStatusCode | undefined;
          let live = false;
          const settle = (code: GrpcStatusCode) => {
            status ??= code;
          };
          const call = yield* openCallSpan(method);
          // Registered before the body's finalizers, so it runs after them.
          yield* Effect.addFinalizer(() =>
            call.close(status ?? (live ? "cancelled" : undefined)),
          );
          return yield* body(call.span).pipe(
            Effect.map((responses) => {
              live = true;
              return responses.pipe(
                Stream.mapError((error) => {
                  settle(errorStatus(error));
                  return error;
                }),
                Stream.onEnd(Effect.sync(() => settle("ok"))),
              );
            }),
            // Surfaced as a failing stream so consumption drives closure.
            Effect.catch((error) => {
              settle(errorStatus(error));
              return Effect.succeed(Stream.fail(error));
            }),
          );
        }),
      ),
    );

  // Every shape validates its metadata first, so unsendable metadata — a
  // reserved key, a key or value no header can spell, a value contradicting
  // its key's `-bin` suffix — is an `invalid_argument` rather than a
  // header-construction throw.

  const unary = (method: Method, request: unknown, callOptions?: CallOptions) =>
    callEffect(method, (span) =>
      Effect.gen(function* () {
        yield* validateCallMetadata(callOptions);
        const message = yield* Codec.encodeInput(method, request);
        const response = yield* Effect.tryPromise({
          try: (signal) =>
            clientFn(method)(
              message,
              callOptionsFor(callOptions, span, signal),
            ) as Promise<unknown>,
          catch: GrpcStatusError.fromConnectError,
        });
        return yield* Codec.decodeOutput(method, response);
      }),
    );

  const serverStream = (
    method: Method,
    request: unknown,
    callOptions?: CallOptions,
  ) =>
    callStream<GrpcStatusError.GrpcStatusError>(method, (span) =>
      Effect.gen(function* () {
        yield* validateCallMetadata(callOptions);
        const message = yield* Codec.encodeInput(method, request);
        const controller = new AbortController();
        yield* Effect.addFinalizer(() => Effect.sync(() => controller.abort()));
        const responses = yield* Effect.try({
          try: () =>
            clientFn(method)(
              message,
              callOptionsFor(callOptions, span, controller.signal),
            ) as AsyncIterable<unknown>,
          catch: GrpcStatusError.fromConnectError,
        });
        return Stream.fromAsyncIterable(
          responses,
          GrpcStatusError.fromConnectError,
        ).pipe(Stream.mapEffect((value) => Codec.decodeOutput(method, value)));
      }),
    );

  const clientStream = <E>(
    method: Method,
    requests: Stream.Stream<unknown, E>,
    callOptions?: CallOptions,
  ) =>
    callEffect<unknown, GrpcStatusError.GrpcStatusError | E>(method, (span) =>
      Effect.gen(function* () {
        yield* validateCallMetadata(callOptions);
        const controller = new AbortController();
        const pump = openRequests(method, requests, controller);
        const result = yield* Effect.promise(
          async (signal): Promise<CallResult> => {
            const abort = () => controller.abort();
            signal.addEventListener("abort", abort, { once: true });
            try {
              const response = clientFn(method)(
                pump.iterable,
                callOptionsFor(callOptions, span, controller.signal),
              ) as Promise<unknown>;
              return { ok: true, value: await response };
            } catch (cause) {
              return { ok: false, cause };
            } finally {
              signal.removeEventListener("abort", abort);
              await pump.close();
            }
          },
        );
        if (result.ok) return yield* Codec.decodeOutput(method, result.value);
        // A failed request stream cancelled the call; the caller gets its
        // own error back rather than the resulting `cancelled`.
        const failure = pump.failure();
        return yield* Effect.fail(
          failure
            ? (failure.error as E)
            : GrpcStatusError.fromConnectError(result.cause),
        );
      }),
    );

  const bidiStream = <E>(
    method: Method,
    requests: Stream.Stream<unknown, E>,
    callOptions?: CallOptions,
  ) =>
    callStream<GrpcStatusError.GrpcStatusError | E>(method, (span) =>
      Effect.gen(function* () {
        yield* validateCallMetadata(callOptions);
        const controller = new AbortController();
        const pump = openRequests(method, requests, controller);
        yield* Effect.addFinalizer(() =>
          Effect.promise(() => {
            controller.abort();
            return pump.close();
          }),
        );
        const responses = yield* Effect.try({
          try: () =>
            clientFn(method)(
              pump.iterable,
              callOptionsFor(callOptions, span, controller.signal),
            ) as AsyncIterable<unknown>,
          catch: GrpcStatusError.fromConnectError,
        });
        return StreamBridge.responseStream(
          responses,
          pump,
          (cause): GrpcStatusError.GrpcStatusError | E =>
            GrpcStatusError.fromConnectError(cause),
        ).pipe(Stream.mapEffect((value) => Codec.decodeOutput(method, value)));
      }),
    );

  // The bodies work on `unknown`: a method's schemas, not its type
  // parameters, are what make a value the right shape.
  return { unary, serverStream, clientStream, bidiStream } as ProtocolService;
});

/** A method of connect's generated client, whatever its call shape. */
type ClientFn = (input: unknown, options?: ConnectCallOptions) => unknown;

type CallResult =
  | { readonly ok: true; readonly value: unknown }
  | { readonly ok: false; readonly cause: unknown };

/**
 * The status a failure stands for. An error that is not a gRPC status is the
 * caller's own, replayed from a failed request stream — which cancelled the
 * call.
 */
const errorStatus = (error: unknown): GrpcStatusCode =>
  error instanceof GrpcStatusError.GrpcStatusError ? error.code : "cancelled";

/** The status of a finished effect-shaped call; a defect has none. */
const exitStatus = (
  exit: Exit.Exit<unknown, unknown>,
): GrpcStatusCode | undefined => {
  if (Exit.isSuccess(exit)) return "ok";
  const error = Cause.findErrorOption(exit.cause);
  return Option.isSome(error)
    ? errorStatus(error.value)
    : Cause.hasInterrupts(exit.cause)
      ? "cancelled"
      : undefined;
};

const callOptionsFor = (
  options: CallOptions | undefined,
  span: Tracer.Span,
  signal: AbortSignal,
): ConnectCallOptions => {
  // Metadata has already been validated, so the codec
  // cannot be handed a value its key forbids.
  const headers = GrpcMetadata.toHeaders(
    options?.metadata ?? GrpcMetadata.empty,
  );
  // Propagation the caller supplies wins: a second header naming this
  // call's span would have the server parent to it instead.
  if (
    !headers.has("traceparent") &&
    !headers.has("b3") &&
    span.traceId !== "noop" &&
    span.spanId !== "noop"
  ) {
    const propagation = GrpcTracing.propagationHeaders(span);
    headers.set("b3", propagation["b3"]);
    headers.set("traceparent", propagation["traceparent"]);
  }
  const timeoutMs = callTimeoutMs(options);
  return { headers, signal, ...(timeoutMs === undefined ? {} : { timeoutMs }) };
};
