import type { DescService } from "@bufbuild/protobuf";
import {
  createClient,
  type CallOptions as ConnectCallOptions,
  type Transport,
} from "@connectrpc/connect";
import { Effect, Scope, Stream } from "effect";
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
export const makeConnect = (options: {
  readonly transport: Transport;
  readonly serverAddress?: URL | undefined;
}): Effect.Effect<ProtocolService> =>
  Effect.gen(function* () {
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

    // `Effect.suspend` keeps the status recorder execution-local, so
    // re-running the returned effect cannot share mutable call state across
    // executions. The span is scope-managed (not `Effect.withSpan`) so it
    // can close with an exit computed from the recorded status: per semconv
    // every non-OK client status is an error — including cancellation, which
    // surfaces as interruption and would otherwise end the span with an
    // interrupt-only exit that exporters map to OK.
    const withCallSpanEffect = <A, E>(
      method: Method,
      body: (call: CallSpan) => Effect.Effect<A, E>,
    ): Effect.Effect<A, E> =>
      Effect.suspend(() => {
        let finalCode: GrpcStatusCode | undefined;
        return Effect.uninterruptibleMask((restore) =>
          Effect.gen(function* () {
            const spanScope = yield* Scope.make();
            const call = yield* makeCallSpan(
              method,
              spanScope,
              (code) => (finalCode ??= code),
            );
            return yield* restore(
              body(call).pipe(
                Effect.onInterrupt(() =>
                  Effect.sync(() => call.record("cancelled")),
                ),
                Effect.withParentSpan(call.span),
              ),
            ).pipe(
              Effect.onExit(() =>
                Scope.close(spanScope, GrpcTracing.clientSpanExit(finalCode)),
              ),
            );
          }),
        );
      });

    // Stream variant: the span closes when the stream scope does, with an
    // exit computed from the recorded status — an early consumer close ends
    // the scope with a successful exit, but per semconv the resulting
    // CANCELLED status is an error on the client span. The setup effect is
    // uninterruptible so the span scope cannot leak between creation and
    // finalizer registration.
    const withCallSpanStream = <E>(
      method: Method,
      body: (
        call: CallSpan,
      ) => Effect.Effect<Stream.Stream<unknown, E>, E, Scope.Scope>,
    ): Stream.Stream<unknown, E> =>
      Stream.unwrap(
        Effect.uninterruptible(
          Effect.gen(function* () {
            let finalCode: GrpcStatusCode | undefined;
            const spanScope = yield* Scope.make();
            const call = yield* makeCallSpan(
              method,
              spanScope,
              (code) => (finalCode ??= code),
            );
            // Registered before the body's finalizers, so it runs after
            // them (LIFO) and closes the span with the final status.
            yield* Effect.addFinalizer(() =>
              Scope.close(spanScope, GrpcTracing.clientSpanExit(finalCode)),
            );
            // Body failures have already recorded their status; surface
            // them as a failing stream so consumption drives span closure.
            return yield* body(call).pipe(
              Effect.catch((error) =>
                Effect.succeed(Stream.fail(error) as Stream.Stream<unknown, E>),
              ),
            );
          }),
        ),
      );

    const makeCallSpan = (
      method: Method,
      spanScope: Scope.Scope,
      onCode: (code: GrpcStatusCode) => void,
    ): Effect.Effect<CallSpan> =>
      Effect.gen(function* () {
        const span = yield* Effect.makeSpanScoped(
          method.name,
          GrpcTracing.clientSpanOptions(method, options.serverAddress),
        ).pipe(Scope.provide(spanScope));
        const baseRecord = GrpcTracing.clientCallRecorder({
          method,
          span,
          context,
          serverAddress: options.serverAddress,
        });
        const record: GrpcTracing.StatusRecorder = (code) => {
          onCode(code);
          baseRecord(code);
        };
        return { span, record };
      });

    // Reject unsendable metadata up front — a reserved key, a key or value
    // no header can spell, a value contradicting its key's `-bin` suffix — so
    // it is a recorded `invalid_argument` on every shape rather than a
    // header-construction throw (a defect on streaming shapes, a generic
    // `unknown` on unary).
    const recordMetadata = (
      options: CallOptions | undefined,
      record: GrpcTracing.StatusRecorder,
    ) => validateCallMetadata(options).pipe(recorded(record));

    /**
     * Records a failing step's status on its way out. Every step of every
     * shape has to do this before propagating, so it is spelled once.
     */
    const recorded =
      (record: GrpcTracing.StatusRecorder) =>
      <A>(
        effect: Effect.Effect<A, GrpcStatusError.GrpcStatusError>,
      ): Effect.Effect<A, GrpcStatusError.GrpcStatusError> =>
        Effect.mapError(effect, (error) => {
          record(error.code);
          return error;
        });

    /** {@link recorded} for the response half of a stream-shaped call. */
    const recordedStream =
      (record: GrpcTracing.StatusRecorder) =>
      <A>(
        stream: Stream.Stream<A, GrpcStatusError.GrpcStatusError>,
      ): Stream.Stream<A, GrpcStatusError.GrpcStatusError> =>
        Stream.mapError(stream, (error) => {
          record(error.code);
          return error;
        });

    const invokeStream = (
      invoke: () => AsyncIterable<unknown>,
      record: GrpcTracing.StatusRecorder,
    ) =>
      Effect.try({
        try: invoke,
        catch: (cause) => {
          const error = GrpcStatusError.fromConnectError(cause);
          record(error.code);
          return error;
        },
      });

    const unary = (
      method: Method,
      request: unknown,
      callOptions?: CallOptions,
    ) =>
      withCallSpanEffect(method, ({ span, record }) =>
        Effect.gen(function* () {
          yield* recordMetadata(callOptions, record);
          const message = yield* Codec.encodeInput(method, request).pipe(
            recorded(record),
          );
          const value = yield* Effect.tryPromise({
            try: (signal) =>
              clientFn(method)(
                message,
                callOptionsFor(callOptions, span, signal),
              ) as Promise<unknown>,
            catch: (cause) => {
              const error = GrpcStatusError.fromConnectError(cause);
              record(error.code);
              return error;
            },
          });
          const response = yield* Codec.decodeOutput(method, value).pipe(
            recorded(record),
          );
          record("ok");
          return response;
        }),
      );

    const serverStream = (
      method: Method,
      request: unknown,
      callOptions?: CallOptions,
    ) =>
      withCallSpanStream<GrpcStatusError.GrpcStatusError>(
        method,
        ({ span, record }) =>
          Effect.gen(function* () {
            yield* recordMetadata(callOptions, record);
            const message = yield* Codec.encodeInput(method, request).pipe(
              recorded(record),
            );
            const controller = new AbortController();
            // An early consumer close aborts a live call, so the
            // finalizer's `cancelled` is correct for what remains; natural
            // completion and failures have already recorded first.
            yield* Effect.addFinalizer(() =>
              Effect.sync(() => {
                controller.abort();
                record("cancelled");
              }),
            );
            const responses = yield* invokeStream(
              () =>
                clientFn(method)(
                  message,
                  callOptionsFor(callOptions, span, controller.signal),
                ) as AsyncIterable<unknown>,
              record,
            );
            return Stream.fromAsyncIterable(responses, (cause) =>
              GrpcStatusError.fromConnectError(cause),
            ).pipe(
              Stream.mapEffect((value) => Codec.decodeOutput(method, value)),
              recordedStream(record),
              Stream.onEnd(Effect.sync(() => record("ok"))),
            );
          }),
      );

    const clientStream = <E>(
      method: Method,
      requests: Stream.Stream<unknown, E>,
      callOptions?: CallOptions,
    ) =>
      withCallSpanEffect<unknown, GrpcStatusError.GrpcStatusError | E>(
        method,
        ({ span, record }) =>
          Effect.gen(function* () {
            yield* recordMetadata(callOptions, record);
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
            if (!result.ok) {
              const failure = pump.failure();
              if (failure) {
                record(streamingFailureCode(failure.error));
                return yield* Effect.fail(failure.error as E);
              }
              const error = GrpcStatusError.fromConnectError(result.cause);
              record(error.code);
              return yield* Effect.fail(error);
            }
            const response = yield* Codec.decodeOutput(
              method,
              result.value,
            ).pipe(recorded(record));
            record("ok");
            return response;
          }),
      );

    const bidiStream = <E>(
      method: Method,
      requests: Stream.Stream<unknown, E>,
      callOptions?: CallOptions,
    ) =>
      withCallSpanStream<GrpcStatusError.GrpcStatusError | E>(
        method,
        ({ span, record }) =>
          Effect.gen(function* () {
            yield* recordMetadata(callOptions, record);
            const controller = new AbortController();
            const pump = openRequests(method, requests, controller);
            // `record` keeps only the first status. Natural completion and
            // failures record below; any earlier scope close (consumer
            // short-circuiting via `Stream.take`, interruption) aborts a
            // live call, so the finalizer's `cancelled` is correct for what
            // remains.
            yield* Effect.addFinalizer(() =>
              Effect.promise(async () => {
                controller.abort();
                await pump.close();
                record("cancelled");
              }),
            );
            const responses = yield* invokeStream(
              () =>
                clientFn(method)(
                  pump.iterable,
                  callOptionsFor(callOptions, span, controller.signal),
                ) as AsyncIterable<unknown>,
              record,
            );
            return StreamBridge.responseStream(
              responses,
              pump,
              (cause): GrpcStatusError.GrpcStatusError | E =>
                GrpcStatusError.fromConnectError(cause),
            ).pipe(
              Stream.mapEffect((value) => Codec.decodeOutput(method, value)),
              Stream.mapError((error) => {
                record(streamingFailureCode(error));
                return error;
              }),
              Stream.onEnd(Effect.sync(() => record("ok"))),
            );
          }),
      );

    // The bodies work on `unknown`: a method's schemas, not its type
    // parameters, are what make a value the right shape.
    return { unary, serverStream, clientStream, bidiStream } as ProtocolService;
  });

/** A method of connect's generated client, whatever its call shape. */
type ClientFn = (input: unknown, options?: ConnectCallOptions) => unknown;

interface CallSpan {
  readonly span: Tracer.Span;
  readonly record: GrpcTracing.StatusRecorder;
}

type CallResult =
  | { readonly ok: true; readonly value: unknown }
  | { readonly ok: false; readonly cause: unknown };

const streamingFailureCode = (error: unknown): GrpcStatusCode =>
  error instanceof GrpcStatusError.GrpcStatusError ? error.code : "cancelled";

const callOptionsFor = (
  options: CallOptions | undefined,
  span: Tracer.Span,
  signal: AbortSignal,
): ConnectCallOptions => {
  // Metadata has already been validated by `recordMetadata`, so the codec
  // cannot be handed a value its key forbids.
  const headers = GrpcMetadata.toHeaders(
    options?.metadata ?? GrpcMetadata.empty,
  );
  if (
    !headers.has("traceparent") &&
    span.traceId !== "noop" &&
    span.spanId !== "noop"
  ) {
    const propagation = GrpcTracing.propagationHeaders(span);
    if (!headers.has("b3")) {
      headers.set("b3", propagation["b3"]);
    }
    headers.set("traceparent", propagation["traceparent"]);
  }
  const timeoutMs = callTimeoutMs(options);
  return { headers, signal, ...(timeoutMs === undefined ? {} : { timeoutMs }) };
};
