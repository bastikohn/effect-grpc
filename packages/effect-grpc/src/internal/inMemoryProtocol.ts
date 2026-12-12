import type { ContextKey } from "@connectrpc/connect";
import {
  Channel,
  Context,
  Effect,
  Exit,
  Fiber,
  Scope,
  Stream,
  Tracer,
} from "effect";

import type { CallOptions, ProtocolService } from "../GrpcClient.js";
import * as GrpcMetadata from "../GrpcMetadata.js";
import type { CallContext, Handlers } from "../GrpcServer.js";
import type { Method } from "../GrpcService.js";
import * as GrpcStatusError from "../GrpcStatusError.js";
import { callTimeoutMs, validateCallMetadata } from "./callOptions.js";

/**
 * The in-memory {@link ProtocolService}: dispatches to the handlers a server
 * would run, with the call semantics of the connect protocol but at
 * domain-value level — no sockets, protobuf messages, or HTTP/2.
 * Interruption and stream finalization propagate naturally because caller
 * and handler share a fiber.
 */
export const makeInMemory = <R>(
  services: ReadonlyArray<Handlers<R>>,
): Effect.Effect<ProtocolService, never, R> =>
  Effect.map(Effect.context<R>(), (context) => {
    const handlers = new Map<string, Handler>();
    for (const { service, implementation } of services) {
      for (const [name, method] of Object.entries(service.methods)) {
        const handler = implementation[name];
        if (handler !== undefined) {
          handlers.set(
            method.name,
            (handler as unknown as Handler).bind(implementation),
          );
        }
      }
    }

    // As on a server, handlers run with the services the layer was built
    // with, even where the caller holds its own. Only the span is the
    // caller's: there is no server span in memory to parent theirs.
    const handlerContext = Context.omit(Tracer.ParentSpan)(context);
    const provide = (callContext: Context.Context<never>) =>
      Context.merge(callContext, handlerContext);

    /**
     * The handler's result for one call, or the `unimplemented` failure of a
     * method nobody implements. Evaluated lazily, per execution, after the
     * call's metadata has been validated.
     */
    const invoke = (
      method: Method,
      input: unknown,
      options: CallOptions | undefined,
    ): Effect.Effect<unknown, GrpcStatusError.GrpcStatusError> =>
      validateCallMetadata(options).pipe(
        Effect.flatMap(() => {
          const handler = handlers.get(method.name);
          return handler === undefined
            ? Effect.fail(
                GrpcStatusError.unimplemented(`No handler for ${method.name}`),
              )
            : Effect.sync(() => handler(input, callContextOf(method, options)));
        }),
      );

    const effectCall = (
      method: Method,
      input: unknown,
      options: CallOptions | undefined,
    ) =>
      invoke(method, input, options).pipe(
        Effect.flatMap((result) =>
          withDeadline(
            Effect.updateContext(
              Effect.scoped(result as HandlerEffect),
              provide,
            ),
            callTimeoutMs(options),
          ),
        ),
      );

    const streamCall = (
      method: Method,
      input: unknown,
      options: CallOptions | undefined,
    ) =>
      Stream.unwrap(
        invoke(method, input, options).pipe(
          Effect.map((result) =>
            withStreamDeadline(
              Stream.updateContext(
                Stream.scoped(result as HandlerStream),
                provide,
              ),
              callTimeoutMs(options),
            ),
          ),
        ),
      );

    const clientStream = <E>(
      method: Method,
      requests: Stream.Stream<unknown, E>,
      options?: CallOptions,
    ) =>
      // Execution-local failure capture: like the wire, the handler observes
      // a failed request stream as `cancelled` while the caller gets its
      // original error replayed.
      Effect.suspend(() => {
        const replay = sourceReplay(requests);
        return effectCall(method, replay.requests, options).pipe(
          Effect.mapError(replay.restore),
          Effect.tap(() => replay.failIfCaptured),
        );
      });

    const bidiStream = <E>(
      method: Method,
      requests: Stream.Stream<unknown, E>,
      options?: CallOptions,
    ) =>
      Stream.suspend(() => {
        const replay = sourceReplay(requests);
        // As for client-streaming, the deadline sits inside source replay:
        // it bounds the handler — request and response work alike — while a
        // request-stream failure already captured still reaches the caller
        // as its own error, not as `deadline_exceeded`.
        return streamCall(method, replay.requests, options).pipe(
          Stream.mapError(replay.restore),
          Stream.mapEffect((value) =>
            replay.failIfCaptured.pipe(Effect.as(value)),
          ),
          Stream.concat(
            Stream.fromEffect(replay.failIfCaptured).pipe(Stream.drain),
          ),
        );
      });

    // The bodies work on `unknown`: handlers are typed against the service
    // where they are written, not here.
    return {
      unary: effectCall,
      serverStream: streamCall,
      clientStream,
      bidiStream,
    } as ProtocolService;
  });

type HandlerEffect = Effect.Effect<unknown, GrpcStatusError.GrpcStatusError>;
type HandlerStream = Stream.Stream<unknown, GrpcStatusError.GrpcStatusError>;
type Handler = (
  input: unknown,
  context: CallContext,
) => HandlerEffect | HandlerStream;

/**
 * What a server would hand the handler for this call. Metadata is
 * round-tripped through the wire codec so the handler observes exactly what
 * a server would: lowercased keys, `-bin` values decoded back to bytes,
 * repeated keys joined the way `Headers` joins them. The deadline counts
 * down from here; a non-positive timeout puts no `grpc-timeout` on the wire,
 * so the handler sees none. There are no interceptors in memory, so a
 * context key always yields its default, and the signal never aborts.
 */
const callContextOf = (
  method: Method,
  options: CallOptions | undefined,
): CallContext => {
  const timeoutMs = callTimeoutMs(options);
  const deadline =
    timeoutMs === undefined ? undefined : performance.now() + timeoutMs;
  return {
    metadata: GrpcMetadata.fromHeaders(
      GrpcMetadata.toHeaders(options?.metadata ?? GrpcMetadata.empty),
    ),
    method: { name: method.name, kind: method.kind },
    signal: neverAborted,
    remainingTimeoutMs: () =>
      deadline === undefined
        ? undefined
        : Math.max(0, deadline - performance.now()),
    getContextValue: <T>(key: ContextKey<T>) => key.defaultValue,
  };
};

const neverAborted = new AbortController().signal;

const withDeadline = (
  effect: Effect.Effect<unknown, GrpcStatusError.GrpcStatusError>,
  timeoutMs: number | undefined,
) =>
  timeoutMs === undefined
    ? effect
    : Effect.timeoutOrElse(effect, {
        duration: timeoutMs,
        orElse: () => Effect.fail(deadlineExceeded()),
      });

// The stream counterpart of `withDeadline`: one timer for the whole call,
// started before the handler's stream is even set up. `Stream.timeout`
// would not do — it restarts per pull, turning the deadline into an
// inactivity window that a chatty stream never trips. Nor would
// `Stream.interruptWhen`: it only surfaces the timer's failure on the
// consumer's next pull, so a consumer holding the stream open while it
// processes a response would leave the producer running past the deadline.
// Instead the producer gets a scope of its own that the timer closes at
// expiry, whether or not anyone is pulling. Setup and every pull run in
// fibers that scope owns, so closing it interrupts whichever is in flight
// — a setup that is slow or never completes included — then the producer's
// finalizers run, and everything from then on fails with
// `deadline_exceeded`.
const withStreamDeadline = <A, E>(
  stream: Stream.Stream<A, E>,
  timeoutMs: number | undefined,
): Stream.Stream<A, E | GrpcStatusError.GrpcStatusError> =>
  timeoutMs === undefined
    ? stream
    : Stream.fromChannel(
        Channel.fromTransform((_upstream, scope) =>
          Effect.gen(function* () {
            const producer = yield* Scope.fork(scope);
            let expired: GrpcStatusError.GrpcStatusError | undefined;
            // Bound to the call's scope, so completion or an early
            // consumer close cancels the timer along with everything else.
            yield* Effect.forkIn(
              Effect.sleep(timeoutMs).pipe(
                Effect.andThen(
                  Effect.suspend(() => {
                    expired = deadlineExceeded();
                    // The failed pull closes the call scope and interrupts
                    // this timer. Finish producer cleanup before that close
                    // returns, including asynchronous finalizers.
                    return Effect.uninterruptible(
                      Scope.close(producer, Exit.fail(expired)),
                    );
                  }),
                ),
              ),
              scope,
              { startImmediately: true },
            );
            // Runs `effect` in a fiber the producer scope owns, so closing
            // the scope interrupts it before the producer's finalizers run.
            // `expired` is set before the close, so an interrupted run
            // reports the deadline, not a bare interruption.
            const owned = <X, X2, R>(
              effect: Effect.Effect<X, X2, R>,
            ): Effect.Effect<X, X2 | GrpcStatusError.GrpcStatusError, R> =>
              Effect.suspend(() =>
                expired
                  ? Effect.fail(expired)
                  : Effect.forkIn(effect, producer).pipe(
                      Effect.flatMap(Fiber.join),
                      Effect.catchCause(
                        (
                          cause,
                        ): Effect.Effect<
                          never,
                          X2 | GrpcStatusError.GrpcStatusError
                        > =>
                          expired
                            ? Effect.fail(expired)
                            : Effect.failCause(cause),
                      ),
                    ),
              );
            // Setup — `Stream.toPull` runs the handler stream's own
            // acquisition, which may be slow or never finish — is owned the
            // same way as every pull after it, with the timer already
            // running.
            const pull = yield* owned(
              Stream.toPull(stream).pipe(Scope.provide(producer)),
            );
            return owned(pull);
          }),
        ),
      );

/** The one status every shape fails with when its deadline expires. */
const deadlineExceeded = () =>
  GrpcStatusError.deadlineExceeded("RPC deadline exceeded");

/**
 * Mirrors the wire's source-failure policy: gRPC has no channel for an
 * arbitrary client stream error, so the server side sees `cancelled` and the
 * caller's original error is replayed once the call fails.
 */
const sourceReplay = <A, E>(requests: Stream.Stream<A, E>) => {
  let failure: { readonly error: E } | undefined;
  return {
    requests: Stream.mapError(requests, (error) => {
      failure ??= { error };
      return GrpcStatusError.cancelled("RPC cancelled", error);
    }),
    restore: (
      error: GrpcStatusError.GrpcStatusError,
    ): GrpcStatusError.GrpcStatusError | E => (failure ? failure.error : error),
    failIfCaptured: Effect.suspend(() =>
      failure ? Effect.fail(failure.error) : Effect.void,
    ),
  };
};
