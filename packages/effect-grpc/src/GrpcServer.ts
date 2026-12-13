import type { ConnectRouter, ContextKey } from "@connectrpc/connect";
import { Effect } from "effect";
import type { Scope, Stream } from "effect";

import type { CallOptions } from "./GrpcClient.js";
import type * as GrpcMetadata from "./GrpcMetadata.js";
import type { GrpcService, Method } from "./GrpcService.js";
import * as GrpcStatusError from "./GrpcStatusError.js";
import { callTimeoutMs } from "./internal/callOptions.js";
import { makeRoutes } from "./internal/connectServer.js";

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
   * outgoing `GrpcClient.CallOptions` means *no deadline*: forward it with
   * {@link forwardDeadline}, never by hand.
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
 * Options for a call a handler makes downstream, bounded by what is left of
 * the deadline of the call it is serving. A tighter `timeoutMs` in `options`
 * wins; everything else in `options` is kept. Once the incoming deadline has
 * elapsed it fails with `deadline_exceeded` instead of starting the call,
 * and a call that came without a deadline leaves `options` as they are.
 *
 * The remaining time is read when the effect runs, so run it right before
 * the downstream call and do not reuse its result for a later one.
 *
 * ```ts
 * get: (request, context) =>
 *   GrpcServer.forwardDeadline(context).pipe(
 *     Effect.flatMap((options) => inventory.reserve(request, options)),
 *   )
 * ```
 */
export const forwardDeadline = Effect.fnUntraced(function* (
  context: Pick<CallContext, "remainingTimeoutMs">,
  options?: CallOptions,
): Effect.fn.Return<CallOptions, GrpcStatusError.GrpcStatusError> {
  const remaining = context.remainingTimeoutMs();
  if (remaining === undefined) {
    return options ?? {};
  }
  if (remaining <= 0) {
    return yield* GrpcStatusError.deadlineExceeded(
      "The incoming deadline has elapsed",
    );
  }
  return {
    ...options,
    timeoutMs: Math.min(remaining, callTimeoutMs(options) ?? remaining),
  };
});

/**
 * The handler of one RPC, shaped by its call kind: effect-shaped kinds
 * (unary, client-streaming) return an `Effect`, stream-shaped kinds
 * (server-streaming, bidi-streaming) a `Stream`. Requests and responses are
 * domain values — the server owns the codecs. Each call runs in a `Scope` of
 * its own, closed when the call ends, so a handler may acquire resources.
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
 *
 * Write a handler that needs services as a function of its request. The
 * requirements of a point-free one (`chat: Stream.mapEffect(save)`) cannot be
 * read off its generic type, so they come out as `unknown` and the server
 * will not typecheck until the handler takes its request stream explicitly.
 */
export const handlers = <
  Service extends GrpcService,
  Impl extends Implementation<Service, any>,
>(
  service: Service,
  implementation: Impl,
): Handlers<ImplementationRequirements<Impl>> => ({ service, implementation });

/**
 * The services the handlers of an implementation require. {@link handlers}
 * infers the implementation as a whole and reads `R` off it: TypeScript
 * cannot infer `R` through `Implementation<Service, R>` while `Service` is
 * itself being inferred, nor a union of `R`s from several handlers. The
 * per-call `Scope` is the server's to provide.
 */
export type ImplementationRequirements<Impl> = Exclude<
  HandlerRequirements<Impl[keyof Impl]>,
  Scope.Scope
>;

// Checked against "needs nothing" first: assignability instantiates a
// generic point-free handler (`Stream.map(f)`), where `infer` sees `unknown`.
type HandlerRequirements<H> = H extends (
  ...args: never
) => Effect.Effect<any, any, never> | Stream.Stream<any, any, never>
  ? never
  : H extends (
        ...args: never
      ) => Effect.Effect<any, any, infer R> | Stream.Stream<any, any, infer R>
    ? R
    : never;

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
  makeRoutes<Requirements<H>>(services);
