import {
  type ConnectRouter,
  type ContextValues,
  createContextValues,
  type HandlerContext,
} from "@connectrpc/connect";
import { Effect } from "effect";

import * as GrpcServer from "../../src/GrpcServer.js";
import * as GrpcStatusError from "../../src/GrpcStatusError.js";

/**
 * A connect method implementation as `GrpcServer.toRoutes` registers it. The
 * intersection lets one type cover every call shape: effect-shaped calls are
 * awaited, stream-shaped calls iterated.
 */
export type ServerCall = (
  request: unknown,
  context: HandlerContext,
) => Promise<unknown> & AsyncIterable<unknown>;

/**
 * Runs `GrpcServer.toRoutes` against a fake router and returns the methods it
 * registered for `handlers`' service, by local name — the whole server
 * surface a test needs without booting an HTTP/2 listener.
 */
export const serverMethods = <R>(
  handlers: GrpcServer.Handlers<R>,
): Effect.Effect<Record<string, ServerCall>, never, R> =>
  Effect.map(GrpcServer.toRoutes([handlers]), (routes) => {
    let methods: Record<string, ServerCall> = {};
    routes({
      service: (_desc: unknown, implementation: Record<string, ServerCall>) => {
        methods = implementation;
      },
    } as unknown as ConnectRouter);
    return methods;
  });

/**
 * The connect handler context a server call is made with: the fields the
 * server reads, each fresh per fixture. `timeoutMs` is connect's live
 * remaining-time getter, so a test can move the clock between a handler's
 * reads; `values` is the per-call typed store interceptors fill.
 */
export const handlerContext = (options?: {
  readonly headers?: ConstructorParameters<typeof Headers>[0];
  readonly signal?: AbortSignal;
  readonly timeoutMs?: () => number | undefined;
  readonly values?: ContextValues;
}): HandlerContext =>
  ({
    requestHeader: new Headers(options?.headers),
    signal: options?.signal ?? new AbortController().signal,
    timeoutMs: options?.timeoutMs ?? (() => undefined),
    values: options?.values ?? createContextValues(),
  }) as HandlerContext;

/** A request stream of `StringValue` messages, as connect hands it over. */
export async function* messages(...values: ReadonlyArray<unknown>) {
  for (const value of values) yield { value };
}

/**
 * Drives one server call to its end: every response it produced, and the
 * status it failed with, if it failed.
 */
export const settle = (
  response: Promise<unknown> | AsyncIterable<unknown>,
): Effect.Effect<{
  readonly values: ReadonlyArray<unknown>;
  readonly error?: GrpcStatusError.GrpcStatusError;
}> =>
  Effect.promise(async () => {
    const values: Array<unknown> = [];
    try {
      if (Symbol.asyncIterator in response) {
        for await (const value of response) values.push(value);
      } else {
        values.push(await response);
      }
    } catch (cause) {
      return { values, error: GrpcStatusError.fromConnectError(cause) };
    }
    return { values };
  });
