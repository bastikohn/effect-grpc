import * as http2 from "node:http2";
import type { AddressInfo } from "node:net";
import type { Interceptor } from "@connectrpc/connect";
import { connectNodeAdapter } from "@connectrpc/connect-node";
import { Effect, Layer, type Scope } from "effect";

import * as GrpcServer from "./GrpcServer.js";

/**
 * First-class TLS configuration for {@link make} / {@link layer}. All
 * material is PEM-encoded. When present, the server terminates TLS itself via
 * `http2.createSecureServer`; when absent, it speaks plaintext h2c.
 */
export interface TlsOptions {
  /** PEM private key for the server certificate. */
  readonly key: string | Buffer;
  /** PEM server certificate (chain). */
  readonly cert: string | Buffer;
  /**
   * PEM CA bundle used to verify client certificates. Setting it enables
   * mTLS: the handshake requires a client certificate signed by this CA and
   * rejects connections without one.
   */
  readonly clientCa?: string | Buffer;
}

export interface Options<
  H extends GrpcServer.Handlers<any> = GrpcServer.Handlers,
> {
  readonly host: string;
  /** The port to listen on; `0` picks a free one (see {@link Server.port}). */
  readonly port: number;
  /** What to serve: `GrpcServer.handlers(...)` values, one per service. */
  readonly services: ReadonlyArray<H>;
  /** Terminate TLS (and optionally require client certificates, i.e. mTLS). */
  readonly tls?: TlsOptions;
  /**
   * Native connect server interceptors, installed once for every service the
   * server serves (health and reflection included) and run once per RPC —
   * not per streamed message. The first interceptor sees a request first and
   * its response last. Values they attach with `request.contextValues` reach
   * handlers through `GrpcServer.CallContext.getContextValue`.
   */
  readonly interceptors?: ReadonlyArray<Interceptor>;
  /**
   * How long shutdown waits for open calls before destroying their
   * sessions. Defaults to 5 seconds.
   */
  readonly shutdownTimeoutMs?: number;
}

/** A listening server. */
export interface Server {
  readonly host: string;
  /** The port actually bound — the one to dial when `port: 0` was asked for. */
  readonly port: number;
}

/**
 * Starts a native gRPC (HTTP/2) server for `services` and returns once it is
 * listening. The server lives as long as the surrounding scope: closing it
 * stops accepting connections and drains open calls. Handlers run in the
 * context this effect is run in, which is where their requirements `R` are
 * provided.
 *
 * Provide those requirements around the scope the server lives in, not to
 * this effect alone: `make(options).pipe(Effect.provide(DbLive))` releases
 * `DbLive` as soon as the server is listening, while it goes on serving.
 * {@link layer} with `Layer.provide` gets the lifetimes right.
 *
 * Failing to bind (the port is taken, the certificate is unusable) is a
 * defect: it is a deployment error, not something a caller recovers from.
 */
export const make = Effect.fnUntraced(function* <
  H extends GrpcServer.Handlers<any>,
>(
  options: Options<H>,
): Effect.fn.Return<Server, never, Scope.Scope | GrpcServer.Requirements<H>> {
  const routes = yield* GrpcServer.toRoutes(options.services);
  const handler = connectNodeAdapter({
    routes,
    // connect wants a mutable array; copy so the caller's stays untouched.
    interceptors: [...(options.interceptors ?? [])],
  });
  // Past startup a server error — a failed accept when file descriptors run
  // out — is logged: left without a listener, it would crash the process.
  const runFork = Effect.runForkWith(yield* Effect.context<never>());
  const { port } = yield* Effect.acquireRelease(
    Effect.promise(() =>
      listen(options, handler, (error) => {
        runFork(Effect.logError("gRPC server error", error));
      }),
    ),
    ({ server, sessions, port }) =>
      Effect.promise(() =>
        closeServer(server, sessions, options.shutdownTimeoutMs ?? 5_000),
      ).pipe(
        Effect.andThen(
          Effect.logInfo(`gRPC server stopped on ${options.host}:${port}`),
        ),
      ),
  );
  const security =
    options.tls === undefined
      ? ""
      : options.tls.clientCa === undefined
        ? " (TLS)"
        : " (mTLS)";

  yield* Effect.logInfo(
    `gRPC server listening on ${options.host}:${port}${security}`,
  );
  return { host: options.host, port };
});

/**
 * {@link make} as a layer: the server runs for as long as the layer is alive,
 * so `Layer.launch` makes it the whole program.
 *
 * ```ts
 * const ServerLive = GrpcNodeServer.layer({
 *   host: "0.0.0.0",
 *   port: 50051,
 *   services: [UserServiceLive, GrpcHealth.handlers],
 * }).pipe(Layer.provide(GrpcHealth.layer));
 *
 * NodeRuntime.runMain(Layer.launch(ServerLive));
 * ```
 */
export const layer = <H extends GrpcServer.Handlers<any>>(
  options: Options<H>,
): Layer.Layer<never, never, GrpcServer.Requirements<H>> =>
  Layer.effectDiscard(make(options));

type NodeHttp2Server = http2.Http2Server | http2.Http2SecureServer;

/** A listening server and the live sessions {@link closeServer} must drain. */
interface ListeningServer {
  readonly server: NodeHttp2Server;
  readonly sessions: ReadonlySet<http2.ServerHttp2Session>;
  readonly port: number;
}

/**
 * Binds the server, resolving once it listens and rejecting if it cannot.
 * From then on its errors go to `onError`.
 */
const listen = (
  options: Pick<Options, "host" | "port" | "tls">,
  handler: ReturnType<typeof connectNodeAdapter>,
  onError: (error: Error) => void,
) =>
  new Promise<ListeningServer>((resolve, reject) => {
    const sessions = new Set<http2.ServerHttp2Session>();
    const server =
      options.tls === undefined
        ? http2.createServer(handler)
        : http2.createSecureServer(secureServerOptions(options.tls), handler);
    server.on("session", (session) => {
      sessions.add(session);
      session.once("close", () => {
        sessions.delete(session);
      });
    });
    const onBindError = (error: Error) => {
      server.off("listening", onListening);
      reject(error);
    };
    const onListening = () => {
      server.off("error", onBindError);
      server.on("error", onError);
      const { port } = server.address() as AddressInfo;
      resolve({ server, sessions, port });
    };
    server.once("error", onBindError);
    server.once("listening", onListening);
    server.listen(options.port, options.host);
  });

/**
 * Maps the first-class TLS options onto Node's secure-server options.
 * `clientCa` switches on mutual TLS: request a client certificate and reject
 * handshakes whose certificate does not chain to the given CA.
 */
const secureServerOptions = (tls: TlsOptions): http2.SecureServerOptions => ({
  key: tls.key,
  cert: tls.cert,
  ...(tls.clientCa !== undefined
    ? { ca: tls.clientCa, requestCert: true, rejectUnauthorized: true }
    : {}),
});

const closeServer = (
  server: NodeHttp2Server,
  sessions: ReadonlySet<http2.ServerHttp2Session>,
  shutdownTimeoutMs: number,
) =>
  new Promise<void>((resolve) => {
    let resolved = false;
    const resolveOnce = () => {
      if (resolved) return;
      resolved = true;
      clearTimeout(forceDestroy);
      resolve();
    };
    const forceDestroy = setTimeout(() => {
      // `close()` below already marked every session `closed`; one still
      // here has calls that did not finish in time.
      for (const session of sessions) {
        if (!session.destroyed) {
          session.destroy();
        }
      }
      resolveOnce();
    }, shutdownTimeoutMs);
    forceDestroy.unref();

    for (const session of sessions) {
      if (!session.closed && !session.destroyed) {
        session.close();
      }
    }
    server.close(resolveOnce);
  });
