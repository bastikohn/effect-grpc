import type { Transport } from "@connectrpc/connect";
import { createGrpcTransport } from "@connectrpc/connect-node";
import type { GrpcTransportOptions } from "@connectrpc/connect-node";
import type { Layer } from "effect";

import * as GrpcClient from "./GrpcClient.js";

export type { GrpcTransportOptions } from "@connectrpc/connect-node";

/**
 * First-class TLS configuration for {@link makeTransport} / {@link layerProtocol}.
 * All material is PEM-encoded. Requires an `https://` base URL; the options
 * are merged into connect-node's `nodeOptions` (and win over any TLS keys set
 * there directly).
 */
export interface TlsOptions {
  /**
   * PEM CA bundle used to verify the server certificate. Defaults to Node's
   * trust store — needed whenever the server certificate is not publicly
   * trusted (self-signed, private CA).
   */
  readonly ca?: string | Buffer;
  /** PEM client certificate (chain) presented to the server for mTLS. Requires `key`. */
  readonly cert?: string | Buffer;
  /** PEM private key for `cert`. Requires `cert`. */
  readonly key?: string | Buffer;
  /**
   * Set to `false` to skip server certificate verification. Development
   * only — this disables the authentication half of TLS.
   */
  readonly rejectUnauthorized?: boolean;
}

/** {@link GrpcTransportOptions} plus first-class TLS/mTLS configuration. */
export interface TransportOptions extends GrpcTransportOptions {
  /** TLS/mTLS configuration. Requires an `https://` `baseUrl`. */
  readonly tls?: TlsOptions;
}

/** {@link TransportOptions} plus the telemetry override of {@link layerProtocol}. */
export interface ProtocolOptions extends TransportOptions {
  /**
   * Overrides the address reported in client span attributes
   * (`server.address` / `server.port`). Defaults to `baseUrl`.
   */
  readonly serverAddress?: URL;
}

/**
 * Builds the native gRPC transport {@link layerProtocol} uses. Wraps connect-node's
 * `createGrpcTransport` so callers configure TLS (`tls` or raw `nodeOptions`),
 * interceptors, compression, and timeouts without depending on
 * `@connectrpc/connect-node`.
 *
 * Whether the connection uses TLS is decided by the `baseUrl` scheme
 * (`https://` vs `http://`); `tls` refines the handshake — trust anchor,
 * client certificate for mTLS — and therefore requires `https://`.
 */
export const makeTransport = (options: TransportOptions): Transport => {
  const { tls, ...transportOptions } = options;
  if (tls === undefined) {
    return createGrpcTransport(transportOptions);
  }
  if (new URL(options.baseUrl).protocol !== "https:") {
    throw new Error(
      `GrpcNodeClient: 'tls' requires an https:// baseUrl, got '${options.baseUrl}'`,
    );
  }
  if ((tls.cert === undefined) !== (tls.key === undefined)) {
    throw new Error(
      "GrpcNodeClient: mTLS requires both 'cert' and 'key' (got only one)",
    );
  }
  return createGrpcTransport({
    ...transportOptions,
    nodeOptions: {
      ...transportOptions.nodeOptions,
      ...(tls.ca !== undefined ? { ca: tls.ca } : {}),
      ...(tls.cert !== undefined ? { cert: tls.cert, key: tls.key } : {}),
      ...(tls.rejectUnauthorized !== undefined
        ? { rejectUnauthorized: tls.rejectUnauthorized }
        : {}),
    },
  });
};

/**
 * Provides `GrpcClient.Protocol` over native gRPC (HTTP/2) to `baseUrl` —
 * what generated clients need to run on Node. Takes every connect-node
 * transport option (`interceptors`, `nodeOptions`, `defaultTimeoutMs`, ...)
 * plus first-class `tls`.
 *
 * ```ts
 * const UsersLive = UserServiceClient.layer.pipe(
 *   Layer.provide(GrpcNodeClient.layerProtocol({ baseUrl: "http://localhost:50051" })),
 * );
 * ```
 */
export const layerProtocol = (
  options: ProtocolOptions,
): Layer.Layer<GrpcClient.Protocol> =>
  GrpcClient.layerProtocolConnect({
    transport: makeTransport(options),
    serverAddress: options.serverAddress ?? new URL(options.baseUrl),
  });
