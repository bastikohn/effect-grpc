import { Effect } from "effect";

import { type GrpcServer } from "@effect-grpc/effect-grpc";
import { GrpcNodeClient, GrpcNodeServer } from "@effect-grpc/effect-grpc/node";

/**
 * Serves `options` on a free local port for as long as `use` runs, handing
 * it the server's base URL.
 */
export const withServer = <A, E, R, H extends GrpcServer.Handlers<any>>(
  options: Omit<GrpcNodeServer.Options<H>, "host" | "port">,
  use: (baseUrl: string) => Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R | GrpcServer.Requirements<H>> =>
  Effect.scoped(
    Effect.gen(function* () {
      const { port } = yield* GrpcNodeServer.make({
        ...options,
        host: "127.0.0.1",
        port: 0,
      });
      const scheme = options.tls === undefined ? "http" : "https";
      return yield* use(`${scheme}://127.0.0.1:${port}`);
    }),
  );

/** The native client protocol the tests dial servers with. */
export const protocol = (
  baseUrl: string,
  options?: Omit<GrpcNodeClient.ProtocolOptions, "baseUrl">,
) =>
  GrpcNodeClient.layerProtocol({
    baseUrl,
    defaultTimeoutMs: 1_000,
    ...options,
  });
