import {
  Context,
  Effect,
  Layer,
  Schema,
  SchemaTransformation,
  Stream,
  SubscriptionRef,
} from "effect";

import * as GrpcClient from "./GrpcClient.js";
import * as GrpcServer from "./GrpcServer.js";
import * as GrpcService from "./GrpcService.js";
import * as GrpcStatusError from "./GrpcStatusError.js";
import * as HealthPb from "./internal/healthPb.js";

/**
 * Standard gRPC Health Checking Protocol (`grpc.health.v1.Health`), see
 * https://github.com/grpc/grpc/blob/master/doc/health-checking.md.
 *
 * The {@link GrpcHealth} service holds a per-service status map; {@link layer}
 * provides it, and {@link handlers} serves the `Health` RPCs next to the
 * application services:
 *
 * ```ts
 * GrpcNodeServer.layer({
 *   host, port,
 *   services: [UserServiceLive, GrpcHealth.handlers],
 * }).pipe(Layer.provide(GrpcHealth.layer))
 * ```
 *
 * Applications flip statuses through the service:
 *
 * ```ts
 * const health = yield* GrpcHealth.GrpcHealth;
 * yield* health.set("demo.v1.UserService", "SERVING");
 * ```
 */

/**
 * Serving status of a single service, as defined by
 * `grpc.health.v1.HealthCheckResponse.ServingStatus`. `SERVICE_UNKNOWN` is
 * only reported by `Watch` for services the server does not know about.
 */
const ServingStatuses = [
  "UNKNOWN",
  "SERVING",
  "NOT_SERVING",
  "SERVICE_UNKNOWN",
] as const;

export const ServingStatus = Schema.Literals(ServingStatuses);
export type ServingStatus = typeof ServingStatus.Type;

/**
 * A status as the wire carries it: the enum number. A number this version
 * does not know decodes to `UNKNOWN`, as the protocol asks of clients.
 */
const ServingStatusFromCode = Schema.Number.pipe(
  Schema.decodeTo(
    ServingStatus,
    SchemaTransformation.transform({
      decode: (code) => ServingStatuses[code] ?? "UNKNOWN",
      encode: (status) => ServingStatuses.indexOf(status),
    }),
  ),
);

export class HealthCheckRequest extends Schema.Opaque<HealthCheckRequest>()(
  Schema.Struct({ service: Schema.String }),
) {}

export class HealthCheckResponse extends Schema.Opaque<HealthCheckResponse>()(
  Schema.Struct({ status: ServingStatusFromCode }),
) {}

/** The `grpc.health.v1.Health` service. */
export const Health = GrpcService.make(HealthPb.Health, {
  check: { input: HealthCheckRequest, output: HealthCheckResponse },
  watch: { input: HealthCheckRequest, output: HealthCheckResponse },
});

/**
 * Mutable per-service health state backing the `grpc.health.v1.Health`
 * handlers. The empty-string service name (`""`) is the overall server
 * status, per the health checking spec.
 *
 * `check` follows `Health/Check` semantics: unknown services fail with
 * `not_found`. `watch` follows `Health/Watch` semantics: it emits the current
 * status immediately — `SERVICE_UNKNOWN` for unknown services — and then a
 * new element on every effective change (consecutive duplicates are
 * suppressed).
 */
export interface GrpcHealthService {
  /**
   * Current status of `service` (defaults to `""`, the overall server).
   * Fails with `not_found` when the service is not registered.
   */
  readonly check: (
    service?: string,
  ) => Effect.Effect<ServingStatus, GrpcStatusError.GrpcStatusError>;
  /**
   * Current status of `service` followed by every status change.
   * Unregistered services yield `SERVICE_UNKNOWN` (and resume with real
   * statuses once registered).
   */
  readonly watch: (service?: string) => Stream.Stream<ServingStatus>;
  /** Register `service` or update its status. Use `""` for the server. */
  readonly set: (service: string, status: ServingStatus) => Effect.Effect<void>;
  /** Unregister `service`: `check` fails, watchers see `SERVICE_UNKNOWN`. */
  readonly clear: (service: string) => Effect.Effect<void>;
}

export class GrpcHealth extends Context.Service<
  GrpcHealth,
  GrpcHealthService
>()("@effect-grpc/effect-grpc/GrpcHealth") {}

/**
 * The overall server (`""`) starts as `SERVING`, mirroring the reference
 * implementations (e.g. grpc-go's `health.NewServer`).
 */
export const make: Effect.Effect<GrpcHealthService> = Effect.gen(function* () {
  const statuses = yield* SubscriptionRef.make<
    ReadonlyMap<string, ServingStatus>
  >(new Map([["", "SERVING"]]));

  const check = (service = "") =>
    SubscriptionRef.get(statuses).pipe(
      Effect.flatMap((map) => {
        const status = map.get(service);
        return status === undefined
          ? Effect.fail(GrpcStatusError.notFound(`unknown service: ${service}`))
          : Effect.succeed(status);
      }),
    );

  const watch = (service = "") =>
    SubscriptionRef.changes(statuses).pipe(
      Stream.map((map): ServingStatus => map.get(service) ?? "SERVICE_UNKNOWN"),
      Stream.changes,
    );

  const set = (service: string, status: ServingStatus) =>
    SubscriptionRef.update(
      statuses,
      (map) =>
        new Map(map).set(service, status) as ReadonlyMap<string, ServingStatus>,
    );

  const clear = (service: string) =>
    SubscriptionRef.update(statuses, (map) => {
      if (!map.has(service)) return map;
      const next = new Map(map);
      next.delete(service);
      return next;
    });

  return { check, watch, set, clear } satisfies GrpcHealthService;
});

/** Provides {@link GrpcHealth} backed by an in-memory status map. */
export const layer: Layer.Layer<GrpcHealth> = Layer.effect(GrpcHealth, make);

/**
 * Serves the `grpc.health.v1.Health` RPCs from {@link GrpcHealth}: add it to
 * a server's `services` and provide {@link layer}.
 */
export const handlers: GrpcServer.Handlers<GrpcHealth> = GrpcServer.handlers(
  Health,
  {
    check: ({ service }) =>
      GrpcHealth.use((health) => health.check(service)).pipe(
        Effect.map((status) => ({ status })),
      ),
    watch: ({ service }) =>
      Stream.unwrap(
        GrpcHealth.use((health) => Effect.succeed(health.watch(service))),
      ).pipe(Stream.map((status) => ({ status }))),
  },
);

/** Client for the `grpc.health.v1.Health` service of a remote server. */
export class HealthClient extends Context.Service<
  HealthClient,
  GrpcClient.Client<typeof Health>
>()("grpc.health.v1.Health/Client") {
  static readonly layer = Layer.effect(HealthClient, GrpcClient.make(Health));
  static readonly layerTest = GrpcClient.layerTest(HealthClient, Health);
}
