import type { DescService } from "@bufbuild/protobuf";
import { Effect, Schema } from "effect";

import * as GrpcStatusError from "./GrpcStatusError.js";

export type GrpcMethodKind =
  | "unary"
  | "server-streaming"
  | "client-streaming"
  | "bidi-streaming";

export interface GrpcMethodEntry<Kind extends GrpcMethodKind = GrpcMethodKind> {
  readonly kind: Kind;
  readonly tag: string;
  readonly service: DescService;
  readonly localName: string;
  /**
   * The request message: decoded side is the domain value, encoded side is
   * the protobuf-es message of the method's input type.
   */
  readonly payloadSchema: Schema.Codec<unknown, unknown>;
  /** The response message, shaped like {@link payloadSchema}. */
  readonly successSchema: Schema.Codec<unknown, unknown>;
}

export type GrpcMethodRegistry = ReadonlyMap<string, GrpcMethodEntry>;

/**
 * Looks up a method by tag and validates its cardinality in one step, so
 * callers cannot dispatch a tag to the wrong call shape.
 */
export const lookup = <K extends GrpcMethodKind>(
  registry: GrpcMethodRegistry,
  tag: string,
  kind: K,
): GrpcMethodEntry<K> | undefined => {
  const entry = registry.get(tag);
  return entry && entry.kind === kind
    ? (entry as GrpcMethodEntry<K>)
    : undefined;
};

/**
 * Merges per-service registries into one, enforcing the construction
 * invariant that a tag resolves to exactly one method.
 *
 * @throws `Error` on a duplicate tag. Registry composition is construction
 * work, so a violated invariant is a defect (wiring bug), not a typed
 * failure a caller is expected to recover from.
 */
export const merge = (
  registries: Iterable<GrpcMethodRegistry>,
): GrpcMethodRegistry => {
  const merged = new Map<string, GrpcMethodEntry>();
  for (const registry of registries) {
    for (const [tag, entry] of registry) {
      if (merged.has(tag)) {
        throw new Error(`Duplicate gRPC RPC tag: ${tag}`);
      }
      merged.set(tag, entry);
    }
  }
  return merged;
};

/** Groups entries by their service descriptor, e.g. for route registration. */
export const groupByService = (
  registry: GrpcMethodRegistry,
): ReadonlyMap<DescService, ReadonlyArray<GrpcMethodEntry>> => {
  const groups = new Map<DescService, Array<GrpcMethodEntry>>();
  for (const entry of registry.values()) {
    const group = groups.get(entry.service);
    if (group) {
      group.push(entry);
    } else {
      groups.set(entry.service, [entry]);
    }
  }
  return groups;
};

/*
 * Conversions between domain values and wire messages, with one error
 * policy: request-payload problems are the caller's fault
 * (`invalid_argument`), response-payload problems are the producer's fault
 * (`internal`). The method's schemas are the sole codec authority: their
 * encoded side is the protobuf-es message, so one schema pass is the whole
 * conversion on both protocol sides.
 */

/** Client side: domain request value -> wire request message. */
export const encodeRequest = (
  entry: GrpcMethodEntry,
  value: unknown,
): Effect.Effect<unknown, GrpcStatusError.GrpcStatusError> =>
  Effect.try({
    try: () => payloadCodec(entry).encode(value),
    catch: invalidRequest,
  });

/** Server side: wire request message -> domain request value. */
export const decodeRequest = (
  entry: GrpcMethodEntry,
  message: unknown,
): Effect.Effect<unknown, GrpcStatusError.GrpcStatusError> =>
  Effect.try({
    try: () => payloadCodec(entry).decode(message),
    catch: invalidRequest,
  });

/** Server side: domain response value -> wire response message. */
export const encodeResponse = (
  entry: GrpcMethodEntry,
  value: unknown,
): Effect.Effect<unknown, GrpcStatusError.GrpcStatusError> =>
  Effect.try({
    try: () => successCodec(entry).encode(value),
    catch: invalidResponse,
  });

/** Client side: wire response message -> domain response value. */
export const decodeResponse = (
  entry: GrpcMethodEntry,
  message: unknown,
): Effect.Effect<unknown, GrpcStatusError.GrpcStatusError> =>
  Effect.try({
    try: () => successCodec(entry).decode(message),
    catch: invalidResponse,
  });

const invalidRequest = (cause: unknown) =>
  GrpcStatusError.invalidArgument("Invalid gRPC request payload", cause);

const invalidResponse = (cause: unknown) =>
  GrpcStatusError.internal("Invalid gRPC response payload", cause);

interface PreparedCodec {
  readonly encode: (value: unknown) => unknown;
  readonly decode: (value: unknown) => unknown;
}

/*
 * The payload and success codecs are cached separately so each direction is
 * only built when its side is exercised — a success-schema construction
 * failure must surface under the response policy (`internal`), never inside
 * a request conversion as `invalid_argument`.
 */
const payloadCodecs = new WeakMap<GrpcMethodEntry, PreparedCodec>();
const successCodecs = new WeakMap<GrpcMethodEntry, PreparedCodec>();

const prepared = (
  cache: WeakMap<GrpcMethodEntry, PreparedCodec>,
  entry: GrpcMethodEntry,
  schema: Schema.Codec<unknown, unknown>,
): PreparedCodec => {
  let codec = cache.get(entry);
  if (!codec) {
    codec = {
      encode: Schema.encodeUnknownSync(schema),
      decode: Schema.decodeUnknownSync(schema),
    };
    cache.set(entry, codec);
  }
  return codec;
};

/** The prepared request-payload codec, built once per entry. */
const payloadCodec = (entry: GrpcMethodEntry): PreparedCodec =>
  prepared(payloadCodecs, entry, entry.payloadSchema);

/** The prepared response-success codec, built once per entry. */
const successCodec = (entry: GrpcMethodEntry): PreparedCodec =>
  prepared(successCodecs, entry, entry.successSchema);
