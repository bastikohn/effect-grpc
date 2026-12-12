import { Effect, Schema } from "effect";

import type { Method } from "../GrpcService.js";
import * as GrpcStatusError from "../GrpcStatusError.js";

/*
 * Conversions between domain values and wire messages, with one error
 * policy: a request the codec rejects is the caller's fault
 * (`invalid_argument`), a response it rejects is the producer's fault
 * (`internal`). A method's schemas are the sole codec authority — their
 * encoded side is the protobuf-es message, so one schema pass is the whole
 * conversion on both sides of a call.
 */

/** Client side: domain request value -> wire request message. */
export const encodeInput = (method: Method, value: unknown) =>
  convert(() => prepared(method.input).encode(value), invalidRequest);

/** Server side: wire request message -> domain request value. */
export const decodeInput = (method: Method, message: unknown) =>
  convert(() => prepared(method.input).decode(message), invalidRequest);

/** Server side: domain response value -> wire response message. */
export const encodeOutput = (method: Method, value: unknown) =>
  convert(() => prepared(method.output).encode(value), invalidResponse);

/** Client side: wire response message -> domain response value. */
export const decodeOutput = (method: Method, message: unknown) =>
  convert(() => prepared(method.output).decode(message), invalidResponse);

const convert = (
  run: () => unknown,
  onFailure: (cause: unknown) => GrpcStatusError.GrpcStatusError,
): Effect.Effect<unknown, GrpcStatusError.GrpcStatusError> =>
  Effect.try({ try: run, catch: onFailure });

const invalidRequest = (cause: unknown) =>
  GrpcStatusError.invalidArgument("Invalid gRPC request payload", cause);

const invalidResponse = (cause: unknown) =>
  GrpcStatusError.internal("Invalid gRPC response payload", cause);

interface Prepared {
  readonly encode: (value: unknown) => unknown;
  readonly decode: (value: unknown) => unknown;
}

/*
 * Compiled once per schema, on first use and inside the conversion's `try`:
 * a schema that cannot be compiled then fails under the policy of the
 * direction that needed it rather than when the service is defined.
 */
const cache = new WeakMap<Schema.Top, Prepared>();

const prepared = (schema: Schema.Codec<unknown, unknown>): Prepared => {
  let codec = cache.get(schema);
  if (!codec) {
    codec = {
      encode: Schema.encodeUnknownSync(schema),
      decode: Schema.decodeUnknownSync(schema),
    };
    cache.set(schema, codec);
  }
  return codec;
};
