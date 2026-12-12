import * as fs from "node:fs";
import * as path from "node:path";
import { Effect, Layer, Stream } from "effect";
import { describe, expect, it } from "vitest";

import { GrpcServer } from "@effect-grpc/effect-grpc";
import { GrpcNodeClient, GrpcNodeServer } from "@effect-grpc/effect-grpc/node";
import {
  UserService,
  UserServiceClient,
} from "@effect-grpc/simple-proto/generated/demo/v1/user_service_effect_grpc";

import { protocol, withServer as serve } from "./support.ts";

// Long-lived self-signed chain committed for tests only; regenerate with
// fixtures/tls/generate.sh.
const fixture = (name: string): Buffer =>
  fs.readFileSync(path.join(import.meta.dirname, "fixtures", "tls", name));

const ca = fixture("ca.crt");
const serverTls = { key: fixture("server.key"), cert: fixture("server.crt") };
const clientCert = { cert: fixture("client.crt"), key: fixture("client.key") };

const UserServiceLive = GrpcServer.handlers(UserService, {
  getUser: (request) =>
    Effect.succeed({
      user: { id: request.id, name: `User ${request.id}` },
    }),
  watchUsers: () => Stream.empty,
});

describe("TLS e2e", () => {
  it("round-trips a unary call over TLS", async () => {
    const response = await Effect.runPromise(
      withServer(serverTls, (baseUrl) => getUser(baseUrl, { ca })),
    );

    expect(response).toEqual({ user: { id: "123", name: "User 123" } });
  });

  it("rejects a server that is not trusted by the configured CA", async () => {
    const error = await Effect.runPromise(
      withServer(serverTls, (baseUrl) =>
        getUser(baseUrl, {}).pipe(Effect.flip),
      ),
    );

    // connect-node surfaces TLS handshake failures as code `internal`.
    expect(error).toMatchObject({
      _tag: "GrpcStatusError",
      code: "internal",
    });
  });

  it("connects to an untrusted server when rejectUnauthorized is false", async () => {
    const response = await Effect.runPromise(
      withServer(serverTls, (baseUrl) =>
        getUser(baseUrl, { rejectUnauthorized: false }),
      ),
    );

    expect(response).toEqual({ user: { id: "123", name: "User 123" } });
  });

  it("round-trips a unary call over mTLS", async () => {
    const response = await Effect.runPromise(
      withServer({ ...serverTls, clientCa: ca }, (baseUrl) =>
        getUser(baseUrl, { ca, ...clientCert }),
      ),
    );

    expect(response).toEqual({ user: { id: "123", name: "User 123" } });
  });

  it("rejects mTLS clients that present no certificate", async () => {
    const error = await Effect.runPromise(
      withServer({ ...serverTls, clientCa: ca }, (baseUrl) =>
        getUser(baseUrl, { ca }).pipe(Effect.flip),
      ),
    );

    // connect-node surfaces TLS handshake failures as code `internal`.
    expect(error).toMatchObject({
      _tag: "GrpcStatusError",
      code: "internal",
    });
  });
});

describe("makeTransport TLS validation", () => {
  it("requires an https baseUrl when tls is set", () => {
    expect(() =>
      GrpcNodeClient.makeTransport({
        baseUrl: "http://127.0.0.1:1",
        tls: { ca },
      }),
    ).toThrowError(/requires an https:\/\/ baseUrl/);
  });

  it("requires cert and key together", () => {
    expect(() =>
      GrpcNodeClient.makeTransport({
        baseUrl: "https://127.0.0.1:1",
        tls: { cert: clientCert.cert },
      }),
    ).toThrowError(/both 'cert' and 'key'/);
  });
});

const getUser = (baseUrl: string, tls: GrpcNodeClient.TlsOptions) =>
  Effect.gen(function* () {
    const client = yield* UserServiceClient;
    return yield* client.getUser({ id: "123" });
  }).pipe(
    Effect.provide(
      UserServiceClient.layer.pipe(Layer.provide(protocol(baseUrl, { tls }))),
    ),
  );

const withServer = <A, E, R>(
  tls: GrpcNodeServer.TlsOptions,
  use: (baseUrl: string) => Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> => serve({ tls, services: [UserServiceLive] }, use);
