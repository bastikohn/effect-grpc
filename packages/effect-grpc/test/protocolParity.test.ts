import type { Transport } from "@connectrpc/connect";
import { Effect, Layer, Stream } from "effect";
import { describe, expect, it } from "vitest";

import * as GrpcClient from "../src/GrpcClient.js";
import type * as GrpcMetadata from "../src/GrpcMetadata.js";
import * as GrpcNodeClient from "../src/GrpcNodeClient.js";
import * as GrpcNodeServer from "../src/GrpcNodeServer.js";
import * as GrpcServer from "../src/GrpcServer.js";
import {
  failureOfEveryShape,
  TestClient,
  testHandlers,
  TestService,
} from "./support/testService.js";

/** A real server on a free loopback port, and a client protocol dialing it. */
const overTheWire = <R>(
  handlers: GrpcServer.Handlers<R>,
): Layer.Layer<GrpcClient.Protocol, never, R> =>
  Layer.unwrap(
    Effect.map(
      GrpcNodeServer.make({ host: "127.0.0.1", port: 0, services: [handlers] }),
      ({ port }) =>
        GrpcNodeClient.layerProtocol({ baseUrl: `http://127.0.0.1:${port}` }),
    ),
  );

type Protocol = (
  handlers: GrpcServer.Handlers,
) => Layer.Layer<GrpcClient.Protocol>;

const protocols: ReadonlyArray<readonly [string, Protocol]> = [
  ["over the wire", overTheWire],
  ["in memory", GrpcClient.layerProtocolInMemory],
];

/** Runs `effect` with `TestClient` served by `handlers` over `protocol`. */
const runWith = <A, E>(
  protocol: Protocol,
  handlers: GrpcServer.Handlers,
  effect: Effect.Effect<A, E, TestClient>,
): Promise<A> =>
  Effect.runPromise(
    effect.pipe(
      Effect.provide(TestClient.layer.pipe(Layer.provide(protocol(handlers)))),
    ),
  );

/** The entries under test, isolated from the transport's own headers. */
const underTest = (metadata: GrpcMetadata.GrpcMetadata | undefined) =>
  metadata?.filter(([key]) => key.startsWith("x-parity"));

describe.each(protocols)("GrpcClient.Protocol %s", (_name, protocol) => {
  it("closes the scope of each call when the call ends", async () => {
    let open = 0;
    const resource = Effect.acquireRelease(
      Effect.sync(() => {
        open += 1;
      }),
      () =>
        Effect.sync(() => {
          open -= 1;
        }),
    );

    const during = await runWith(
      protocol,
      GrpcServer.handlers(TestService, {
        get: () => Effect.as(resource, "unary"),
        watch: () => Stream.fromEffect(Effect.as(resource, "stream")),
        upload: () => Effect.succeed(""),
        chat: () => Stream.empty,
      }),
      Effect.gen(function* () {
        const client = yield* TestClient;
        yield* client.get("x");
        yield* Stream.runDrain(client.watch("x"));
        return open;
      }),
    );

    expect(during).toBe(0);
  });

  it("calls the methods of a class instance on that instance", async () => {
    class Greeter {
      constructor(private readonly greeting: string) {}
      get(name: string) {
        return Effect.succeed(`${this.greeting} ${name}`);
      }
      watch(name: string) {
        return Stream.make(`${this.greeting} ${name}`);
      }
      upload() {
        return Effect.succeed(this.greeting);
      }
      chat() {
        return Stream.make(this.greeting);
      }
    }

    const response = await runWith(
      protocol,
      GrpcServer.handlers(TestService, new Greeter("hello")),
      TestClient.use((client) => client.get("Ada")),
    );

    expect(response).toBe("hello Ada");
  });

  it("delivers metadata normalized the way headers carry it", async () => {
    let seen: GrpcMetadata.GrpcMetadata | undefined;
    const response = await runWith(
      protocol,
      testHandlers({
        get: (request, { metadata }) =>
          Effect.sync(() => {
            seen = metadata;
            return request;
          }),
      }),
      TestClient.use((client) =>
        client.get("ok", {
          metadata: [
            ["X-Parity-Ascii", "plain, with a comma"],
            ["x-parity-token-bin", new Uint8Array([0, 1, 250, 255])],
            ["x-parity-dup", "one"],
            ["x-parity-dup", "two"],
          ],
        }),
      ),
    );

    expect(response).toBe("ok");
    // Keys lowercased and ordered, repeated ASCII keys joined, `-bin` decoded
    // — pinned literally, so a codec drifting on both protocols still fails.
    expect(underTest(seen)).toEqual([
      ["x-parity-ascii", "plain, with a comma"],
      ["x-parity-dup", "one, two"],
      ["x-parity-token-bin", new Uint8Array([0, 1, 250, 255])],
    ]);
  });

  it("answers a method without a handler with unimplemented", async () => {
    const errors = await runWith(
      protocol,
      testHandlers({}),
      TestClient.use((client) => failureOfEveryShape(client)),
    );

    expect(errors.map((error) => error.code)).toEqual(
      Array(4).fill("unimplemented"),
    );
  });

  it("rejects unsendable metadata with invalid_argument on every shape", async () => {
    const errors = await runWith(
      protocol,
      testHandlers({}),
      TestClient.use((client) =>
        failureOfEveryShape(client, {
          metadata: [["x-effect-grpc-foo", "bar"]],
        }),
      ),
    );

    expect(errors.map((error) => error.code)).toEqual(
      Array(4).fill("invalid_argument"),
    );
  });
});

describe("GrpcClient.layerProtocolConnect call options", () => {
  // connect's own transports happen to clamp `timeoutMs <= 0` to "no
  // deadline" before `createDeadlineSignal` sees it, so a wire test cannot
  // distinguish forwarding a zero from dropping it. A bare `Transport` can:
  // `createDeadlineSignal` aborts a `<= 0` timeout the instant the call starts.
  it("omits a non-positive timeoutMs instead of forwarding an expired deadline", async () => {
    const forwarded: Array<number | undefined> = [];
    const transport = {
      unary: (_method: unknown, _signal: unknown, timeoutMs?: number) => {
        forwarded.push(timeoutMs);
        return Promise.resolve({
          header: new Headers(),
          trailer: new Headers(),
          message: { value: "ok" },
        });
      },
    } as unknown as Transport;

    await Effect.runPromise(
      TestClient.use((client) =>
        Effect.all([
          client.get("x", { timeoutMs: 0 }),
          client.get("x", { timeoutMs: -1 }),
          client.get("x", { timeoutMs: 5_000 }),
        ]),
      ).pipe(
        Effect.provide(
          TestClient.layer.pipe(
            Layer.provide(GrpcClient.layerProtocolConnect({ transport })),
          ),
        ),
      ),
    );

    expect(forwarded).toEqual([undefined, undefined, 5_000]);
  });
});
