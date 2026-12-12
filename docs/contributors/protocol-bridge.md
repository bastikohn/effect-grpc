# Protocol Bridge

On the client side, `GrpcClient.Protocol` is the single seam: a typed client
calls one of its four functions with the `Method` being invoked. The connect
protocol (`internal/connectProtocol.ts`) resolves the native connect client
method from the method's descriptor, applies the codec and call options, and
ties Effect interruption to call cancellation with an `AbortController`.
`GrpcNodeClient` only builds the HTTP/2 transport that protocol runs over.

On the server side, `GrpcServer.toRoutes` turns `Handlers` values into connect
routes. It captures the Effect context once — that is where the handlers'
requirements live — and registers each service with the methods that have a
handler; connect itself answers `unimplemented` for the rest. Around every
handler, request messages are decoded (`invalid_argument` on failure) and
response values are encoded (`internal` on failure) by the method's schemas.

Execution runs through two templates, one per connect response shape (Promise
vs async-generator); each picks its request source by call kind and builds
the handler's `CallContext` from connect's `HandlerContext` with one
private per-call mapper — the context interceptors have already run on, so
its metadata reflects post-interceptor headers, its signal is connect's own,
and its remaining-time and typed-value reads delegate to the live call:

- Effect-shaped calls (unary, client-streaming) run the handler effect with
  the connect `signal` bound to the running fiber, inside one server span.
  Non-server-fault failures are carried as values so the span closes cleanly
  before the error reaches connect; unary is the same template with a single
  decoded request value instead of a request stream.
- Stream-shaped calls (server-streaming, bidi-streaming) pull the handler's
  response stream through `StreamBridge.responsePump`, so demand follows
  connect's iteration and HTTP/2 flow control, and closing the pump interrupts
  the handler fiber when the client goes away. The pump spawns the handler
  fiber with the scoped server span as parent, so downstream client calls
  inherit span context.

`internal/streamBridge.ts` owns the `Stream` <-> `AsyncIterable` termination
semantics on both sides:

- The connect protocol converts the caller's `Stream` into the
  `AsyncIterable` a connect client method expects. If the request stream
  fails, the call is cancelled and the original error is replayed to the
  caller.
- The server wraps the incoming request `AsyncIterable` as a `Stream`
  (decoding per message). connect-node surfaces a client cancellation
  server-side as a clean end of the request iterable plus an aborted handler
  signal, so the request stream fails with `cancelled` when the signal is
  aborted at end-of-stream, and the handler fiber is interrupted through the
  same signal.

Because every call shape shares the transport and the same handler seam,
interceptors, metadata, status mapping, and telemetry behave identically
across all four kinds. Server interceptors sit outside both templates, in
connect's own chain: they run once per RPC before the template starts, so
a refusal there happens before the server span exists.
