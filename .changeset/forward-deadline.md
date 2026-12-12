---
"@effect-grpc/effect-grpc": minor
---

Add `GrpcServer.forwardDeadline(context, options?)`: the options for a call a
handler makes downstream, bounded by what is left of the deadline of the call
it is serving. A tighter `timeoutMs` in the options wins, an elapsed incoming
deadline fails with `deadline_exceeded` instead of starting the call, and a
call without a deadline leaves the options unchanged.
