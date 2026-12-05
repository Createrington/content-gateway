---
"@createrington/content-gateway-client": minor
---

The generated types mark the fields the gateway always sends as required: `x: T | null` instead of `x?: T | null` on `ResolvedFile`, `Health`, `JavaRuntime`, `LoaderVersions`, `LoaderVersion`, `MinecraftVersionDetails`, `UpstreamBudget.heldUntil` and `PoolSnapshot.limitPerMinute`. Code that builds these objects, such as a test fake, now has to give every field. `ApiError`'s `pool` and `retryAfterMs` are optional and never null, as the gateway sends them.
