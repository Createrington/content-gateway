---
"@createrington/content-gateway-client": minor
---

- The `fetch` given in the options is called as a plain function, so `new ContentGateway({ fetch: window.fetch })` no longer fails with "Illegal invocation" in a browser or a Worker.
- `body: null` means no body, as in the Python client: `curseforge(path, { body: null })` sends a `GET`, and `{ method: "POST", body: null }` a `POST` without one.
- `modrinthVersionFile()` and `modrinthVersionFiles()` take `BudgetedOptions`: a query would have made the gateway skip its per-hash cache.
- `curseforgeModSchema.classId` is `nullish()`, as CurseForge documents it, so one such project no longer fails a whole `POST mods` parse.
- `javaRuntime()` throws a `TypeError` before sending when given neither or both of `major` and `component`.
- A fractional `retryAfterMs` is rounded up, as the Python client does, so a retry never comes early.
- `ContentGatewayError` carries the answer's `body` and `headers`, such as CurseForge's failure that `resolve()` passes on.
- The wait for a refusal to end is measured with `performance.now()`, so a change of the wall clock does not lengthen or cut it.
- `PassthroughRequest` and `PassthroughMethod` are the names of the passthrough options, `curseforge()` and `modrinth()` both answer `PassthroughAnswer`; `CurseForgeRequest`, `CurseForgeMethod`, `CurseForgeAnswer` and `ModrinthRequest` stay as aliases.
- `exports` has `./package.json`. The README names the 1000-id caps of the batch routes, that `413 REQUEST_TOO_LARGE` and an upstream's `503` are never waited out, and that zod is needed on import.
