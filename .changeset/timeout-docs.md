---
"@createrington/content-gateway-client": patch
---

Document the gateway's real limits beside the timeout: 12 s in all for the version routes, 10 s for CurseForge and Modrinth, 40 s for `resolve`. The generated types say that `resolve` answers 413 also when Modrinth needs too many calls, and that a NeoForge build can name no Minecraft version.
