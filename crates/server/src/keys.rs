use crate::upstream::Source;

pub const MINECRAFT_MANIFEST: &str = "minecraft:manifest";
pub const MINECRAFT_JAVA: &str = "minecraft:java";
pub const NEOFORGE_VERSIONS: &str = "loader:neoforge";
pub const FORGE_VERSIONS: &str = "loader:forge";
pub const FABRIC_VERSIONS: &str = "loader:fabric";
pub const FABRIC_GAMES: &str = "loader:fabric:games";

/// CurseForge's mod `id`, shared by `POST mods` and `GET mods/{id}`.
pub fn curseforge_mod(id: u64) -> String {
    format!("mod:{id}")
}

/// CurseForge's file `id`, shared by `POST mods/files` and `GET mods/{modId}/files/{id}`.
pub fn curseforge_file(id: u64) -> String {
    format!("file:{id}")
}

pub fn fingerprint(fingerprint: u64) -> String {
    format!("fingerprint:{fingerprint}")
}

/// A fingerprint looked up under a game, as `POST fingerprints/{game}` does.
pub fn game_fingerprint(game: &str, fingerprint: u64) -> String {
    format!("fingerprint:{game}:{fingerprint}")
}

/// Modrinth's version of the file with the lowercase SHA-1 `hash`.
pub fn modrinth_sha1(hash: &str) -> String {
    format!("modrinth:sha1:{hash}")
}

/// A passthrough answer of `source`, under its path and canonical query.
pub fn passthrough(source: Source, path_and_query: String) -> String {
    match source {
        Source::CurseForge => path_and_query,
        Source::Modrinth => format!("modrinth:{path_and_query}"),
    }
}

/// The CDN's verdict on the built address of file `file_id` of `size` bytes.
pub fn cdn(file_id: u64, size: u64) -> String {
    format!("cdn:{file_id}:{size}")
}

pub fn minecraft_version(id: &str) -> String {
    format!("minecraft:version:{id}")
}

/// The Redis key of a cache entry, before the store's prefix.
pub fn stored(key: &str) -> String {
    format!("cache:{key}")
}

/// The Redis hash of the calls `source` counted in `minute` since the Unix epoch, before the store's prefix.
pub fn budget_minute(source: Source, minute: u64) -> String {
    budget(source, &format!("minute:{minute}"))
}

/// The Redis key of the end of `source`'s 429 hold, before the store's prefix.
pub fn budget_hold(source: Source) -> String {
    budget(source, "held-until")
}

/// The Redis hash of `source`'s counts on the UTC `date`, before the store's prefix.
pub fn budget_day(source: Source, date: &str) -> String {
    budget(source, &format!("day:{date}"))
}

/// The Redis counter that numbers the processes writing `source`'s day counts, before the store's prefix.
pub fn budget_writers(source: Source) -> String {
    budget(source, "writers")
}

/// The Redis hash of the last day-count batch applied per writer of `source`, before the store's prefix.
pub fn budget_flushed(source: Source) -> String {
    budget(source, "flushed")
}

fn budget(source: Source, tail: &str) -> String {
    match source {
        Source::CurseForge => format!("budget:{tail}"),
        Source::Modrinth => format!("budget:modrinth:{tail}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{clock::TestClock, redis_store::RedisStore};

    #[tokio::test]
    async fn every_key_is_written_to_redis_as_the_running_gateway_wrote_it() {
        let store =
            RedisStore::open("redis://127.0.0.1:1", "content-gateway", TestClock::at(0)).unwrap();
        let cached = |key: &str| store.key(&stored(key));
        let written = [
            cached(&curseforge_mod(238222)),
            cached(&curseforge_file(4567)),
            cached(&fingerprint(1234)),
            cached(&game_fingerprint("432", 1234)),
            cached(&modrinth_sha1("3e1dd9fb5ea2f0dd4ffcc2b1a7d0bb1a1a9d6a8e")),
            cached(&passthrough(
                Source::CurseForge,
                "mods/search?gameId=432".to_owned(),
            )),
            cached(&passthrough(Source::Modrinth, "project/jei?".to_owned())),
            cached(&cdn(4567, 1024)),
            cached(MINECRAFT_MANIFEST),
            cached(&minecraft_version("1.21.1")),
            cached(MINECRAFT_JAVA),
            cached(NEOFORGE_VERSIONS),
            cached(FORGE_VERSIONS),
            cached(FABRIC_VERSIONS),
            cached(FABRIC_GAMES),
            store.key(&budget_minute(Source::CurseForge, 29_700_000)),
            store.key(&budget_hold(Source::Modrinth)),
            store.key(&budget_day(Source::CurseForge, "2026-11-03")),
            store.key(&budget_writers(Source::CurseForge)),
            store.key(&budget_flushed(Source::Modrinth)),
        ];
        assert_eq!(
            written,
            [
                "content-gateway:cache:mod:238222",
                "content-gateway:cache:file:4567",
                "content-gateway:cache:fingerprint:1234",
                "content-gateway:cache:fingerprint:432:1234",
                "content-gateway:cache:modrinth:sha1:3e1dd9fb5ea2f0dd4ffcc2b1a7d0bb1a1a9d6a8e",
                "content-gateway:cache:mods/search?gameId=432",
                "content-gateway:cache:modrinth:project/jei?",
                "content-gateway:cache:cdn:4567:1024",
                "content-gateway:cache:minecraft:manifest",
                "content-gateway:cache:minecraft:version:1.21.1",
                "content-gateway:cache:minecraft:java",
                "content-gateway:cache:loader:neoforge",
                "content-gateway:cache:loader:forge",
                "content-gateway:cache:loader:fabric",
                "content-gateway:cache:loader:fabric:games",
                "content-gateway:budget:minute:29700000",
                "content-gateway:budget:modrinth:held-until",
                "content-gateway:budget:day:2026-11-03",
                "content-gateway:budget:writers",
                "content-gateway:budget:modrinth:flushed",
            ]
        );
    }
}
