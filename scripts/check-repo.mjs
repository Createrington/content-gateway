import { existsSync, readdirSync, readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { git } from "./git.mjs";

const EM_DASH = String.fromCodePoint(0x2014);

export function versionIn(toml, table) {
  let current = "";
  for (const line of toml.split(/\r?\n/)) {
    const header = /^\s*\[([^\]]+)\]\s*$/.exec(line);
    if (header) current = header[1].trim();
    const version = /^\s*version\s*=\s*"([^"]+)"/.exec(line);
    if (current === table && version) return version[1];
  }
  return null;
}

export function lockedVersion(cargoLock, name) {
  const block = cargoLock
    .split(/\r?\n\r?\n/)
    .find((entry) => entry.includes(`\nname = "${name}"\n`));
  return block ? (/\nversion = "([^"]+)"/.exec(block)?.[1] ?? null) : null;
}

export function rustToolchainProblems(dockerfile, toolchain) {
  const image = /^FROM (?:--\S+ )*rust:([^\s@-]+)-alpine/m.exec(
    dockerfile,
  )?.[1];
  const channel = /^channel\s*=\s*"([^"]+)"/m.exec(toolchain)?.[1];
  if (!image) return ["Dockerfile names no rust:X-alpine image"];
  if (!channel) return ["rust-toolchain.toml names no channel"];
  if (image === channel) return [];
  return [
    `Dockerfile builds with Rust ${image} and rust-toolchain.toml says ${channel}: they are one toolchain`,
  ];
}

export function envNames(configRs) {
  return [...configRs.matchAll(/const \w+_ENV: &str = "([A-Z][A-Z0-9_]*)";/g)]
    .map((match) => match[1])
    .sort();
}

export function buildEnvNames(rust) {
  return [...rust.matchAll(/option_env!\("([A-Z][A-Z0-9_]*)"\)/g)]
    .map((match) => match[1])
    .sort();
}

export function readmeTableNames(readme) {
  return readme
    .split(/\r?\n/)
    .flatMap((line) => /^\| `([A-Z][A-Z0-9_]*)`/.exec(line)?.[1] ?? []);
}

export function exampleNames(example) {
  return example
    .split(/\r?\n/)
    .flatMap((line) => /^#?([A-Z][A-Z0-9_]*)=/.exec(line)?.[1] ?? []);
}

export function envProblems({ runtime, buildTime, example, readme }) {
  const rows = readmeTableNames(readme);
  const read = new Set([...runtime, ...buildTime]);
  return [
    ...runtime.flatMap((name) => [
      ...(new RegExp(`\\b${name}\\b`).test(example)
        ? []
        : [`${name} is read by the server but missing from .env.example`]),
      ...(rows.includes(name)
        ? []
        : [
            `${name} is read by the server but missing from the README's configuration table`,
          ]),
    ]),
    ...exampleNames(example)
      .filter((name) => !read.has(name))
      .map(
        (name) => `.env.example sets ${name}, which the server does not read`,
      ),
    ...rows
      .filter((name) => !read.has(name))
      .map(
        (name) =>
          `The README has a row for ${name}, which the server does not read`,
      ),
  ];
}

export function linesWith(text, needle) {
  return text
    .split("\n")
    .flatMap((line, index) => (line.includes(needle) ? [index + 1] : []));
}

function read(path) {
  return readFileSync(path, "utf8");
}

function versionProblems() {
  const packageVersion = JSON.parse(read("package.json")).version;
  const cargoVersion = versionIn(read("Cargo.toml"), "workspace.package");
  const lockVersion = lockedVersion(read("Cargo.lock"), "content-gateway");
  const problems = [];
  if (packageVersion !== cargoVersion) {
    problems.push(
      `package.json says ${packageVersion} and [workspace.package] in Cargo.toml says ${cargoVersion}: they are one product version`,
    );
  }
  if (lockVersion !== cargoVersion) {
    problems.push(
      `Cargo.lock holds content-gateway ${lockVersion} while Cargo.toml says ${cargoVersion}: run cargo check to update it`,
    );
  }
  return problems;
}

function emDashProblems() {
  const files = git(["ls-files", "-z"]).split("\0").filter(Boolean);
  return files.flatMap((file) => {
    let text;
    try {
      text = read(file);
    } catch {
      return [];
    }
    return linesWith(text, EM_DASH).map(
      (line) => `${file}:${line} holds an em dash (U+2014)`,
    );
  });
}

function documentedEnvProblems() {
  const runtime = envNames(read("crates/server/src/config.rs"));
  const buildTime = buildEnvNames(read("crates/server/src/health.rs"));
  if (runtime.length === 0 || buildTime.length === 0) {
    return [
      "Found no `const *_ENV: &str` in crates/server/src/config.rs or no `option_env!` in crates/server/src/health.rs; update scripts/check-repo.mjs to how the server reads its variables",
    ];
  }
  return envProblems({
    runtime,
    buildTime,
    example: read(".env.example"),
    readme: read("README.md"),
  });
}

export function licenceProblems(root, copies) {
  const normalize = (text) => text.replaceAll("\r\n", "\n");
  return Object.entries(copies).flatMap(([path, text]) => {
    if (text === null) return [`${path} is missing: copy the root LICENSE`];
    return normalize(text) === normalize(root)
      ? []
      : [`${path} differs from the root LICENSE: copy the root one over it`];
  });
}

function packageLicenceProblems() {
  const copies = Object.fromEntries(
    readdirSync("packages")
      .map((name) => `packages/${name}`)
      .filter(
        (dir) =>
          existsSync(`${dir}/package.json`) ||
          existsSync(`${dir}/pyproject.toml`),
      )
      .map((dir) => `${dir}/LICENSE`)
      .map((path) => [path, existsSync(path) ? read(path) : null]),
  );
  return licenceProblems(read("LICENSE"), copies);
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  const problems = [
    ...versionProblems(),
    ...rustToolchainProblems(read("Dockerfile"), read("rust-toolchain.toml")),
    ...emDashProblems(),
    ...documentedEnvProblems(),
    ...packageLicenceProblems(),
  ];
  for (const problem of problems) console.error(problem);
  if (problems.length > 0) process.exit(1);
  console.log(
    "Versions agree, the Dockerfile builds with the pinned toolchain, no tracked file holds an em dash, every variable the server reads is documented and every documented one is read, and every package has the root licence",
  );
}
