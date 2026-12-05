import assert from "node:assert/strict";
import { test } from "node:test";
import { subjectProblem } from "./check-commits.mjs";
import { topHeading, versionProblems } from "./check-python-version.mjs";
import {
  buildEnvNames,
  envNames,
  envProblems,
  licenceProblems,
  linesWith,
  lockedVersion,
  rustToolchainProblems,
  versionIn,
} from "./check-repo.mjs";
import { scriptFor, shellSteps } from "./lint-composites.mjs";

test("a subject with a listed type and scope, or no scope, passes", () => {
  assert.equal(subjectProblem("fix(server): keep the hold"), null);
  assert.equal(subjectProblem("chore: run ci on pull requests"), null);
  assert.equal(subjectProblem("docs(client): name the CDN host"), null);
  assert.equal(subjectProblem("chore: update redis image"), null);
});

test("a subject outside the list names what is wrong", () => {
  assert.match(subjectProblem("ci: run weekly"), /type\(scope\)/);
  assert.match(subjectProblem("fix(deploy): roll back"), /type\(scope\)/);
  assert.match(subjectProblem("fix:no space"), /type\(scope\)/);
  assert.equal(subjectProblem("fix: "), "has no description");
  assert.equal(
    subjectProblem("feat: Add a route"),
    "starts its description in uppercase",
  );
  assert.equal(subjectProblem("feat: add a route."), "ends with a period");
});

test("versionIn reads the version of the named table only", () => {
  const toml = [
    "[workspace]",
    'members = ["crates/*"]',
    "",
    "[workspace.package]",
    'version = "1.2.3"',
    "",
    "[workspace.dependencies]",
    'axum = { version = "0.8.9" }',
  ].join("\n");
  assert.equal(versionIn(toml, "workspace.package"), "1.2.3");
  assert.equal(
    versionIn('[project]\nname = "x"\nversion = "0.2.2"\n', "project"),
    "0.2.2",
  );
  assert.equal(versionIn(toml, "project"), null);
});

test("lockedVersion finds the named package", () => {
  const lock = [
    "version = 4",
    "",
    "[[package]]",
    'name = "axum"',
    'version = "0.8.9"',
    "",
    "[[package]]",
    'name = "content-gateway"',
    'version = "0.1.7"',
    "dependencies = [",
  ].join("\n");
  assert.equal(lockedVersion(lock, "content-gateway"), "0.1.7");
  assert.equal(lockedVersion(lock, "tokio"), null);
});

test("the Dockerfile's Rust image must be the toolchain's channel", () => {
  const toolchain = '[toolchain]\nchannel = "1.99.1"\n';
  const digest = `@sha256:${"a".repeat(64)}`;
  for (const image of ["rust:1.99.1-alpine", `rust:1.99.1-alpine${digest}`]) {
    assert.deepEqual(
      rustToolchainProblems(`# x\nFROM ${image} AS build\n`, toolchain),
      [],
    );
  }
  assert.match(
    rustToolchainProblems("FROM rust:1.98.0-alpine AS build", toolchain)[0],
    /1\.98\.0.*1\.99\.1/,
  );
  assert.match(
    rustToolchainProblems("FROM scratch", toolchain)[0],
    /no rust:X-alpine image/,
  );
  assert.match(
    rustToolchainProblems("FROM rust:1.99.1-alpine", "[toolchain]")[0],
    /no channel/,
  );
});

test("envNames reads the variable constants of config.rs", () => {
  const config = [
    'const HOST_ENV: &str = "CONTENT_GATEWAY_HOST";',
    'const REDIS_ENV: &str = "REDIS_URL";',
    'const DEFAULT_PORT: &str = "5005";',
  ].join("\n");
  assert.deepEqual(envNames(config), ["CONTENT_GATEWAY_HOST", "REDIS_URL"]);
});

test("buildEnvNames reads the option_env! calls", () => {
  const health = [
    'commit: option_env!("CONTENT_GATEWAY_COMMIT"),',
    'version: env!("CARGO_PKG_VERSION"),',
  ].join("\n");
  assert.deepEqual(buildEnvNames(health), ["CONTENT_GATEWAY_COMMIT"]);
});

test("a variable the server reads needs a README row and a mention in .env.example", () => {
  const problems = envProblems({
    runtime: ["CONTENT_GATEWAY_PORT", "REDIS_URL"],
    buildTime: [],
    example: "# Set REDIS_URL too.\nCONTENT_GATEWAY_PORT=5005\n",
    readme:
      "Set `REDIS_URL` first.\n| `CONTENT_GATEWAY_PORT` | `5005` | Port |",
  });
  assert.deepEqual(problems, [
    "REDIS_URL is read by the server but missing from the README's configuration table",
  ]);
});

test("a documented variable the server does not read is a problem, build-time ones aside", () => {
  const problems = envProblems({
    runtime: ["CONTENT_GATEWAY_PORT"],
    buildTime: ["CONTENT_GATEWAY_COMMIT"],
    example: "CONTENT_GATEWAY_PORT=5005\n#CONTENT_GATEWAY_RETIRED=1\n",
    readme: [
      "| `CONTENT_GATEWAY_PORT` | `5005` | Port |",
      "| `CONTENT_GATEWAY_COMMIT` | Commit |",
      "| `OLD_URL` | | Gone |",
      "| `GET /v1/healthz` | none | Health |",
    ].join("\n"),
  });
  assert.deepEqual(problems, [
    ".env.example sets CONTENT_GATEWAY_RETIRED, which the server does not read",
    "The README has a row for OLD_URL, which the server does not read",
  ]);
});

test("linesWith gives one-based line numbers", () => {
  assert.deepEqual(linesWith("a\nb x\nc\nx", "x"), [2, 4]);
});

test("topHeading reads the first second-level heading", () => {
  assert.equal(
    topHeading("# client\n\n## 0.2.2\n\ntext\n\n## 0.2.1\n"),
    "0.2.2",
  );
  assert.equal(topHeading("# client\n"), null);
});

const released = {
  released: "origin/main",
  releasedVersion: "0.2.2",
};

test("a source change since the release needs a version other than the released one", () => {
  assert.deepEqual(
    versionProblems({
      ...released,
      version: "0.3.0",
      heading: "0.3.0",
      sourceChanged: true,
    }),
    [],
  );
  const [problem, ...rest] = versionProblems({
    ...released,
    version: "0.2.2",
    heading: "0.2.2",
    sourceChanged: true,
  });
  assert.match(problem, /still the released 0\.2\.2/);
  assert.deepEqual(rest, []);
});

test("an unreleased version needs no further bump for more source changes", () => {
  assert.deepEqual(
    versionProblems({
      ...released,
      releasedVersion: "0.2.1",
      version: "0.2.2",
      heading: "0.2.2",
      sourceChanged: true,
    }),
    [],
  );
});

test("the version needs the top changelog heading whatever changed", () => {
  const [problem, ...rest] = versionProblems({
    ...released,
    version: "0.3.0",
    heading: "0.2.2",
    sourceChanged: false,
  });
  assert.match(problem, /top heading .* is ## 0\.2\.2, but .* says 0\.3\.0/);
  assert.deepEqual(rest, []);
});

test("a package licence must be the root one, line endings aside", () => {
  const root = ["MIT License", "", "Copyright (c) 2026", ""].join("\n");
  assert.deepEqual(
    licenceProblems(root, {
      "packages/client/LICENSE": root,
      "packages/python-client/LICENSE": root.replaceAll("\n", "\r\n"),
    }),
    [],
  );
  const [problem, ...rest] = licenceProblems(root, {
    "packages/client/LICENSE": root,
    "packages/python-client/LICENSE": root.replace("2026", "2025"),
  });
  assert.match(problem, /^packages\/python-client\/LICENSE differs/);
  assert.deepEqual(rest, []);
});

test("a package without a licence is a problem", () => {
  const root = "MIT License\n";
  assert.deepEqual(
    licenceProblems(root, {
      "packages/client/LICENSE": root,
      "packages/python-client/LICENSE": null,
    }),
    ["packages/python-client/LICENSE is missing: copy the root LICENSE"],
  );
});

test("every run step of a composite becomes a script with its expressions blanked", () => {
  const action = [
    "runs:",
    "  using: composite",
    "  steps:",
    "    - uses: actions/cache@v1",
    "    - name: Install",
    "      shell: bash",
    "      run: |",
    '        echo "${{ inputs.version }}"',
    "        tar -x",
    "    - shell: bash",
    "      run: cargo deny check",
  ].join("\n");
  const steps = shellSteps(action);
  assert.deepEqual(
    steps.map(({ index, name, shell }) => ({ index, name, shell })),
    [
      { index: 1, name: "Install", shell: "bash" },
      { index: 2, name: "step 3", shell: "bash" },
    ],
  );
  assert.equal(
    scriptFor("setup", steps[0]),
    `#!/usr/bin/env bash\n# setup: Install\nset -eo pipefail\necho "${"_".repeat(21)}"\ntar -x\n`,
  );
});
