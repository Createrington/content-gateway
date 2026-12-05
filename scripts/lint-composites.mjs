import { spawnSync } from "node:child_process";
import {
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { parse } from "yaml";

const ACTIONS = ".ci/actions";

export function shellSteps(actionYaml) {
  const steps = parse(actionYaml)?.runs?.steps ?? [];
  return steps.flatMap((step, index) =>
    typeof step.run === "string"
      ? [
          {
            index,
            name: step.name ?? `step ${index + 1}`,
            shell: step.shell,
            run: step.run,
          },
        ]
      : [],
  );
}

// shellcheck cannot parse `${{ }}`.
export function withoutExpressions(run) {
  return run.replaceAll(/\$\{\{.*?\}\}/gs, (expression) =>
    "_".repeat(expression.length),
  );
}

export function scriptFor(action, step) {
  return [
    "#!/usr/bin/env bash",
    `# ${action}: ${step.name}`,
    // A composite's `shell: bash` runs as `bash -eo pipefail {0}`.
    "set -eo pipefail",
    withoutExpressions(step.run),
  ].join("\n");
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  const out = mkdtempSync(join(tmpdir(), "composite-shell-"));
  const files = [];
  const problems = [];
  for (const action of readdirSync(ACTIONS).sort()) {
    let text;
    try {
      text = readFileSync(join(ACTIONS, action, "action.yml"), "utf8");
    } catch {
      continue;
    }
    for (const step of shellSteps(text)) {
      if (step.shell !== "bash") {
        problems.push(
          `${ACTIONS}/${action}/action.yml: "${step.name}" runs on shell ${step.shell ?? "(none)"}; composite steps run on bash`,
        );
        continue;
      }
      mkdirSync(join(out, action), { recursive: true });
      const file = join(out, action, `${step.index + 1}.sh`);
      writeFileSync(file, scriptFor(action, step));
      files.push(file);
    }
  }
  for (const problem of problems) console.error(problem);
  const shellcheck = spawnSync("shellcheck", ["--shell=bash", ...files], {
    stdio: "inherit",
  });
  rmSync(out, { recursive: true, force: true });
  if (shellcheck.error) {
    console.error(`Could not run shellcheck: ${shellcheck.error.message}`);
    process.exit(1);
  }
  if (problems.length > 0 || shellcheck.status !== 0) process.exit(1);
  console.log(
    `shellcheck passed on the ${files.length} run blocks of the composite actions`,
  );
}
