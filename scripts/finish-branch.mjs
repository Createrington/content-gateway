import {
  checkout,
  fail,
  fetch,
  git,
  gitOrFail,
  requireCleanTree,
  update,
} from "./git.mjs";

const base = "dev";
const force = process.argv.includes("--force");

const branch = git(["rev-parse", "--abbrev-ref", "HEAD"]);
requireCleanTree();

if (branch !== base) checkout(base);
fetch();
const unpushed = update(base);
if (unpushed) {
  console.log(
    `${base} has ${unpushed} commit(s) that are not on origin, so origin/${base} was merged into it. Push when ready: git push origin ${base}`,
  );
}

if (branch === base || branch === "HEAD") {
  console.log(
    `Nothing to delete, you were ${branch === base ? `on ${base}` : "detached"}.`,
  );
  process.exit(0);
}

function isAncestor(commit, of) {
  try {
    git(["merge-base", "--is-ancestor", commit, of]);
    return true;
  } catch {
    return false;
  }
}

// `git cherry base branch` misses a squash of several commits: it matches commit by commit.
function isSquashed(commit, into) {
  const forkPoint = git(["merge-base", into, commit]);
  const squashed = git([
    "commit-tree",
    `${commit}^{tree}`,
    "-p",
    forkPoint,
    "-m",
    "squash",
  ]);
  return git(["cherry", into, squashed]).startsWith("-");
}

if (isAncestor(branch, base)) console.log(`${branch} is merged into ${base}.`);
else if (isSquashed(branch, base))
  console.log(`${branch} is squash merged into ${base}.`);
else if (force) console.log(`${branch} is not in ${base}, deleting it anyway.`);
else {
  fail(
    `Kept ${branch}: ${base} holds neither its commits nor a squash of them that git can match (a squash is missed when ${base} changed the lines next to it first). To delete it anyway: pnpm branch:done --force`,
  );
}
gitOrFail(
  ["branch", "-D", branch],
  `Could not delete ${branch}, see git's message above.`,
);
