import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";

// Given a path, rustfmt also rewrites every out-of-line module the file declares;
// from stdin it formats that file alone.
for (const file of process.argv.slice(2)) {
  const source = readFileSync(file, "utf8");
  const formatted = execFileSync(
    "rustfmt",
    ["--edition", "2024", "--emit", "stdout"],
    { input: source, encoding: "utf8", stdio: ["pipe", "pipe", "inherit"] },
  );
  if (formatted !== source) writeFileSync(file, formatted);
}
