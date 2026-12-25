import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { getProjectRoot, logError, logInfo, logOk, runCommand } from "./common.ts";

function walkRustFiles(dir: string, out: string[] = []): string[] {
  if (!existsSync(dir)) {
    return out;
  }
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      walkRustFiles(full, out);
    } else if (entry.isFile() && entry.name.endsWith(".rs")) {
      out.push(full);
    }
  }
  return out;
}

function checkRustPolicy(rootDir: string): boolean {
  const files = [
    ...walkRustFiles(path.join(rootDir, "src")),
    ...walkRustFiles(path.join(rootDir, "tests")),
  ];
  const forbiddenPatterns: Array<{ name: string; regex: RegExp }> = [
    { name: "#[allow(...)]", regex: /#!?\s*\[\s*allow\s*\(/ },
    { name: "#[expect(...)]", regex: /#!?\s*\[\s*expect\s*\(/ },
    { name: "host path /Users/ or /home/", regex: /\/(Users|home)\// },
  ];

  let ok = true;
  for (const file of files) {
    const content = readFileSync(file, "utf8");
    const lines = content.split("\n");
    const rel = path.relative(rootDir, file).split(path.sep).join("/");
    for (let i = 0; i < lines.length; i += 1) {
      const line = lines[i] ?? "";
      for (const pat of forbiddenPatterns) {
        if (pat.regex.test(line)) {
          logError(`Policy violation (${pat.name}) in ${rel}:${i + 1}: ${line.trim()}`);
          ok = false;
        }
      }
    }
  }
  return ok;
}

const root = getProjectRoot();

logInfo("Checking Rust source policy (no suppressions, no host paths)...");
if (!checkRustPolicy(root)) {
  process.exit(1);
}
logOk("Source policy passed");

logInfo("Running cargo fmt --all -- --check...");
const fmtCode = await runCommand(["cargo", "fmt", "--all", "--", "--check"], root);
if (fmtCode !== 0) {
  logError("Formatting check failed. Run: cargo fmt --all");
  process.exit(fmtCode);
}
logOk("Formatting passed");

logInfo("Running cargo clippy --all-targets --all-features -- -D warnings...");
const clippyCode = await runCommand(
  ["cargo", "clippy", "--all-targets", "--all-features", "--", "-D", "warnings"],
  root,
);
if (clippyCode !== 0) {
  logError("Clippy check failed");
  process.exit(clippyCode);
}
logOk("Clippy passed");

if (Bun.which("cargo-deny")) {
  logInfo("Running cargo deny check...");
  const denyCode = await runCommand(["cargo", "deny", "check"], root);
  if (denyCode !== 0) {
    logError("cargo deny check failed");
    process.exit(denyCode);
  }
  logOk("cargo deny passed");
} else {
  logInfo("cargo-deny not installed; skipping dependency audit.");
}
