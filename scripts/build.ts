import { copyFileSync, existsSync, mkdirSync } from "node:fs";
import path from "node:path";
import { getCacheTargetDir, getProjectRoot, logError, logInfo, logOk, runCommand } from "./common.ts";

const release = process.argv.includes("--release");
let target = "";
for (let i = 2; i < process.argv.length; i += 1) {
  const arg = process.argv[i] ?? "";
  if (arg === "--target" && process.argv[i + 1]) {
    target = process.argv[i + 1] ?? "";
    i += 1;
  } else if (arg.startsWith("--target=")) {
    target = arg.slice("--target=".length);
  }
}

const profile = release ? "release" : "debug";
const args = [
  "cargo",
  "build",
  ...(release ? ["--release"] : []),
  ...(target ? ["--target", target] : []),
];

logInfo(`Building kr-relay (${profile}${target ? `, ${target}` : ""})...`);
const code = await runCommand(args);
if (code !== 0) {
  logError(`Build failed with exit code ${code}`);
  process.exit(code);
}

const rootDir = getProjectRoot();
const binName = process.platform === "win32" ? "kr-relay.exe" : "kr-relay";
const srcBin = path.join(
  getCacheTargetDir(rootDir),
  ...(target ? [target] : []),
  profile,
  binName,
);
if (!existsSync(srcBin)) {
  logError(`Compiled binary not found at ${srcBin}`);
  process.exit(1);
}

const buildDir = path.join(rootDir, "build");
mkdirSync(buildDir, { recursive: true });
const dstBin = path.join(buildDir, binName);
copyFileSync(srcBin, dstBin);
logOk(`Build completed (${profile}) -> build/${binName}`);
