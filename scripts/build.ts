import { copyFileSync, existsSync, mkdirSync } from "node:fs";
import path from "node:path";
import { getCacheTargetDir, getProjectRoot, logError, logInfo, logOk, runCommand } from "./common.ts";

const release = process.argv.includes("--release");
const profile = release ? "release" : "debug";
const args = ["cargo", "build", ...(release ? ["--release"] : [])];

logInfo(`Building kr-relay (${profile})...`);
const code = await runCommand(args);
if (code !== 0) {
  logError(`Build failed with exit code ${code}`);
  process.exit(code);
}

const rootDir = getProjectRoot();
const binName = process.platform === "win32" ? "kr-relay.exe" : "kr-relay";
const srcBin = path.join(getCacheTargetDir(rootDir), profile, binName);
if (!existsSync(srcBin)) {
  logError(`Compiled binary not found at ${srcBin}`);
  process.exit(1);
}

const buildDir = path.join(rootDir, "build");
mkdirSync(buildDir, { recursive: true });
const dstBin = path.join(buildDir, binName);
copyFileSync(srcBin, dstBin);
logOk(`Build completed (${profile}) -> build/${binName}`);
