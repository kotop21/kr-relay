import { logError, logInfo, logOk, runCommand } from "./common.ts";

const release = process.argv.includes("--release");
const args = ["cargo", "build", ...(release ? ["--release"] : [])];

logInfo(`Building kr-relay (${release ? "release" : "debug"})...`);
const code = await runCommand(args);
if (code !== 0) {
  logError(`Build failed with exit code ${code}`);
  process.exit(code);
}
logOk(`Build completed (${release ? "release" : "debug"})`);
