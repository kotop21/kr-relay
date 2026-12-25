import { logError, logInfo, logOk, runCommand } from "./common.ts";

logInfo("Running cargo check...");
const code = await runCommand(["cargo", "check", "--all-targets", "--all-features"]);
if (code !== 0) {
  logError(`Check failed with exit code ${code}`);
  process.exit(code);
}
logOk("Check passed");
