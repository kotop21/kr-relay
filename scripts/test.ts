import { logError, logInfo, logOk, runCommand } from "./common.ts";

logInfo("Running cargo test...");
const code = await runCommand(["cargo", "test", "--all-targets", "--all-features"]);
if (code !== 0) {
  logError(`Tests failed with exit code ${code}`);
  process.exit(code);
}
logOk("All tests passed");
