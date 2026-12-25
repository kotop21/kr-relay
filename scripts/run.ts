import { logError, logInfo, runCommand } from "./common.ts";

const passArgs = process.argv.slice(2);
logInfo("Starting kr-relay...");
const code = await runCommand(["cargo", "run", "--", ...passArgs]);
if (code !== 0) {
  logError(`kr-relay exited with code ${code}`);
  process.exit(code);
}
