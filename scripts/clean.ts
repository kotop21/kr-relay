import { existsSync, rmSync } from "node:fs";
import path from "node:path";
import { getProjectRoot, logOk } from "./common.ts";

const root = getProjectRoot();
const cacheDir = path.join(root, ".cache");
if (existsSync(cacheDir)) {
  rmSync(cacheDir, { recursive: true, force: true });
  logOk("Removed .cache/");
} else {
  logOk("Nothing to clean");
}
