import { existsSync, rmSync } from "node:fs";
import path from "node:path";
import { getProjectRoot, logOk } from "./common.ts";

const root = getProjectRoot();
const cleanAll = process.argv.includes("--all");
const cacheDir = path.join(root, ".cache");
let removed = false;

if (existsSync(cacheDir)) {
  rmSync(cacheDir, { recursive: true, force: true });
  logOk("Removed .cache/");
  removed = true;
}

if (cleanAll) {
  const buildDir = path.join(root, "build");
  if (existsSync(buildDir)) {
    rmSync(buildDir, { recursive: true, force: true });
    logOk("Removed build/");
    removed = true;
  }
}

if (!removed) {
  logOk("Nothing to clean");
}
