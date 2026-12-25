import { existsSync, mkdirSync } from "node:fs";
import path from "node:path";

export function getProjectRoot(): string {
  return path.resolve(import.meta.dir, "..");
}

export function getCacheTargetDir(rootDir = getProjectRoot()): string {
  const dir = path.join(rootDir, ".cache", "target");
  if (!existsSync(dir)) {
    mkdirSync(dir, { recursive: true });
  }
  return dir;
}

export function buildCargoEnv(rootDir = getProjectRoot()): Record<string, string> {
  const env: Record<string, string> = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (typeof v === "string") {
      env[k] = v;
    }
  }
  env.CARGO_TARGET_DIR = getCacheTargetDir(rootDir);
  if (!env.RUSTC_WRAPPER && Bun.which("sccache")) {
    env.RUSTC_WRAPPER = "sccache";
  }
  return env;
}

export async function runCommand(cmd: string[], cwd = getProjectRoot()): Promise<number> {
  const proc = Bun.spawn(cmd, {
    cwd,
    env: buildCargoEnv(cwd),
    stdin: "inherit",
    stdout: "inherit",
    stderr: "inherit",
  });
  return await proc.exited;
}

export function logInfo(msg: string): void {
  console.log(`[kr-relay] INFO: ${msg}`);
}

export function logOk(msg: string): void {
  console.log(`[kr-relay] OK: ${msg}`);
}

export function logError(msg: string): void {
  console.error(`[kr-relay] ERROR: ${msg}`);
}
