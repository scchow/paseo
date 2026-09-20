import { existsSync, readFileSync } from "node:fs";
import path from "node:path";

/**
 * Liveness contract for externally-owned pi sessions.
 *
 * A pi process started OUTSIDE the Paseo daemon (CLI window, pi-web, …)
 * writes a small "claim record" next to its session file via the
 * `paseo-import` pi extension and refreshes its `lastHeartbeat` every few
 * seconds. The record is NOT the gate itself: liveness is derived from the
 * recorded pid (alive) plus heartbeat freshness (guards against pid reuse),
 * so abrupt termination (Ctrl-C, crash, OOM) invalidates the claim without
 * any cleanup. Cleanup handlers in the extension are a courtesy for fast
 * release only.
 *
 * Lock file: `<session-file-dir>/.paseo-session-locks/<sessionId>.json`
 * Body:      { sessionId, pid, startedAt, lastHeartbeat }
 */

export interface PiSessionLock {
  sessionId: string;
  pid: number;
  startedAt: string;
  lastHeartbeat: string;
}

export const PASEO_SESSION_LOCK_DIRNAME = ".paseo-session-locks";
/** A claim whose heartbeat is older than this is stale (pid reuse guard). */
export const SESSION_LOCK_HEARTBEAT_FRESH_MS = 15_000;

/** Derive the pi session id from a session file name (`<ts>_<sessionId>.jsonl`). */
export function sessionIdFromSessionFileName(fileName: string): string | null {
  if (!fileName.endsWith(".jsonl")) return null;
  const base = fileName.slice(0, -".jsonl".length);
  const lastUnderscore = base.lastIndexOf("_");
  if (lastUnderscore < 0 || lastUnderscore === base.length - 1) return null;
  return base.slice(lastUnderscore + 1);
}

export function sessionLockPath(sessionFile: string): string | null {
  const sessionId = sessionIdFromSessionFileName(path.basename(sessionFile));
  if (!sessionId) return null;
  return path.join(path.dirname(sessionFile), PASEO_SESSION_LOCK_DIRNAME, `${sessionId}.json`);
}

export function readSessionLockFile(lockPath: string): PiSessionLock | null {
  if (!existsSync(lockPath)) return null;
  try {
    const parsed = JSON.parse(readFileSync(lockPath, "utf8")) as Partial<PiSessionLock>;
    if (
      typeof parsed?.sessionId !== "string" ||
      typeof parsed?.pid !== "number" ||
      !Number.isInteger(parsed.pid) ||
      parsed.pid <= 0
    ) {
      return null;
    }
    return {
      sessionId: parsed.sessionId,
      pid: parsed.pid,
      startedAt: typeof parsed.startedAt === "string" ? parsed.startedAt : "",
      lastHeartbeat: typeof parsed.lastHeartbeat === "string" ? parsed.lastHeartbeat : "",
    };
  } catch {
    return null;
  }
}

/** Best-effort pid liveness check; `process.kill(pid, 0)` semantics. */
export function isPidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === "EPERM";
  }
}

/**
 * A claim is live when its pid is alive AND its heartbeat was refreshed
 * recently. A reused pid never refreshes the record, so staleness catches
 * pid reuse without needing to inspect the process.
 */
export function isSessionLockLive(lock: PiSessionLock, nowMs: number = Date.now()): boolean {
  if (!isPidAlive(lock.pid)) return false;
  const heartbeatMs = Date.parse(lock.lastHeartbeat);
  if (Number.isNaN(heartbeatMs)) return false;
  return nowMs - heartbeatMs <= SESSION_LOCK_HEARTBEAT_FRESH_MS;
}

export interface SessionLiveness {
  /** An external pi process appears to own this session right now. */
  active: boolean;
  /** How the decision was made (for logs/diagnostics). */
  reason: "lock" | "missing" | "corrupt" | "dead-pid" | "stale-heartbeat";
}

export function evaluateSessionLiveness(lockPath: string | null): SessionLiveness {
  if (!lockPath) return { active: false, reason: "missing" };
  if (!existsSync(lockPath)) return { active: false, reason: "missing" };
  const lock = readSessionLockFile(lockPath);
  if (!lock) return { active: false, reason: "corrupt" };
  if (!isPidAlive(lock.pid)) return { active: false, reason: "dead-pid" };
  const heartbeatMs = Date.parse(lock.lastHeartbeat);
  if (Number.isNaN(heartbeatMs) || Date.now() - heartbeatMs > SESSION_LOCK_HEARTBEAT_FRESH_MS) {
    return { active: false, reason: "stale-heartbeat" };
  }
  return { active: true, reason: "lock" };
}
