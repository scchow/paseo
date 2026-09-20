import { mkdtempSync, writeFileSync, mkdirSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, test } from "vitest";

import {
  evaluateSessionLiveness,
  isPidAlive,
  SESSION_LOCK_HEARTBEAT_FRESH_MS,
  readSessionLockFile,
  sessionIdFromSessionFileName,
  sessionLockPath,
  type PiSessionLock,
} from "./pi-session-liveness.js";

const TS_PREFIX = "2026-09-20T00-00-00-000Z";

describe("pi session liveness", () => {
  test("derives session id from session file names", () => {
    expect(sessionIdFromSessionFileName(`${TS_PREFIX}_01abc.jsonl`)).toBe("01abc");
    expect(sessionIdFromSessionFileName(`${TS_PREFIX}_01abc.json`)).toBeNull();
    expect(sessionIdFromSessionFileName("no-underscore.jsonl")).toBeNull();
    expect(sessionIdFromSessionFileName(`_.jsonl`)).toBeNull();
  });

  test("lock path sits in a sibling lock dir keyed by session id", () => {
    const sessionFile = path.join("/sessions/cwd", `${TS_PREFIX}_01abc.jsonl`);
    expect(sessionLockPath(sessionFile)).toBe(
      path.join("/sessions/cwd", ".paseo-session-locks", "01abc.json"),
    );
    expect(sessionLockPath("/sessions/no-underscore.jsonl")).toBeNull();
  });

  test("reads and validates lock files", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "paseo-lock-"));
    const lockFile = path.join(dir, "01abc.json");
    const lock: PiSessionLock = {
      sessionId: "01abc",
      pid: process.pid,
      startedAt: "2026-09-20T00:00:00.000Z",
      lastHeartbeat: "2026-09-20T00:00:01.000Z",
    };
    writeFileSync(lockFile, JSON.stringify(lock));
    expect(readSessionLockFile(lockFile)).toEqual(lock);
    expect(readSessionLockFile(path.join(dir, "missing.json"))).toBeNull();

    writeFileSync(lockFile, JSON.stringify({ sessionId: "01abc", pid: "nope" }));
    expect(readSessionLockFile(lockFile)).toBeNull();
    writeFileSync(lockFile, "{corrupt");
    expect(readSessionLockFile(lockFile)).toBeNull();
  });

  test("pid liveness matches process state", () => {
    expect(isPidAlive(process.pid)).toBe(true);
    // PID 4194303 is beyond typical max on Linux and never valid on macOS.
    expect(isPidAlive(4194303)).toBe(false);
  });

  describe("evaluateSessionLiveness", () => {
    let dir: string;
    let lockFile: string;

    beforeAll(() => {
      dir = mkdtempSync(path.join(tmpdir(), "paseo-lock-eval-"));
      mkdirSync(path.join(dir, ".paseo-session-locks"), { recursive: true });
      lockFile = path.join(dir, ".paseo-session-locks", "01abc.json");
    });

    test("no lock file => not active", () => {
      expect(evaluateSessionLiveness(lockFile)).toEqual({ active: false, reason: "missing" });
      expect(evaluateSessionLiveness(null)).toEqual({ active: false, reason: "missing" });
    });

    test("live pid with fresh heartbeat => active", () => {
      writeFileSync(
        lockFile,
        JSON.stringify({
          sessionId: "01abc",
          pid: process.pid,
          startedAt: "x",
          lastHeartbeat: new Date().toISOString(),
        }),
      );
      expect(evaluateSessionLiveness(lockFile)).toEqual({ active: true, reason: "lock" });
    });

    test("live pid with stale heartbeat => not active (pid reuse guard)", () => {
      writeFileSync(
        lockFile,
        JSON.stringify({
          sessionId: "01abc",
          pid: process.pid,
          startedAt: "x",
          lastHeartbeat: new Date(
            Date.now() - SESSION_LOCK_HEARTBEAT_FRESH_MS - 5000,
          ).toISOString(),
        }),
      );
      expect(evaluateSessionLiveness(lockFile)).toEqual({
        active: false,
        reason: "stale-heartbeat",
      });
    });

    test("dead pid lock => not active (stale locks self-invalidate)", () => {
      writeFileSync(
        lockFile,
        JSON.stringify({ sessionId: "01abc", pid: 4194303, startedAt: "x", lastHeartbeat: "y" }),
      );
      expect(evaluateSessionLiveness(lockFile)).toEqual({ active: false, reason: "dead-pid" });
    });

    test("corrupt lock => not active", () => {
      writeFileSync(lockFile, "not json");
      expect(evaluateSessionLiveness(lockFile)).toEqual({ active: false, reason: "corrupt" });
    });
  });

  afterAll(() => {
    // best-effort cleanup via readdir not needed for tmpdirs
  });
});
