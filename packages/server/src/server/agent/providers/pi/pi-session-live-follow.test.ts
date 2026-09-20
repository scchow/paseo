import { appendFileSync, mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, expect, test } from "vitest";

import type { AgentTimelineItem } from "../../agent-sdk-types.js";
import {
  linesToPiMessages,
  PiSessionLiveFollow,
  resolvePiSessionFile,
} from "./pi-session-live-follow.js";

const TS_PREFIX = "2026-09-20T00-00-00-000Z";
const SESSION_ID = "01abcdef-1234-5678-9abc-def012345678";

function makeSessionFile(): { sessionFile: string; dir: string; lockFile: string } {
  const dir = mkdtempSync(path.join(tmpdir(), "paseo-live-follow-"));
  const sessionFile = path.join(dir, `${TS_PREFIX}_${SESSION_ID}.jsonl`);
  const lockDir = path.join(dir, ".paseo-session-locks");
  mkdirSync(lockDir, { recursive: true });
  return { sessionFile, dir, lockFile: path.join(lockDir, `${SESSION_ID}.json`) };
}

function writeLock(lockFile: string, pid = process.pid): void {
  writeFileSync(
    lockFile,
    JSON.stringify({
      sessionId: SESSION_ID,
      pid,
      startedAt: new Date().toISOString(),
      lastHeartbeat: new Date().toISOString(),
    }),
  );
}

const hasUserMessage = (items: AgentTimelineItem[]) =>
  items.some((item) => item.type === "user_message");

const hasRunningToolCall = (items: AgentTimelineItem[]) =>
  items.some((item) => item.type === "tool_call" && item.status === "running");

const hasCompletedToolCall = (items: AgentTimelineItem[]) =>
  items.some((item) => item.type === "tool_call" && item.status === "completed");

async function waitFor(
  items: AgentTimelineItem[],
  predicate: (items: AgentTimelineItem[]) => boolean,
  timeoutMs = 3000,
): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (predicate(items)) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`timed out waiting for timeline items: ${JSON.stringify(items)}`);
}

describe("PiSessionLiveFollow", () => {
  test("appends new entries while an external lock is live", async () => {
    const { sessionFile, lockFile } = makeSessionFile();
    writeFileSync(sessionFile, "");
    writeLock(lockFile);

    const items: AgentTimelineItem[] = [];
    const follower = new PiSessionLiveFollow({
      sessionFile,
      onItem: (item) => items.push(item),
      pollMs: 25,
    });
    await follower.start();
    try {
      appendFileSync(
        sessionFile,
        `${JSON.stringify({ type: "message", message: { role: "user", content: "hello from cli" } })}\n`,
      );
      await waitFor(items, hasUserMessage);
      expect(items[0]).toMatchObject({ type: "user_message", text: "hello from cli" });
    } finally {
      follower.stop();
      await follower.drain();
    }
  });

  test("does not append while no external lock is present", async () => {
    const { sessionFile } = makeSessionFile();
    writeFileSync(sessionFile, "");

    const items: AgentTimelineItem[] = [];
    const follower = new PiSessionLiveFollow({
      sessionFile,
      onItem: (item) => items.push(item),
      pollMs: 25,
    });
    await follower.start();
    try {
      appendFileSync(
        sessionFile,
        `${JSON.stringify({ type: "message", message: { role: "user", content: "daemon-owned" } })}\n`,
      );
      // Give the poller several cycles; nothing may be appended.
      await new Promise((resolve) => setTimeout(resolve, 200));
      expect(items).toEqual([]);
    } finally {
      follower.stop();
      await follower.drain();
    }
  });

  test("skips a backlog written while no external owner was observable", async () => {
    const { sessionFile, lockFile } = makeSessionFile();
    writeFileSync(sessionFile, "");

    const items: AgentTimelineItem[] = [];
    const follower = new PiSessionLiveFollow({
      sessionFile,
      onItem: (item) => items.push(item),
      pollMs: 25,
    });
    await follower.start();
    try {
      // Backlog arrives with no lock: offset advances, nothing emitted.
      appendFileSync(
        sessionFile,
        `${JSON.stringify({ type: "message", message: { role: "user", content: "backlog" } })}\n`,
      );
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(items).toEqual([]);

      // Lock appears; a NEW entry is appended.
      writeLock(lockFile);
      appendFileSync(
        sessionFile,
        `${JSON.stringify({ type: "message", message: { role: "user", content: "live" } })}\n`,
      );
      await waitFor(items, hasUserMessage);
      expect(items).toHaveLength(1);
      expect(items[0]).toMatchObject({ type: "user_message", text: "live" });
    } finally {
      follower.stop();
      await follower.drain();
    }
  });

  test("maps tool calls spanning batches through one stateful mapper", async () => {
    const { sessionFile, lockFile } = makeSessionFile();
    writeFileSync(sessionFile, "");
    writeLock(lockFile);

    const items: AgentTimelineItem[] = [];
    const follower = new PiSessionLiveFollow({
      sessionFile,
      onItem: (item) => items.push(item),
      pollMs: 25,
    });
    await follower.start();
    try {
      appendFileSync(
        sessionFile,
        `${JSON.stringify({
          type: "message",
          message: {
            role: "assistant",
            responseId: "r1",
            content: [
              { type: "toolCall", id: "tool-1", name: "read", arguments: { path: "a.txt" } },
            ],
          },
        })}\n`,
      );
      await waitFor(items, hasRunningToolCall);

      appendFileSync(
        sessionFile,
        `${JSON.stringify({
          type: "message",
          message: {
            role: "toolResult",
            toolCallId: "tool-1",
            toolName: "read",
            content: [{ type: "text", text: "file contents" }],
            isError: false,
          },
        })}\n`,
      );
      await waitFor(items, hasCompletedToolCall);
      expect(items.filter((i) => i.type === "tool_call")).toHaveLength(2);
    } finally {
      follower.stop();
      await follower.drain();
    }
  });

  test("tolerates partial trailing lines", async () => {
    const { sessionFile, lockFile } = makeSessionFile();
    writeFileSync(sessionFile, "");
    writeLock(lockFile);

    const items: AgentTimelineItem[] = [];
    const follower = new PiSessionLiveFollow({
      sessionFile,
      onItem: (item) => items.push(item),
      pollMs: 25,
    });
    await follower.start();
    try {
      const entry = JSON.stringify({
        type: "message",
        message: { role: "user", content: "partial then complete" },
      });
      const half = Math.floor(entry.length / 2);
      appendFileSync(sessionFile, entry.slice(0, half));
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(items).toEqual([]);
      appendFileSync(sessionFile, entry.slice(half) + "\n");
      await waitFor(items, (all) => all.length > 0);
      expect(items).toHaveLength(1);
    } finally {
      follower.stop();
      await follower.drain();
    }
  });
});

describe("linesToPiMessages", () => {
  test("extracts message and custom_message entries, skips others", () => {
    const lines = [
      JSON.stringify({ type: "session", id: SESSION_ID, cwd: "/x" }),
      JSON.stringify({ type: "session_info", name: "t" }),
      JSON.stringify({ type: "message", message: { role: "user", content: "hi" } }),
      JSON.stringify({ type: "custom_message", customType: "x", content: "note" }),
      "not json",
      JSON.stringify({ type: "model_change", modelId: "m" }),
    ];
    const messages = linesToPiMessages(lines);
    expect(messages).toHaveLength(2);
    expect(messages[0]).toEqual({ role: "user", content: "hi" });
    expect(messages[1]).toEqual({ role: "custom", content: "note" });
  });
});

describe("resolvePiSessionFile", () => {
  test("finds a flat session file", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "paseo-resolve-flat-"));
    const file = path.join(dir, `${TS_PREFIX}_${SESSION_ID}.jsonl`);
    writeFileSync(file, "{}\n");
    const resolved = await resolvePiSessionFile({
      sessionId: SESSION_ID,
      sessionDir: dir,
    });
    expect(resolved).toBe(file);
  });

  test("finds a session file nested in a per-cwd subdir (real layout)", async () => {
    const sessionsDir = mkdtempSync(path.join(tmpdir(), "paseo-resolve-cwd-"));
    const cwdSubdir = path.join(sessionsDir, "--home-ubuntu-github-local-llm-stack--");
    mkdirSync(cwdSubdir, { recursive: true });
    const file = path.join(cwdSubdir, `${TS_PREFIX}_${SESSION_ID}.jsonl`);
    writeFileSync(file, "{}\n");
    const resolved = await resolvePiSessionFile({
      sessionId: SESSION_ID,
      sessionDir: sessionsDir,
    });
    expect(resolved).toBe(file);
  });

  test("returns null when no file matches", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "paseo-resolve-none-"));
    const resolved = await resolvePiSessionFile({
      sessionId: "does-not-exist",
      sessionDir: dir,
    });
    expect(resolved).toBeNull();
  });
});
