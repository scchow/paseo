import { watch, type Dirent, type FSWatcher } from "node:fs";
import { open, readdir, stat } from "node:fs/promises";
import path from "node:path";

import type { Logger } from "pino";

import type { AgentTimelineItem } from "../../agent-sdk-types.js";
import type { ProviderRuntimeSettings } from "../../provider-launch-config.js";
import { PiHistoryMapper } from "./history-mapper.js";
import type { PiAgentMessage } from "./rpc-types.js";
import {
  evaluateSessionLiveness,
  sessionLockPath,
  type SessionLiveness,
} from "./pi-session-liveness.js";
import { resolvePiSessionsDir } from "./session-descriptor.js";

/**
 * Live-follow for externally-owned pi sessions.
 *
 * When a pi session file is written by a process outside the daemon (CLI
 * window, pi-web, …), the daemon's own pi RPC process never sees those
 * writes, so an imported agent's timeline stays frozen at import time.
 * `PiSessionLiveFollow` tails the session jsonl and appends newly completed
 * entries to the agent timeline through the regular timeline machinery.
 *
 * Invariants:
 * - PURE READER. Opens the session file read-only, never writes/truncates.
 * - Appends only while an external pi process is live on the session
 *   (lockfile pid liveness). Without the signal, the daemon's own RPC
 *   stream is the source of truth and emitting here would duplicate it.
 * - Entry-level granularity: pi appends entries as they complete.
 */

const DEFAULT_POLL_MS = 250;

export interface PiSessionLiveFollowOptions {
  sessionFile: string;
  /** Called with each mapped timeline item (serialized by the follower). */
  onItem: (item: AgentTimelineItem) => Promise<void> | void;
  logger?: Logger;
  pollMs?: number;
  /** Injectable for tests. */
  liveness?: () => SessionLiveness;
}

export class PiSessionLiveFollow {
  private readonly sessionFile: string;
  private readonly onItem: (item: AgentTimelineItem) => Promise<void> | void;
  private readonly logger?: Logger;
  private readonly pollMs: number;
  private readonly liveness: () => SessionLiveness;
  private readonly mapper = new PiHistoryMapper("pi");

  private offset = 0;
  private partialTail = "";
  private pollInFlight = false;
  private watcher: FSWatcher | null = null;
  private timer: NodeJS.Timeout | null = null;
  private queue: Promise<void> = Promise.resolve();
  private stopped = false;

  constructor(options: PiSessionLiveFollowOptions) {
    this.sessionFile = options.sessionFile;
    this.onItem = options.onItem;
    this.logger = options.logger;
    this.pollMs = options.pollMs ?? DEFAULT_POLL_MS;
    this.liveness =
      options.liveness ?? (() => evaluateSessionLiveness(sessionLockPath(this.sessionFile)));
  }

  get file(): string {
    return this.sessionFile;
  }

  async start(): Promise<void> {
    try {
      const info = await stat(this.sessionFile);
      this.offset = info.size;
    } catch {
      // File not there yet; start following from zero.
      this.offset = 0;
    }
    try {
      // Best-effort kick; the polling loop is the reliable path.
      this.watcher = watch(this.sessionFile, () => void this.poll());
    } catch {
      this.watcher = null;
    }
    this.timer = setInterval(() => void this.poll(), this.pollMs);
    this.timer.unref?.();
  }

  stop(): void {
    if (this.stopped) return;
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    this.watcher?.close();
    this.watcher = null;
  }

  async drain(): Promise<void> {
    await this.queue;
  }

  private async poll(): Promise<void> {
    if (this.stopped || this.pollInFlight) return;
    this.pollInFlight = true;
    try {
      await this.pollOnce();
    } finally {
      this.pollInFlight = false;
    }
  }

  private async pollOnce(): Promise<void> {
    if (this.stopped) return;
    let info;
    try {
      info = await stat(this.sessionFile);
    } catch {
      return;
    }
    if (info.size < this.offset) {
      // File shrank (rewrite/compaction/branch switch). Skip the rewritten
      // prefix rather than replay it into the timeline.
      this.offset = info.size;
      this.partialTail = "";
      return;
    }
    if (info.size === this.offset) return;

    const liveness = this.liveness();
    if (!liveness.active) {
      // Still advance the offset so we do not burst-append a backlog of
      // entries that were written while no external owner was observable.
      this.offset = info.size;
      this.partialTail = "";
      return;
    }

    let chunk: Buffer;
    try {
      const fh = await open(this.sessionFile, "r");
      try {
        const length = info.size - this.offset;
        const buffer = Buffer.alloc(Math.max(length, 0));
        await fh.read(buffer, 0, length, this.offset);
        chunk = buffer;
      } finally {
        await fh.close();
      }
    } catch (error) {
      this.logger?.debug({ err: error, file: this.sessionFile }, "live-follow read failed");
      return;
    }

    this.offset = info.size;
    const text = this.partialTail + chunk.toString("utf8");
    const lastNewline = text.lastIndexOf("\n");
    if (lastNewline < 0) {
      this.partialTail = text;
      return;
    }
    this.partialTail = text.slice(lastNewline + 1);
    const lines = text
      .slice(0, lastNewline)
      .split("\n")
      .filter((line) => line.trim().length > 0);
    const messages = linesToPiMessages(lines);
    if (messages.length === 0) return;

    const events = await this.mapper.mapMessages(messages);
    const items = events.filter(
      (event): event is Extract<typeof event, { type: "timeline" }> => event.type === "timeline",
    );
    if (items.length === 0) return;

    this.queue = this.queue.then(async () => {
      for (const event of items) {
        if (this.stopped) break;
        try {
          await this.onItem(event.item);
        } catch (error) {
          this.logger?.debug(
            { err: error, file: this.sessionFile },
            "live-follow item append failed",
          );
          break;
        }
      }
      return;
    });
  }
}

/** Convert raw session jsonl lines to PiAgentMessages the history mapper understands. */
export function linesToPiMessages(lines: readonly string[]): PiAgentMessage[] {
  const messages: PiAgentMessage[] = [];
  for (const line of lines) {
    let entry: unknown;
    try {
      entry = JSON.parse(line);
    } catch {
      continue;
    }
    if (typeof entry !== "object" || entry === null) continue;
    const record = entry as Record<string, unknown>;
    if (record.type === "message" && typeof record.message === "object" && record.message) {
      messages.push(record.message as PiAgentMessage);
    } else if (record.type === "custom_message" && typeof record.content === "string") {
      messages.push({ role: "custom", content: record.content });
    }
  }
  return messages;
}

/**
 * Resolve the on-disk session file for a pi session id, using the same
 * directory resolution rules as the importable-session listing.
 */
export async function resolvePiSessionFile(input: {
  sessionId: string;
  cwd?: string;
  runtimeSettings?: ProviderRuntimeSettings | null;
  sessionDir?: string;
  env?: NodeJS.ProcessEnv;
}): Promise<string | null> {
  const sessionsDir = await resolvePiSessionsDir({
    cwd: input.cwd,
    sessionDir: input.sessionDir,
    runtimeSettings: input.runtimeSettings ?? undefined,
    env: input.env,
  });
  const suffix = `_${input.sessionId}.jsonl`;
  // Session files are nested under per-cwd subdirectories
  // (e.g. sessions/<escaped-cwd>/<ts>_<id>.jsonl), so walk the tree rather
  // than a flat readdir of the sessions parent.
  const matches: string[] = [];
  await collectSessionFiles(sessionsDir, suffix, matches);
  if (matches.length === 0) return null;
  if (matches.length === 1) return matches[0];
  // Multiple files for one id (rare); take the most recently modified.
  const withMtime = await Promise.all(
    matches.map(async (full) => {
      try {
        const info = await stat(full);
        return { full, mtime: info.mtimeMs };
      } catch {
        return { full, mtime: 0 };
      }
    }),
  );
  withMtime.sort((a, b) => b.mtime - a.mtime);
  return withMtime[0].full;
}

/** Recursively collect `*suffix` files under `dir` (the sessions tree nests
 * per-cwd subdirectories). */
async function collectSessionFiles(dir: string, suffix: string, out: string[]): Promise<void> {
  let entries: Dirent[];
  try {
    entries = await readdir(dir, { withFileTypes: true });
  } catch {
    return;
  }
  for (const entry of entries) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      await collectSessionFiles(full, suffix, out);
    } else if (entry.isFile() && entry.name.endsWith(suffix)) {
      out.push(full);
    }
  }
}
