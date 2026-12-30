import fs from 'node:fs';
import os from 'node:os';
import readline from 'node:readline';
import path from 'node:path';
import crypto from 'node:crypto';
import type { Logger } from 'pino';
import { LeaseHeldError, Session, type EventSink } from './session.js';
import { mapAgentMessage } from './history.js';
import { KeyCounter } from './keys.js';
import { manglePath } from './paths.js';
import { isInside, parseRoots, prepareWorkdir, type WorkdirRoot } from './workdir.js';
import {
  gcLeases,
  inspectLease,
  inspectLeaseAsync,
  leaseKind,
  leasePath,
  readLeaseRawAsync,
  writeAtomic,
  type Lease,
  type LeaseInspection,
} from './lease.js';
import { SessionFileCache, type FileSummary } from './filecache.js';
import { stripLoneSurrogates } from './jsonl.js';
import { modelRefOf, normalizeModel, normalizeModelList, OWNER_TOO_OLD_MESSAGE, resolveModel, type ModelEntry, type ModelListing, type ModelRef } from './models.js';
import {
  QUEUE_MAX_ACTIVE,
  QUEUE_MAX_ATTEMPTS,
  backoffMs,
  isActive,
  isSteeredPending,
  newQueueId,
  pendingView,
  pruneQueue,
  queueFilePath,
  restoreItems,
  type DeliveredAs,
  type PendingItemView,
  type PromptImage,
  type QueueItem,
} from './queue.js';
import type { AgentMessage, AgentState, ChatMessage, LiveInstance, SessionOwner, SessionSummary } from './types.js';

export interface SessionManagerOptions {
  sessionDir: string;
  workdir: string;
  /** CONTRACT §12 roots for client-chosen workdirs (default: [workdir]). */
  workdirRoots?: WorkdirRoot[];
  bin: string;
  maxAgents: number;
  idleKillMs: number;
  extraArgs: string[];
  log: Logger;
  /** Test hook: disable timers (sweep, lease GC, dir watcher). */
  noTimers?: boolean;
}

/** Agent-slot capacity reached (503). */
export class BusyError extends Error {
  readonly code = 503;
  constructor(max?: number) {
    super(max
      ? `All ${max} agent slots are busy — stop an idle session or retry shortly`
      : 'All agents busy');
  }
}

/** pi failed to start (409, carries pi's startup stderr). */
export class SpawnError extends Error {
  readonly code = 409;
  constructor(message: string) {
    super(message);
  }
}

/** Another writer owns the session (409 `session_live`). */
export class SessionLiveError extends Error {
  readonly code = 409;
  readonly apiCode = 'session_live';
  constructor(message: string) {
    super(message);
  }
}

/** §11: unknown model / session (404). */
export class ModelNotFoundError extends Error {
  readonly code = 404;
}

/** §11: legacy `{modelId}` matches several providers (400). */
export class AmbiguousModelError extends Error {
  readonly code = 400;
}

/** §16 background route outcome. */
export type BackgroundResult =
  | { status: 200; detached: boolean | null }
  | { status: 404 | 409 | 502; error: string; code?: string };

/** §16: extension command the owner extension (v8) registers in every pi process. */
export const REMOTE_BACKGROUND_COMMAND = '/remote-background';
const BACKGROUND_RPC_TIMEOUT_MS = 10_000;
const OWNER_NO_BACKGROUND_MESSAGE =
  'The host TUI cannot background a running command (Remote Pi owner extension older than v8) — reload the TUI (/reload)';

/** §11: the transport could not serve the model op (502). */
export class ModelTransportError extends Error {
  readonly code = 502;
}

/** POST /api/sessions §12 options. */
export interface CreateOptions {
  /** Absolute directory inside the configured roots; absent = server default. */
  workdir?: string | undefined;
  /** `mkdir -p` a missing `workdir` (default false → 404 workdir_missing). */
  createDir?: boolean | undefined;
}

/** GET /api/dirs `recent` row. */
export interface RecentWorkdir {
  path: string;
  lastUsedAt: number;
  sessions: number;
}

/** Lease-derived ownership of a session file. `unknown` = treat as owned. */
export type LeaseOwner = SessionOwner | 'unknown';

/** Metadata of one pi session file (from the incremental file cache). */
interface SessionFileMeta {
  id: string;
  file: string;
  name: string;
  workdir: string | null;
  createdAt: number;
  /** File mtime (rounded — iOS decodes Int strictly). */
  lastActivityAt: number;
  messageCount: number;
  lastMessageAt: number | null;
  /** Last model recorded in the file (`provider/id`), for sessions not open live. */
  model: string | null;
  /** A `<file>.lease` sidecar was present at the last directory walk. */
  hasLease: boolean;
}

const ACTIVE_WINDOW_MS = 5 * 60_000;
/** Send-now: how long to wait for an interrupted turn to settle before falling back to steer. */
const SEND_NOW_SETTLE_MS = 5_000;
/** §15 cancel: max wait for the session's dispatch slot (another send in flight). */
const CANCEL_LOCK_WAIT_MS = 15_000;
/** §15 cancel (RPC child): max wait for a point where pi's queue mirror is exact. */
const CANCEL_SAFE_WAIT_MS = 10_000;
/** §15 cancel: clear_queue / re-queue RPC timeout (generous — a timeout here is ambiguous). */
const CANCEL_RPC_TIMEOUT_MS = 30_000;

/** §15 cancel disposition (the route maps it to HTTP). */
export type CancelResult =
  | { result: 'cancelled' }
  | { result: 'not_found' }
  | { result: 'already_delivered' }
  | { result: 'unsupported'; error: string }
  | { result: 'busy'; error: string }
  | { result: 'failed'; error: string };
const WRITING_WINDOW_MS = 30_000;
const INDEX_TTL_MS = 5_000;
/** Serve a stale walk while refreshing in the background, up to this age. */
const INDEX_MAX_STALE_MS = 60_000;
const WALK_CONCURRENCY = 16;
const MAX_LISTED = 250;
const MIN_PREFIX = 12;
const UNLOAD_AFTER_MS = 15 * 60_000;
const CREATE_IDEMPOTENCY_MS = 10 * 60_000;
const LEASE_GC_INTERVAL_MS = 10 * 60_000;
/** A file written this recently by nobody holding a lease = unowned live writer. */
const UNOWNED_WRITE_WINDOW_MS = 30_000;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Sanitize an uploaded file's original name to a safe basename (no path, no
 * unsafe chars), so it can never escape the temp dir. Shared by the single
 * and chunked upload paths. */
function Manager_safeUploadName(rawName: string): string {
  const base = (rawName.split(/[\\/]/).pop() ?? 'file').trim();
  return base.replace(/[^A-Za-z0-9._-]/g, '_').replace(/^\.+/, '').slice(0, 120) || 'file';
}

function shorten(text: string): string {
  return text.length > 48 ? `${text.slice(0, 48)}…` : text;
}

/**
 * Owns the session lifecycle and discovers ALL pi sessions on the host (the
 * session dir defaults to pi's own storage). Ownership comes from leases only:
 *  - TUI lease held → proxy to the host TUI over its IPC endpoint;
 *  - no lease       → spawn a `pi --mode rpc` child under a bridge lease;
 *  - SSE viewers of unowned sessions get a read-only file tailer.
 */
export class SessionManager {
  private readonly sessions = new Map<string, Session>();
  private readonly options: SessionManagerOptions;
  /** Last directory walk (disk metas only; loaded sessions are overlaid per read). */
  private walkCache: { at: number; generation: number; entries: Map<string, SessionFileMeta> } | null = null;
  private indexGeneration = 0;
  private walkInflight: Promise<Map<string, SessionFileMeta>> | null = null;
  private readonly startLocks = new Map<string, Promise<Session | null>>();
  /** Idempotency keys for mutating POSTs (create/fork): key → first result for 10 min. */
  private readonly idempotency = new Map<string, { at: number; promise: Promise<unknown> }>();
  /** Last time a bridge transport for a file ended (unowned-writer heuristic). */
  private readonly lastBridgeExit = new Map<string, number>();
  /**
   * §17: inline prompt images, held in memory by queue-item id until the item
   * is delivered to pi. Kept off QueueItem so they never hit the queue file or
   * the pending wire view (images are large base64 and single-use).
   */
  private readonly queueImages = new Map<string, PromptImage[]>();
  readonly files: SessionFileCache;
  /** CONTRACT §12 allowed roots for client-chosen working directories. */
  readonly workdirRoots: WorkdirRoot[];

  constructor(options: SessionManagerOptions) {
    this.options = options;
    this.workdirRoots = options.workdirRoots?.length ? options.workdirRoots : parseRoots(undefined, options.workdir);
    fs.mkdirSync(options.sessionDir, { recursive: true });
    // 512 MB: large real sessions (the biggest here parse to ~190 MB) must
    // stay resident. The old 100 MB default evicted any one of them whenever a
    // third session loaded, so every /messages after that cold-reparsed the
    // whole file — the recurring source of client "request timed out".
    this.files = new SessionFileCache({
      maxMessageBytes: 512 * 1024 * 1024,
      onAsyncUpdate: () => this.invalidateIndex(),
    });
    if (!options.noTimers) {
      setInterval(() => this.sweep(), 60_000).unref();
      setTimeout(() => void this.collectLeaseGarbage(), 5_000).unref();
      setInterval(() => void this.collectLeaseGarbage(), LEASE_GC_INTERVAL_MS).unref();
      this.watchSessionDir();
    }
  }

  /** Recursive fs.watch; only session JSONL changes invalidate the index —
   *  lease/tmp/queue/stats sidecar writes are ignored (no invalidation storms). */
  private watchSessionDir(): void {
    try {
      const watcher = fs.watch(this.options.sessionDir, { recursive: true }, (_ev, name) => {
        const n = name ? name.toString() : '';
        if (!n || n.endsWith('.jsonl')) this.invalidateIndex();
      });
      watcher.on('error', () => this.invalidateIndex());
    } catch {
      this.options.log.debug('recursive fs.watch unavailable — using TTL only');
    }
  }

  async collectLeaseGarbage(): Promise<void> {
    try {
      const r = await gcLeases(this.options.sessionDir);
      if (r.staleLeases || r.tmpFiles) this.options.log.info(r, 'lease GC removed stale sidecars');
    } catch (err) {
      this.options.log.warn({ err: (err as Error).message }, 'lease GC failed');
    }
  }

  /* ---------------- ids & paths ---------------- */

  private nextId(): string {
    return crypto.randomUUID().replace(/-/g, '').slice(0, 16);
  }

  /** Server default working directory (REMOTE_PI_WORKDIR). */
  get defaultWorkdir(): string {
    return this.options.workdir;
  }

  /** App-created sessions live inside the mangled workdir dir — where pi itself stores them. */
  sessionFile(id: string, workdir: string = this.options.workdir): string {
    return path.join(this.options.sessionDir, manglePath(workdir), `${id}.jsonl`);
  }

  /* ---------------- discovery ---------------- */

  invalidateIndex(): void {
    this.indexGeneration++;
  }

  /** Last walk + overlay (possibly stale) — for background maintenance only. */
  private peekIndex(): Map<string, SessionFileMeta> {
    return this.overlay(this.walkCache?.entries ?? new Map());
  }

  /**
   * Session index with stale-while-revalidate semantics. The directory walk is
   * async (fs.promises + incremental file summaries) and shared by concurrent
   * callers. A dirty (watcher-invalidated) or expired walk is refreshed in the
   * background while callers get the previous one — unless it is very old or
   * `fresh` is requested (e.g. an id lookup that missed).
   */
  private async getIndex(fresh = false): Promise<Map<string, SessionFileMeta>> {
    const cache = this.walkCache;
    const age = cache ? Date.now() - cache.at : Infinity;
    const clean = cache !== null && cache.generation === this.indexGeneration && age < INDEX_TTL_MS;
    if (cache && clean && !fresh) return this.overlay(cache.entries);
    const walk = this.refreshWalk();
    if (cache && !fresh && age < INDEX_MAX_STALE_MS) {
      walk.catch(() => undefined);
      return this.overlay(cache.entries);
    }
    return this.overlay(await walk);
  }

  private refreshWalk(): Promise<Map<string, SessionFileMeta>> {
    if (this.walkInflight) return this.walkInflight;
    const generation = this.indexGeneration;
    const p = (async () => {
      const entries = new Map<string, SessionFileMeta>();
      await this.walkSessionDir(this.options.sessionDir, entries, 0);
      this.walkCache = { at: Date.now(), generation, entries };
      return entries;
    })().finally(() => {
      if (this.walkInflight === p) this.walkInflight = null;
    });
    this.walkInflight = p;
    return p;
  }

  /**
   * Loaded sessions win: re-key any meta pointing at the same FILE under the
   * session's canonical id (pre-rekey placeholder ids never list twice) and
   * add running sessions whose JSONL pi has not written yet.
   */
  private overlay(walk: Map<string, SessionFileMeta>): Map<string, SessionFileMeta> {
    if (this.sessions.size === 0) return walk;
    const entries = new Map(walk);
    const byFile = new Map<string, string>();
    for (const [k, m] of entries) byFile.set(path.resolve(m.file), k);
    for (const s of this.sessions.values()) {
      const key = byFile.get(path.resolve(s.file));
      const meta = key ? entries.get(key) : undefined;
      if (meta && key) {
        if (key !== s.id) {
          entries.delete(key);
          entries.set(s.id, { ...meta, id: s.id });
        }
      } else if (s.running) {
        entries.set(s.id, {
          id: s.id,
          file: s.file,
          name: s.name,
          workdir: s.workdir,
          createdAt: s.createdAt,
          lastActivityAt: Math.round(s.lastActivityAt),
          messageCount: s.messageCount,
          lastMessageAt: null,
          model: s.model,
          hasLease: true,
        });
      }
    }
    return entries;
  }

  private async walkSessionDir(dir: string, out: Map<string, SessionFileMeta>, depth: number): Promise<void> {
    if (depth > 3) return;
    let children: fs.Dirent[];
    try {
      children = await fs.promises.readdir(dir, { withFileTypes: true });
    } catch {
      return;
    }
    const names = new Set(children.map((c) => c.name));
    const files = children.filter((c) => c.isFile() && c.name.endsWith('.jsonl'));
    // Bounded parallelism: enough to keep the libuv pool busy, never a flood.
    for (let i = 0; i < files.length; i += WALK_CONCURRENCY) {
      await Promise.all(files.slice(i, i + WALK_CONCURRENCY).map(async (child) => {
        const full = path.join(dir, child.name);
        let stat: fs.Stats;
        try {
          stat = await fs.promises.stat(full);
        } catch {
          return;
        }
        const sum = await this.files.summaryFast(full, stat);
        const meta = this.metaFor(full, stat, sum, names.has(`${child.name}.lease`));
        const prev = out.get(meta.id);
        if (!prev || prev.lastActivityAt < meta.lastActivityAt) out.set(meta.id, meta);
      }));
    }
    for (const child of children) {
      if (child.isDirectory() && !child.name.startsWith('.')) {
        await this.walkSessionDir(path.join(dir, child.name), out, depth + 1);
      }
    }
  }

  private metaFor(file: string, stat: fs.Stats, sum: FileSummary, hasLease: boolean): SessionFileMeta {
    const base = path.basename(file, '.jsonl');
    let name = sum.sessionName ?? (sum.firstUserText ? shorten(sum.firstUserText) : null);
    if (!name && sum.cwd) {
      const dirName = sum.cwd.split(/[\\/]/).filter(Boolean).pop();
      const date = stat.mtime.toISOString().slice(0, 10);
      name = dirName ? `${dirName} · ${date}` : date;
    }
    return {
      id: sum.headerId ?? base,
      file,
      name: name ?? `pi session · ${base.slice(0, 8)}`,
      workdir: sum.cwd,
      createdAt: sum.createdAt ?? Math.round(stat.birthtimeMs || stat.mtimeMs),
      lastActivityAt: Math.round(stat.mtimeMs),
      messageCount: sum.messageCount,
      lastMessageAt: sum.lastMessageAt,
      model: sum.model,
      hasLease,
    };
  }

  /** Exact id, else a unique prefix of ≥ 12 chars (UUIDv7 share time prefixes). */
  private async resolveMeta(id: string): Promise<SessionFileMeta | null> {
    const lookup = (index: Map<string, SessionFileMeta>): SessionFileMeta | null | undefined => {
      const exact = index.get(id);
      if (exact) return exact;
      if (id.length < MIN_PREFIX) return undefined;
      let hit: SessionFileMeta | undefined;
      for (const meta of index.values()) {
        if (!meta.id.startsWith(id)) continue;
        if (hit) return null; // ambiguous — never guess
        hit = meta;
      }
      return hit;
    };
    const first = lookup(await this.getIndex());
    if (first !== undefined) return first;
    // Miss on a possibly stale index (a session created seconds ago): re-walk once.
    return lookup(await this.getIndex(true)) ?? null;
  }

  /**
   * CONTRACT-V2 §14: session id + display name for a session FILE (turn-end
   * notifications). Same names as the session list; re-walks once on a miss
   * (a session created seconds ago). Null when the file is not indexed.
   */
  async describeFile(file: string): Promise<{ id: string; name: string; workdir: string | null } | null> {
    const norm = (f: string): string => (process.platform === 'win32' ? path.resolve(f).toLowerCase() : path.resolve(f));
    const want = norm(file);
    const find = (index: Map<string, SessionFileMeta>): SessionFileMeta | undefined => {
      for (const meta of index.values()) if (norm(meta.file) === want) return meta;
      return undefined;
    };
    const meta = find(await this.getIndex()) ?? find(await this.getIndex(true));
    if (!meta) return null;
    const s = this.sessions.get(meta.id);
    return { id: meta.id, name: (s?.running ? s.name : meta.name) || meta.name, workdir: meta.workdir };
  }

  private sessionByFile(file: string): Session | undefined {
    const key = path.resolve(file);
    for (const s of this.sessions.values()) if (path.resolve(s.file) === key) return s;
    return undefined;
  }

  /** Get-or-create the registered Session for a meta (queue restored once). */
  private sessionFor(meta: SessionFileMeta): Session {
    const existing = this.sessions.get(meta.id) ?? this.sessionByFile(meta.file);
    if (existing) return existing;
    const session = new Session(
      meta.id,
      meta.name,
      meta.file,
      this.options.bin,
      meta.workdir ?? this.options.workdir,
      this.options.sessionDir,
      this.options.extraArgs,
      this.options.log,
      'pi',
    );
    session.messageCount = meta.messageCount;
    session.createdAt = meta.createdAt;
    session.lastActivityAt = meta.lastActivityAt;
    this.register(session);
    return session;
  }

  private register(session: Session): void {
    this.sessions.set(session.id, session);
    // CONTRACT-V2 §13: live keys + tailer are seeded from the same file cache as /messages.
    session.keySource = (file) => this.files.keySnapshot(file);
    this.wireQueue(session);
    session.onFenced = () => this.handleFenced(session);
  }

  get(id: string): Session | null {
    return this.sessions.get(id) ?? null;
  }

  /** Registered Session for an id (exact or unique ≥12-char prefix); loads its queue. */
  async find(id: string): Promise<Session | null> {
    const loaded = this.sessions.get(id);
    if (loaded) return loaded;
    const meta = await this.resolveMeta(id);
    return meta ? this.sessionFor(meta) : null;
  }

  /* ---------------- ownership ---------------- */

  /** Fresh (uncached) lease-derived ownership of a session. */
  async ownership(id: string): Promise<{ owner: LeaseOwner; lease: Lease | null; session: Session | null }> {
    const session = await this.find(id);
    if (!session) return { owner: 'none', lease: null, session: null };
    if (session.hasChild) return { owner: 'bridge', lease: null, session };
    const insp = await inspectLeaseAsync(session.file);
    if (insp.state === 'unknown') return { owner: 'unknown', lease: null, session };
    if (insp.state === 'held' && insp.lease) return { owner: leaseKind(insp.lease), lease: insp.lease, session };
    return { owner: 'none', lease: null, session };
  }

  /** Lease held by a host TUI (proxy target), if any. */
  async getLiveLeaseInfo(id: string): Promise<Lease | null> {
    const o = await this.ownership(id);
    return o.owner === 'tui' ? o.lease : null;
  }

  /** True when a host TUI (or an undeterminable owner) holds the session. */
  async isHostOwned(id: string): Promise<boolean> {
    const o = (await this.ownership(id)).owner;
    return o === 'tui' || o === 'unknown';
  }

  /**
   * No lease, no bridge transport, yet the file was written in the last 30 s
   * by someone other than our own (now stopped) child: an unowned writer (an
   * old TUI that lost the lease race, a print-mode pi…). Spawning a child now
   * would make two writers.
   */
  async hasUnownedRecentWriter(id: string): Promise<boolean> {
    const o = await this.ownership(id);
    if (o.owner !== 'none') return false;
    const s = o.session;
    if (!s || s.running) return false;
    try {
      const mtime = (await fs.promises.stat(s.file)).mtimeMs;
      if (Date.now() - mtime >= UNOWNED_WRITE_WINDOW_MS) return false;
      // Writes up to our own transport's end, or a holder's clean release
      // (tombstone), were made by the single writer of the time.
      const ours = this.lastBridgeExit.get(path.resolve(s.file)) ?? 0;
      const tomb = await readLeaseRawAsync(s.file);
      const released = tomb.state === 'ok' ? (tomb.lease.releasedAt ?? 0) : 0;
      return mtime > Math.max(ours, released) + 2_000;
    } catch {
      return false;
    }
  }

  /**
   * Graceful takeover handshake (turn ?force=1): hello first (line-buffered),
   * then abort + release; wait for the lease to go away. Never force-kills.
   */
  async handshakeRelease(id: string, timeoutMs = 8000): Promise<boolean> {
    const s = await this.find(id);
    if (!s) return false;
    const lease = await this.getLiveLeaseInfo(id);
    if (!lease) return true;
    if (s.isProxy) s.stop('takeover');
    const helper = new Session(`${s.id}~release`, s.name, s.file, this.options.bin, s.workdir,
      this.options.sessionDir, [], this.options.log.child({ release: true }));
    try {
      await helper.attachOwner(lease);
      await helper.abort();
      await helper.request({ type: 'release' }, 3_000).catch(() => undefined);
    } catch (err) {
      this.options.log.warn({ sessionId: id, err: (err as Error).message }, 'release handshake failed');
    } finally {
      helper.stop('release done');
    }
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const insp = await inspectLeaseAsync(s.file);
      if (insp.state === 'absent' || insp.state === 'stale') return true;
      await sleep(250);
    }
    return false;
  }

  /* ---------------- lifecycle ---------------- */

  /** Re-key a started session under pi's canonical id (JSONL header id). */
  private canonicalRekey(session: Session): void {
    const piId = session.piId;
    const key = session.id;
    if (!piId || piId === key || this.sessions.get(key) !== session) return;
    this.sessions.delete(key);
    session.id = piId;
    this.sessions.set(piId, session);
    session.newEpoch();
    try {
      const placeholder = this.sessionFile(key, session.workdir);
      if (path.resolve(placeholder) !== path.resolve(session.file) && fs.existsSync(placeholder)
          && fs.statSync(placeholder).size === 0) {
        fs.unlinkSync(placeholder);
      }
    } catch { /* best effort */ }
    this.invalidateIndex();
    this.options.log.info({ from: key, to: piId }, 'session re-keyed to canonical pi id');
  }

  /** Bridge children only — owner proxies never consume a slot. */
  get runningCount(): number {
    let n = 0;
    for (const s of this.sessions.values()) if (s.hasChild) n++;
    return n;
  }

  /** Free a slot by stopping the stalest idle child (no viewers first). */
  private ensureAgentSlot(): boolean {
    if (this.runningCount < this.options.maxAgents) return true;
    const now = Date.now();
    const evictable = [...this.sessions.values()]
      .filter((x) => x.hasChild && !x.isBusy && !x.error && !x.queue.some(isActive)
        && now - x.lastActivityAt > 60_000)
      .sort((a, b) => (a.sinkCount() - b.sinkCount()) || (a.lastActivityAt - b.lastActivityAt));
    for (const victim of evictable) {
      if (this.runningCount < this.options.maxAgents) break;
      this.options.log.info({ sessionId: victim.id }, 'evicting idle agent to free a slot');
      victim.stop('evicted for capacity');
    }
    return this.runningCount < this.options.maxAgents;
  }

  /** Run `fn` once per idempotency key (10 min window); failures are not cached. */
  idempotent<T>(key: string | undefined, fn: () => Promise<T>): Promise<T> {
    if (!key) return fn();
    const prior = this.idempotency.get(key);
    if (prior && Date.now() - prior.at < CREATE_IDEMPOTENCY_MS) return prior.promise as Promise<T>;
    const promise = fn();
    this.idempotency.set(key, { at: Date.now(), promise });
    promise.catch(() => {
      if (this.idempotency.get(key)?.promise === promise) this.idempotency.delete(key);
    });
    return promise;
  }

  /**
   * Create a session. `clientRequestId` makes it idempotent: a repeat within
   * 10 min returns the same session (lost HTTP response retries).
   */
  create(name: string, clientRequestId?: string, opts: CreateOptions = {}): Promise<Session> {
    return this.idempotent(clientRequestId ? `create:${clientRequestId}` : undefined, async () => {
      // §12: validated (and mkdir -p'd) inside the idempotent body — a retried
      // clientRequestId never re-validates, re-creates the dir or spawns twice.
      const workdir = opts.workdir === undefined
        ? this.options.workdir
        : prepareWorkdir(opts.workdir, this.workdirRoots, opts.createDir === true);
      return this.createUnlocked(name, workdir);
    });
  }

  private async createUnlocked(name: string, workdir: string): Promise<Session> {
    if (!this.ensureAgentSlot()) throw new BusyError(this.options.maxAgents);
    const id = this.nextId();
    const session = new Session(
      id,
      name,
      this.sessionFile(id, workdir),
      this.options.bin,
      workdir,
      this.options.sessionDir,
      this.options.extraArgs,
      this.options.log,
    );
    session.passNameOnce = name.trim().length > 0;
    this.register(session);
    this.invalidateIndex();
    try {
      await session.start();
      this.throwIfDead(session);
    } catch (err) {
      session.stop('create failed');
      this.sessions.delete(session.id);
      throw err;
    }
    this.canonicalRekey(session);
    return session;
  }

  private throwIfDead(session: Session): void {
    if (session.closed || !session.running) {
      throw new SpawnError(session.error ? `pi failed to start: ${session.error}` : 'pi exited before the session was ready');
    }
  }

  /** Bring a session's transport up (proxy to the TUI owner, or spawn a child). */
  async ensureRunning(id: string): Promise<Session | null> {
    const existing = this.startLocks.get(id);
    if (existing) return existing;
    const pending = this.ensureRunningUnlocked(id);
    this.startLocks.set(id, pending);
    try {
      return await pending;
    } finally {
      if (this.startLocks.get(id) === pending) this.startLocks.delete(id);
    }
  }

  private async ensureRunningUnlocked(id: string): Promise<Session | null> {
    const session = await this.find(id);
    if (!session) return null;
    for (let attempt = 0; attempt < 2; attempt++) {
      const insp = inspectLease(session.file);
      if (insp.state === 'unknown') throw new LeaseHeldError('unknown', null);
      const lease = insp.state === 'held' ? insp.lease : null;
      const oursForThisFile = lease !== null && leaseKind(lease) === 'bridge' && lease.bridgePid === process.pid;
      if (oursForThisFile && !session.hasChild && !this.anyChildFor(session.file)) {
        // Orphaned sidecar from one of OUR children that is gone — reclaimable.
        try { fs.unlinkSync(leasePath(session.file)); } catch { /* raced */ }
        continue;
      }
      if (lease && !oursForThisFile) {
        if (leaseKind(lease) === 'bridge') {
          session.externalOwner = 'bridge';
          throw new SessionLiveError('Session is driven by another Remote Pi bridge process');
        }
        // Host TUI is the single writer → proxy to it.
        session.externalOwner = 'tui';
        if (session.hasChild) await session.standDownChild();
        if (session.isProxy && session.ownerLease?.epoch === lease.epoch
            && session.ownerLease.holder.nonce === lease.holder.nonce) {
          return session;
        }
        await this.attachOwner(session, lease);
        return session;
      }
      session.externalOwner = 'none';
      if (session.isProxy) session.stop('owner released the lease');
      if (session.hasChild) return session;
      if (!this.ensureAgentSlot()) throw new BusyError(this.options.maxAgents);
      try {
        await session.start();
      } catch (err) {
        if (err instanceof LeaseHeldError && attempt === 0) continue; // a TUI claimed it meanwhile
        throw err;
      }
      this.throwIfDead(session);
      this.canonicalRekey(session);
      return session;
    }
    return session;
  }

  private anyChildFor(file: string): boolean {
    const key = path.resolve(file);
    for (const s of this.sessions.values()) if (s.hasChild && path.resolve(s.file) === key) return true;
    return false;
  }

  /** Attach as owner proxy; waits briefly for a just-written lease to publish its ipc. */
  private async attachOwner(session: Session, lease: Lease): Promise<void> {
    let current = lease;
    const deadline = Date.now() + 3_000;
    while (!current.ipc && Date.now() < deadline) {
      await sleep(250);
      const insp = inspectLease(session.file);
      if (insp.state !== 'held' || !insp.lease) break;
      current = insp.lease;
    }
    if (!current.ipc) {
      throw new SessionLiveError('The host TUI owns this session but its control channel is unavailable — restart that pi TUI to load the updated remote-pi-owner extension');
    }
    try {
      await session.attachOwner(current);
    } catch (err) {
      throw new SessionLiveError(`Host TUI owns this session but did not answer (${(err as Error).message})`);
    }
  }

  /** Our bridge lease was pre-empted by a host TUI: stand the child down and proxy instead. */
  private handleFenced(session: Session): void {
    void (async () => {
      await session.standDownChild();
      for (let i = 0; i < 10; i++) {
        const insp = inspectLease(session.file);
        if (insp.state === 'held' && insp.lease && leaseKind(insp.lease) === 'tui') {
          session.externalOwner = 'tui';
          if (insp.lease.ipc) {
            try {
              await session.attachOwner(insp.lease);
              this.options.log.info({ sessionId: session.id }, 'fenced child replaced by owner proxy');
              this.dispatchQueued(session);
              return;
            } catch (err) {
              this.options.log.debug({ sessionId: session.id, err: (err as Error).message }, 'proxy attach after fence failed');
            }
          }
        } else if (insp.state !== 'held' && insp.state !== 'unknown') {
          return; // owner already gone; next turn spawns/attaches lazily
        }
        await sleep(1_000);
      }
    })();
  }

  /** Session for an SSE attach: never spawns a child just to watch. */
  async sessionForSSE(id: string): Promise<Session | null> {
    const session = await this.find(id);
    if (!session) return null;
    if (session.running) return session;
    const insp = await inspectLeaseAsync(session.file);
    if (insp.state === 'held' && insp.lease && leaseKind(insp.lease) === 'tui') {
      session.externalOwner = 'tui';
      try {
        await this.ensureRunning(session.id); // cheap: proxy attach, no slot
      } catch (err) {
        this.options.log.debug({ sessionId: id, err: (err as Error).message }, 'proxy attach for SSE failed — tailing file');
      }
    } else {
      session.externalOwner = insp.state === 'held' && insp.lease ? leaseKind(insp.lease) : insp.state === 'unknown' ? 'tui' : 'none';
    }
    return session;
  }

  async delete(id: string, purge: boolean): Promise<boolean> {
    const session = await this.find(id);
    if (!session) return false;
    const file = session.file;
    const closed = session.waitClosed(5_000);
    session.stop('deleted');
    session.closeSinks();
    if (session.queueTimer) clearTimeout(session.queueTimer);
    this.sessions.delete(session.id);
    if (purge) {
      await closed; // never unlink under a still-writing child
      for (const f of [file, queueFilePath(this.options.sessionDir, file), `${file}.stats.json`]) {
        await fs.promises.unlink(f).catch(() => undefined);
      }
      const insp = await inspectLeaseAsync(file);
      if (insp.state === 'stale' || (insp.lease && leaseKind(insp.lease) === 'bridge' && insp.lease.bridgePid === process.pid)) {
        await fs.promises.unlink(leasePath(file)).catch(() => undefined);
      }
      this.files.delete(file);
    }
    this.invalidateIndex();
    return true;
  }

  /* ---------------- summaries (ONE builder) ---------------- */

  /** Lease ownership for a summary (only files that have a sidecar are read). */
  private async leaseFor(meta: SessionFileMeta | null, s: Session | undefined): Promise<LeaseInspection | null> {
    const file = meta?.file ?? s?.file;
    if (!file || (!meta?.hasLease && !s)) return null;
    return inspectLeaseAsync(file);
  }

  private summarize(meta: SessionFileMeta | null, s: Session | undefined, lease: LeaseInspection | null): SessionSummary {
    const now = Date.now();
    let leaseOwner: SessionOwner = 'none';
    let leasePid: number | null = null;
    if (lease?.state === 'unknown') leaseOwner = 'tui';
    else if (lease?.state === 'held' && lease.lease) {
      leaseOwner = leaseKind(lease.lease);
      leasePid = lease.lease.holder.pid;
    }
    const owner: SessionOwner = s?.running ? s.owner : leaseOwner;
    if (s && !s.running) s.externalOwner = leaseOwner;
    const mtime = meta?.lastActivityAt ?? 0;
    const lastActivityAt = Math.round(Math.max(mtime, s?.lastActivityAt ?? 0));
    const busy = s ? s.isBusy : false;
    return {
      id: s?.id ?? meta!.id,
      name: (s?.running ? s.name : meta?.name) ?? s?.name ?? 'pi session',
      running: owner !== 'none',
      busy,
      model: s?.model ?? meta?.model ?? null,
      messageCount: meta?.messageCount ?? s?.messageCount ?? 0,
      createdAt: meta?.createdAt ?? s?.createdAt ?? now,
      lastActivityAt,
      lastMessageAt: meta?.lastMessageAt ?? null,
      error: s?.error ?? null,
      phase: s?.phase ?? 'idle',
      owner,
      source: s?.source ?? 'pi',
      workdir: meta?.workdir ?? s?.workdir ?? null,
      active: busy || now - lastActivityAt < ACTIVE_WINDOW_MS,
      live: owner === 'tui',
      livePid: owner === 'tui' ? (s?.ownerLease?.holder.pid ?? leasePid) : null,
      writing: mtime > 0 && now - mtime < WRITING_WINDOW_MS,
      // CONTRACT §7: only sessions with an attached transport have activity.
      activity: s?.running ? s.activity() : null,
    };
  }

  private sortKey(meta: SessionFileMeta, s: Session | undefined): number {
    return meta.lastMessageAt ?? Math.max(meta.lastActivityAt, s?.lastActivityAt ?? 0);
  }

  /** Cursor-paginated session list: newest first, `before` = older than ts. */
  async listPage(limit: number, before?: number): Promise<{ sessions: SessionSummary[]; hasMore: boolean; total: number }> {
    const rows: { meta: SessionFileMeta; s: Session | undefined; key: number }[] = [];
    const seen = new Set<string>();
    for (const meta of (await this.getIndex()).values()) {
      const s = this.sessions.get(meta.id) ?? this.sessionByFile(meta.file);
      const id = s?.id ?? meta.id;
      if (seen.has(id)) continue;
      seen.add(id);
      rows.push({ meta, s, key: this.sortKey(meta, s) });
    }
    rows.sort((a, b) => b.key - a.key);
    const filtered = before ? rows.filter((r) => r.key < before) : rows;
    const page = filtered.slice(0, limit);
    const sessions = await Promise.all(page.map(async (r) => this.summarize(r.meta, r.s, await this.leaseFor(r.meta, r.s))));
    return { sessions, hasMore: filtered.length > limit, total: rows.length };
  }

  async list(): Promise<SessionSummary[]> {
    return (await this.listPage(MAX_LISTED)).sessions;
  }

  async summary(id: string): Promise<SessionSummary | null> {
    const loaded = this.sessions.get(id);
    const meta = loaded ? ((await this.getIndex()).get(loaded.id) ?? null) : await this.resolveMeta(id);
    const s = loaded ?? (meta ? this.sessionByFile(meta.file) : undefined);
    if (!s && !meta) return null;
    return this.summarize(meta, s, await this.leaseFor(meta, s));
  }

  async summaryOf(session: Session): Promise<SessionSummary> {
    const meta = (await this.getIndex()).get(session.id) ?? null;
    return this.summarize(meta, session, await this.leaseFor(meta, session));
  }

  /**
   * §12 `recent`: distinct session cwds inside the roots, most recent first —
   * straight from the session index (no extra disk scan).
   */
  async recentWorkdirs(limit = 20): Promise<RecentWorkdir[]> {
    const win = process.platform === 'win32';
    const groups = new Map<string, RecentWorkdir>();
    for (const meta of (await this.getIndex()).values()) {
      if (!meta.workdir || !path.isAbsolute(meta.workdir)) continue;
      const dir = path.resolve(meta.workdir);
      if (!this.workdirRoots.some((r) => isInside(dir, r.path) || isInside(dir, r.real))) continue;
      const k = win ? dir.toLowerCase() : dir;
      const used = Math.round(Math.max(meta.lastMessageAt ?? 0, meta.lastActivityAt));
      const g = groups.get(k);
      if (!g) groups.set(k, { path: dir, lastUsedAt: used, sessions: 1 });
      else {
        g.sessions++;
        if (used > g.lastUsedAt) {
          g.lastUsedAt = used;
          g.path = dir; // spelling of the most recent use
        }
      }
    }
    return [...groups.values()].sort((a, b) => b.lastUsedAt - a.lastUsedAt).slice(0, limit);
  }

  /** /api/status `liveInstances`: host TUIs holding leases. */
  async getLiveInstances(): Promise<LiveInstance[]> {
    const metas = [...(await this.getIndex()).values()].filter((m) => m.hasLease);
    const out: LiveInstance[] = [];
    await Promise.all(metas.map(async (meta) => {
      const insp = await inspectLeaseAsync(meta.file);
      if (insp.state !== 'held' || !insp.lease || leaseKind(insp.lease) !== 'tui') return;
      out.push({
        pid: insp.lease.holder.pid,
        cwd: meta.workdir,
        startedAt: insp.lease.holder.startedAtMs || null,
        args: insp.lease.ipc,
        sessionId: meta.id,
      });
    }));
    return out;
  }

  stopAll(): void {
    for (const s of this.sessions.values()) {
      if (s.queueTimer) clearTimeout(s.queueTimer);
      s.stop('shutdown');
    }
  }

  /**
   * Graceful shutdown: end every SSE stream (so the HTTP server can close),
   * stop children and wait for them to exit — their close handlers release
   * the bridge leases — and drop owner-proxy pipes (never the TUIs).
   */
  async shutdown(timeoutMs = 5_000): Promise<void> {
    this.shuttingDown = true;
    const sessions = [...this.sessions.values()];
    for (const s of sessions) {
      if (s.queueTimer) clearTimeout(s.queueTimer);
      s.closeSinks();
    }
    const waits = sessions.map((s) => s.waitClosed(timeoutMs));
    for (const s of sessions) s.stop('shutdown');
    await Promise.all(waits);
  }

  private shuttingDown = false;

  sinkCounts(): Record<string, number> {
    const out: Record<string, number> = {};
    for (const [id, s] of this.sessions) if (s.sinkCount()) out[id] = s.sinkCount();
    return out;
  }

  /* ---------------- rename / models ---------------- */

  async rename(id: string, name: string): Promise<SessionSummary | null> {
    const session = await this.ensureRunning(id);
    if (!session) return null;
    session.name = name;
    await session.request({ type: 'set_session_name', name });
    this.invalidateIndex();
    return this.summaryOf(session);
  }

  /**
   * CONTRACT-V2 §11: available models + the current one, normalized.
   * Child → RPC get_available_models (+ get_state); TUI owner v6 → op
   * get_available_models `{models, current}`; older owners → ModelTransportError.
   */
  async listModels(id: string): Promise<ModelListing> {
    const session = await this.ensureRunning(id);
    if (!session) throw new ModelNotFoundError('Session not found');
    return this.fetchModels(session);
  }

  /** models.json content, cached briefly (providers that pin an exact model set). */
  private modelsJsonCache: { at: number; pinned: Map<string, Set<string>> } | null = null;

  /**
   * Providers that declare an explicit `models` array in models.json pin their
   * list: pi still merges a stale, version-gated pi.dev catalog overlay on top
   * (and never prunes it), so for those providers we keep only the ids the user
   * actually configured. Providers without a models.json `models` array (e.g.
   * ones served purely from the live catalog) are left untouched.
   */
  private configuredModelSets(): Map<string, Set<string>> {
    const now = Date.now();
    if (this.modelsJsonCache && now - this.modelsJsonCache.at < 5_000) return this.modelsJsonCache.pinned;
    const pinned = new Map<string, Set<string>>();
    try {
      const file = path.resolve(this.options.sessionDir, '..', 'models.json');
      const raw = JSON.parse(fs.readFileSync(file, 'utf8')) as { providers?: Record<string, { models?: { id?: string }[] }> };
      for (const [id, prov] of Object.entries(raw.providers ?? {})) {
        if (Array.isArray(prov?.models) && prov.models.length) {
          pinned.set(id, new Set(prov.models.map((m) => m.id).filter((x): x is string => typeof x === 'string')));
        }
      }
    } catch { /* no models.json / unreadable → prune nothing */ }
    this.modelsJsonCache = { at: now, pinned };
    return pinned;
  }

  private pruneToConfiguredModels<T extends { provider: string; id: string }>(models: T[]): T[] {
    const pinned = this.configuredModelSets();
    if (pinned.size === 0) return models;
    return models.filter((m) => {
      const set = pinned.get(m.provider);
      return !set || set.has(m.id);
    });
  }

  private async fetchModels(session: Session): Promise<ModelListing> {
    if (session.isProxy && !session.ownerSupportsModels) throw new ModelTransportError(OWNER_TOO_OLD_MESSAGE);
    let data: { models?: unknown; current?: unknown };
    try {
      data = await session.request<{ models?: unknown; current?: unknown }>({ type: 'get_available_models' });
    } catch (err) {
      const msg = (err as Error).message;
      if (session.isProxy && /unknown op/i.test(msg)) throw new ModelTransportError(OWNER_TOO_OLD_MESSAGE);
      throw new ModelTransportError(`Could not list models: ${msg}`);
    }
    let models = normalizeModelList(data?.models ?? []);
    models = this.pruneToConfiguredModels(models);
    let current: ModelRef | null = null;
    if (session.isProxy) {
      current = modelRefOf(data?.current);
      if (current) session.noteModel(data.current, session.currentModel !== null);
    } else {
      try {
        const st = await session.request<AgentState>({ type: 'get_state' });
        current = modelRefOf(st.model);
        if (current) session.noteModel(st.model, session.currentModel !== null);
      } catch { /* list without current beats failing */ }
    }
    if (!current && session.currentModel) current = { provider: session.currentModel.provider, id: session.currentModel.id };
    return { models, current };
  }

  /**
   * CONTRACT-V2 §11: switch model (allowed while busy — pi applies it from the
   * next turn). Provider required unless the id is unambiguous. Broadcasts
   * `model_changed` (deduped) and returns `{provider, id, name}`.
   */
  async setModel(id: string, modelId: string, provider?: string): Promise<{ provider: string; id: string; name: string }> {
    const session = await this.ensureRunning(id);
    if (!session) throw new ModelNotFoundError('Session not found');
    let known: ModelEntry | null = null;
    if (!provider) {
      // Legacy {modelId}: needs the list to pick the provider (v5 owners can't list).
      const { models } = await this.fetchModels(session);
      const r = resolveModel(models, modelId);
      if (!r.ok) {
        if (r.reason === 'ambiguous') {
          throw new AmbiguousModelError(`Model id ${modelId} exists for several providers (${(r.candidates ?? []).map((m) => m.provider).join(', ')}) — send provider`);
        }
        throw new ModelNotFoundError(`Model not found: ${modelId}`);
      }
      known = r.model;
      provider = r.model.provider;
      modelId = r.model.id;
    }
    let data: unknown;
    try {
      data = await session.request({ type: 'set_model', provider, modelId });
    } catch (err) {
      const msg = (err as Error).message;
      if (/not found|unknown model|not available|no auth|no api key/i.test(msg)) throw new ModelNotFoundError(`Model not found: ${provider}/${modelId}`);
      throw new ModelTransportError(`Model switch failed: ${msg}`);
    }
    // Child → the pi Model; owner v6 → {selected}; owner v5 → {model: id}.
    const d = (data ?? {}) as { selected?: unknown };
    const reported = normalizeModel(d.selected) ?? normalizeModel(data);
    const fallback: ModelEntry = known ?? { provider, id: modelId, name: modelId };
    const entry = reported && reported.provider === provider && reported.id === modelId ? reported : fallback;
    const noted = session.noteModel(entry) ?? entry;
    return { provider: noted.provider, id: noted.id, name: noted.name };
  }

  /** §11: the thinking levels the app offers (pi's fixed set). */
  static readonly THINKING_LEVELS = ['off', 'minimal', 'low', 'medium', 'high', 'xhigh'] as const;

  /**
   * Set the reasoning/thinking level. Owner op is `set_thinking {level}`; the
   * RPC child uses `set_thinking_level {level}`. Returns the applied level.
   */
  async setThinkingLevel(id: string, level: string): Promise<{ level: string }> {
    if (!SessionManager.THINKING_LEVELS.includes(level as (typeof SessionManager.THINKING_LEVELS)[number])) {
      throw new ModelNotFoundError(`Invalid thinking level: ${level}`);
    }
    const session = await this.ensureRunning(id);
    if (!session) throw new ModelNotFoundError('Session not found');
    const type = session.isProxy ? 'set_thinking' : 'set_thinking_level';
    try {
      await session.request({ type, level });
    } catch (err) {
      const msg = (err as Error).message;
      if (session.isProxy && /unknown op/i.test(msg)) throw new ModelTransportError('Reload the host TUI to update the remote-pi extension');
      throw new ModelTransportError(`Thinking level change failed: ${msg}`);
    }
    return { level };
  }

  /**
   * Next model. Child → RPC cycle_model (respects scoped models); owner →
   * next entry of the available list (owners have no cycle op).
   * Returns the bare model id (legacy `{modelId}`) + the structured model.
   */
  async cycleModel(id: string): Promise<{ modelId: string | null; model: { provider: string; id: string; name: string } | null }> {
    const session = await this.ensureRunning(id);
    if (!session) throw new ModelNotFoundError('Session not found');
    if (session.isProxy) {
      const { models, current } = await this.fetchModels(session);
      if (!models.length) return { modelId: null, model: null };
      const idx = current ? models.findIndex((m) => m.provider === current.provider && m.id === current.id) : -1;
      const next = models[(idx + 1) % models.length]!;
      const m = await this.setModel(id, next.id, next.provider);
      return { modelId: m.id, model: m };
    }
    let data: { model?: unknown } | null;
    try {
      data = await session.request<{ model?: unknown } | null>({ type: 'cycle_model' });
    } catch (err) {
      throw new ModelTransportError(`Model cycle failed: ${(err as Error).message}`);
    }
    const noted = data?.model ? session.noteModel(data.model) : null;
    return noted ? { modelId: noted.id, model: { provider: noted.provider, id: noted.id, name: noted.name } } : { modelId: null, model: null };
  }

  /* ---------------- §16 background running bash ---------------- */

  /**
   * CONTRACT-V2 §16: detach the running bash (Ctrl+B). Never brings a transport
   * up — with none attached nothing can be running here (409).
   *  - TUI owner v8 → op `background_bash` → `{detached}` (`unsupported` → 502);
   *  - RPC child → RPC `prompt "/remote-background"` (pi runs extension commands
   *    immediately, even while streaming; no user row, no LLM call) → detached null.
   */
  async backgroundBash(id: string): Promise<BackgroundResult> {
    const session = await this.find(id);
    if (!session) return { status: 404, error: 'Session not found' };
    if (!session.running || session.runningToolNames().length === 0) {
      return { status: 409, error: 'No command is running', code: 'not_running' };
    }
    if (session.isProxy) {
      if (!session.ownerHas('background_bash')) return { status: 502, error: OWNER_NO_BACKGROUND_MESSAGE, code: 'background_unsupported' };
      let data: { detached?: unknown; unsupported?: unknown } | null;
      try {
        data = await session.request<{ detached?: unknown; unsupported?: unknown } | null>({ type: 'background_bash' }, BACKGROUND_RPC_TIMEOUT_MS);
      } catch (err) {
        const msg = (err as Error).message || String(err);
        if (/unknown op/i.test(msg)) return { status: 502, error: OWNER_NO_BACKGROUND_MESSAGE, code: 'background_unsupported' };
        return { status: 502, error: `Host TUI could not background the command: ${msg}` };
      }
      if (data?.unsupported === true) {
        return { status: 502, error: 'pi on the host cannot background a running command (patched pi core with signalBashDetach required)', code: 'background_unsupported' };
      }
      return { status: 200, detached: data?.detached === true };
    }
    try {
      await session.request({ type: 'prompt', message: REMOTE_BACKGROUND_COMMAND }, BACKGROUND_RPC_TIMEOUT_MS);
    } catch (err) {
      return { status: 502, error: `The agent could not background the command: ${(err as Error).message || String(err)}` };
    }
    return { status: 200, detached: null };
  }

  /** §16: the session's pi file (for the shell store), or null when unknown. */
  async sessionFileOf(id: string): Promise<string | null> {
    const session = await this.find(id);
    return session?.file ?? null;
  }

  /* ---------------- durable prompt queue ---------------- */

  /**
   * Enqueue a prompt (idempotent by clientMessageId). Lone UTF-16 surrogates
   * are stripped (Node's encoder crashed on them); valid pairs — emoji —
   * are preserved.
   */
  /** §17: write images to the system temp dir, returning their absolute paths. */
  private saveImageFiles(images: PromptImage[]): string[] {
    const extOf = (mime: string): string =>
      mime === 'image/png' ? 'png' : mime === 'image/webp' ? 'webp' : mime === 'image/gif' ? 'gif' : 'jpg';
    const out: string[] = [];
    for (const im of images) {
      try {
        const file = path.join(os.tmpdir(), `pi-remote-${crypto.randomUUID()}.${extOf(im.mimeType)}`);
        fs.writeFileSync(file, Buffer.from(im.data, 'base64'));
        out.push(file);
      } catch (err) {
        this.options.log.warn({ err: (err as Error).message }, 'image temp write failed');
      }
    }
    return out;
  }

  /** §17b: write one uploaded file to a temp path, keeping a sanitized form
   * of its original name so the agent and the model see a meaningful filename.
   * Returns the absolute temp path and the name used. */
  saveUploadedFile(bytes: Buffer, rawName: string): { path: string; name: string } {
    const safeName = Manager_safeUploadName(rawName);
    const file = path.join(os.tmpdir(), `pi-remote-upload-${crypto.randomUUID()}-${safeName}`);
    fs.writeFileSync(file, bytes);
    return { path: file, name: safeName };
  }

  /** In-flight chunked uploads: uploadId → open temp file + progress. */
  private readonly chunkUploads = new Map<string, { path: string; name: string; fd: number; next: number; count: number; size: number; lastAt: number }>();

  /**
   * §17b: append one chunk of a chunked upload. Chunks must arrive in order
   * (0..count-1). On the final chunk the temp file is closed and its
   * {path,name,size} returned; otherwise undefined. Reused uploadIds, gaps and
   * mismatched counts are rejected. Stale partial uploads are swept so a
   * dropped client cannot leak an open fd / temp file forever.
   */
  appendUploadChunk(uploadId: string, rawName: string, index: number, count: number, bytes: Buffer):
    { path: string; name: string; size: number } | undefined {
    this.sweepStaleChunkUploads();
    let up = this.chunkUploads.get(uploadId);
    if (!up) {
      if (index !== 0) throw new Error('First chunk missing (index !== 0)');
      const safeName = Manager_safeUploadName(rawName);
      const file = path.join(os.tmpdir(), `pi-remote-upload-${crypto.randomUUID()}-${safeName}`);
      const fd = fs.openSync(file, 'w');
      up = { path: file, name: safeName, fd, next: 0, count, size: 0, lastAt: Date.now() };
      this.chunkUploads.set(uploadId, up);
    }
    if (count !== up.count) throw new Error('Chunk count changed mid-upload');
    if (index !== up.next) throw new Error(`Out-of-order chunk (want ${up.next}, got ${index})`);
    fs.writeSync(up.fd, bytes);
    up.next += 1;
    up.size += bytes.length;
    up.lastAt = Date.now();
    if (up.next < up.count) return undefined;
    // Last chunk: finalize.
    fs.closeSync(up.fd);
    this.chunkUploads.delete(uploadId);
    return { path: up.path, name: up.name, size: up.size };
  }

  /** Drop chunked uploads idle for > 2 min (client vanished mid-upload). */
  private sweepStaleChunkUploads(): void {
    const cutoff = Date.now() - 120_000;
    for (const [id, up] of this.chunkUploads) {
      if (up.lastAt < cutoff) {
        try { fs.closeSync(up.fd); } catch { /* already closed */ }
        try { fs.unlinkSync(up.path); } catch { /* gone */ }
        this.chunkUploads.delete(id);
      }
    }
  }

  /** True only for a temp path this server produced via saveUploadedFile. */
  private isOwnedUpload(p: string): boolean {
    const resolved = path.resolve(p);
    const inTmp = isInside(resolved, os.tmpdir());
    return inTmp && path.basename(resolved).startsWith('pi-remote-upload-') && fs.existsSync(resolved);
  }

  enqueuePrompt(session: Session, rawMessage: string, clientMessageId?: string, images?: PromptImage[], filePaths?: string[]): QueueItem {
    let message = stripLoneSurrogates(rawMessage);
    if (clientMessageId) {
      const existing = session.queue.find((item) => item.clientMessageId === clientMessageId);
      if (existing) return existing;
    }
    if (session.queue.filter(isActive).length >= QUEUE_MAX_ACTIVE) throw new Error('Prompt queue is full');
    // §17: also write each image to a temp file and append its path to the
    // message, matching pi's clipboard-paste behavior — the model sees the
    // image inline AND the agent can read/process the file by path.
    if (images && images.length) {
      const paths = this.saveImageFiles(images);
      if (paths.length) {
        const list = paths.map((p) => `[image: ${p}]`).join('\n');
        message = message ? `${message}\n\n${list}` : list;
      }
    }
    // §17b: attached non-image files were already streamed to temp by
    // POST /files; append each path so the agent can read it by path. Only
    // paths this server actually wrote (our temp prefix) are honored — a
    // client cannot smuggle an arbitrary filesystem path into the prompt.
    if (filePaths && filePaths.length) {
      const safe = filePaths.filter((p) => this.isOwnedUpload(p));
      if (safe.length) {
        const list = safe.map((p) => `[file: ${p}]`).join('\n');
        message = message ? `${message}\n\n${list}` : list;
      }
    }
    const item: QueueItem = {
      id: newQueueId(),
      ...(clientMessageId ? { clientMessageId } : {}),
      message,
      status: 'queued',
      queuedAt: Date.now(),
      startedAt: null,
      completedAt: null,
      error: null,
      attempts: 0,
    };
    if (images && images.length) this.queueImages.set(item.id, images);
    session.queue.push(item);
    this.persistQueue(session);
    this.broadcastQueue(session);
    return item;
  }

  pendingItems(session: Session): PendingItemView[] {
    return pendingView(session.queue);
  }

  private broadcastQueue(session: Session): void {
    session.broadcast('queue_update', { items: pendingView(session.queue) });
  }

  /** Trigger queue delivery (after an enqueue). */
  dispatchQueuedNow(session: Session): void {
    this.dispatchQueued(session);
  }

  private scheduleDispatch(session: Session, delayMs: number): void {
    if (session.queueTimer) clearTimeout(session.queueTimer);
    session.queueTimer = setTimeout(() => {
      session.queueTimer = null;
      this.dispatchQueued(session);
    }, Math.max(50, delayMs));
    session.queueTimer.unref?.();
  }

  /** Dispatch the next ready queued prompt when the agent can take it. */
  private dispatchQueued(session: Session): void {
    if (session.dispatching || this.shuttingDown) return;
    const queued = session.queue.filter((i) => i.status === 'queued');
    if (!queued.length) return;
    const now = Date.now();
    const ready = queued.find((i) => (i.nextAttemptAt ?? 0) <= now);
    if (!ready) {
      this.scheduleDispatch(session, Math.min(...queued.map((i) => i.nextAttemptAt ?? now)) - now);
      return;
    }
    // A turn is running: deliver queued prompts as STEERING right away (the
    // host's Enter-while-streaming) — pi injects each after the current tool
    // call instead of the message waiting for the whole turn to end.
    if (session.busy && session.running && !session.promptPending) {
      this.steerQueued(session);
      return;
    }
    if (session.isBusy) return; // prompt in flight / starting — onIdle re-triggers
    if (session.queue.some((i) => i.status === 'running')) return; // one at a time
    if (session.running) {
      // Transport is up: mark running SYNCHRONOUSLY so the turn response can
      // report `dispatched: true` (no queued chip for an immediate send).
      if (!session.reservePrompt()) return;
      this.markRunning(session, ready);
      session.dispatching = true;
      void this.send(session, ready).finally(() => {
        session.dispatching = false;
      });
      return;
    }
    session.dispatching = true;
    void this.startAndDeliver(session, ready).finally(() => {
      session.dispatching = false;
    });
  }

  /**
   * Deliver every ready `queued` item, oldest first, as a steer into the
   * running turn. Each is marked `running` (its user-row echo reconciles the
   * chip; the turn's end settles it `done`). A failed steer leaves that item
   * `queued` (no attempt consumed) and stops the batch so order is kept.
   */
  private steerQueued(session: Session): void {
    session.dispatching = true;
    let failed = false;
    void (async () => {
      for (const item of session.queue) {
        if (item.status !== 'queued' || (item.nextAttemptAt ?? 0) > Date.now()) continue;
        if (!session.busy || !session.running) break; // turn ended — the idle path takes over
        this.markRunning(session, item);
        const ok = await this.send(session, item, { streamingBehavior: 'steer', steer: true });
        if (!ok) { failed = true; break; }
      }
    })().finally(() => {
      session.dispatching = false;
      if (!session.queue.some((i) => i.status === 'queued')) return;
      // Items queued meanwhile / a turn that ended mid-batch: go again now.
      // After a failed steer back off (never a tight retry loop).
      if (failed) this.scheduleDispatch(session, 5_000);
      else setImmediate(() => this.dispatchQueued(session));
    });
  }

  /** No transport yet: bring one up (proxy or child), then deliver. */
  private async startAndDeliver(session: Session, item: QueueItem): Promise<void> {
    let live: Session | null;
    try {
      live = await this.ensureRunning(session.id);
      if (!live) throw new Error('Session not found');
    } catch (err) {
      if (err instanceof BusyError) {
        this.scheduleDispatch(session, 5_000); // capacity is transient — no attempt consumed
        return;
      }
      item.attempts = (item.attempts ?? 0) + 1;
      this.failAttempt(session, item, err as Error);
      return;
    }
    if (item.status !== 'queued') return; // cancelled meanwhile
    if (!live.reservePrompt()) return; // became busy — onIdle retries
    this.markRunning(live, item);
    await this.send(live, item);
  }

  private markRunning(session: Session, item: QueueItem): void {
    item.status = 'running';
    item.startedAt = Date.now();
    item.attempts = (item.attempts ?? 0) + 1;
    item.error = null;
    delete item.nextAttemptAt;
    this.persistQueue(session);
    this.broadcastQueue(session);
    session.resetCrashBudget();
    session.expectEcho(item.message, item.clientMessageId, (ts, echoed) => {
      if (echoed) {
        // §15: pi emitted the user row — the item left pi's queue (no longer cancellable).
        item.echoedAt = Date.now();
        if (ts !== null) item.messageTimestamp = ts;
        const completed = this.completeIfInjected(item);
        this.persistQueue(session);
        if (item.steered || completed) this.broadcastQueue(session);
      }
    });
  }

  /**
   * Deliver a queue item's prompt to the active transport. `streamingBehavior`
   * (CONTRACT §6/§10) threads straight to the owner `prompt`/`steer`/`enqueue`
   * op and the RPC child's prompt op; omitted → the agent's busy-based default.
   * When `steer` is set, a delivery failure keeps the item `queued` without
   * consuming a retry attempt (§10) instead of the normal backoff/give-up.
   * Returns true when the prompt was accepted.
   */
  /**
   * A steered / follow-up item is finished once pi echoes it into the
   * conversation: it does not own a turn, so it must not stay `running` (and
   * show as pending in clients) until the agent's whole — possibly hours-long —
   * turn ends. Prompt items that started a turn still settle at idle.
   */
  private completeIfInjected(item: QueueItem): boolean {
    if (item.status !== 'running' || !item.echoedAt || !item.deliveredAs || item.deliveredAs === 'prompt') return false;
    item.status = 'done';
    item.completedAt = Date.now();
    return true;
  }

  private async send(
    session: Session,
    item: QueueItem,
    opts: { streamingBehavior?: 'steer' | 'followUp'; steer?: boolean } = {},
  ): Promise<boolean> {
    const images = this.queueImages.get(item.id);
    this.options.log.info({ sessionId: session.id, itemId: item.id, attempt: item.attempts, steer: opts.steer ?? false, images: images?.length ?? 0 }, 'dispatching queued prompt');
    try {
      const data = await session.request<Record<string, unknown> | null>({
        type: 'prompt',
        message: item.message,
        // pi's ImageContent requires a `type: "image"` tag; the wire shape is
        // just {data, mimeType}, so add it here before handing off to pi.
        ...(images && images.length
          ? { images: images.map((im) => ({ type: 'image' as const, data: im.data, mimeType: im.mimeType })) }
          : {}),
        ...(opts.streamingBehavior ? { streamingBehavior: opts.streamingBehavior } : {}),
      }, 30_000);
      // Images are single-use: once pi accepted the prompt, drop them so a
      // retry never re-sends and memory is freed.
      this.queueImages.delete(item.id);
      // §15: remember how pi took it. An explicit behavior is a steer/follow-up;
      // an owner `prompt` op without one reports whether it queued it (busy → followUp).
      let kind: DeliveredAs = opts.streamingBehavior ?? 'prompt';
      if (!opts.streamingBehavior && data && data.queued === true
          && (data.deliverAs === 'steer' || data.deliverAs === 'followUp')) {
        kind = data.deliverAs;
      }
      item.deliveredAs = kind;
      item.steered = kind !== 'prompt';
      item.deliveredAt = Date.now();
      // The echo can beat the acceptance reply (owner events are synchronous).
      if (this.completeIfInjected(item)) {
        this.persistQueue(session);
        this.broadcastQueue(session);
        return true;
      }
      if (item.steered && item.status === 'running') this.broadcastQueue(session);
      if (session.error?.startsWith('Queued message')) session.setError(null);
      // The run may already have ended before the acceptance reply arrived
      // (owner extensions emit events synchronously): settle it now.
      if (item.status === 'running' && !session.isBusy && session.lastIdleAt >= (item.startedAt ?? 0)) {
        item.status = 'done';
        item.completedAt = Date.now();
        this.persistQueue(session);
        this.broadcastQueue(session);
        setImmediate(() => this.dispatchQueued(session));
        return true;
      }
      this.persistQueue(session);
      return true;
    } catch (err) {
      session.releasePrompt();
      session.cancelEcho(item.message);
      if (opts.steer) {
        // §10: a failed steer leaves the item queued, untouched by the normal
        // retry/give-up ladder — undo markRunning's attempt bump so it is not
        // pushed toward QUEUE_MAX_ATTEMPTS, and clear any backoff so the normal
        // path can redeliver it as soon as the agent is idle.
        item.status = 'queued';
        item.startedAt = null;
        item.attempts = Math.max(0, (item.attempts ?? 1) - 1);
        item.error = (err as Error).message || String(err);
        delete item.nextAttemptAt;
        if (session.error?.startsWith('Queued message')) session.setError(null);
        this.persistQueue(session);
        this.broadcastQueue(session);
      } else {
        this.failAttempt(session, item, err as Error);
      }
      return false;
    }
  }

  /**
   * CONTRACT §10 — steer / send-now. Promote a `queued` durable item to
   * immediate delivery with a streaming behavior (default "steer"), bypassing
   * the busy gate. Brings up a transport if none; marks the item `running` via
   * the existing markRunning (so its user-row echo reconciles the chip by
   * clientMessageId exactly like a normal dispatch). Never reorders or
   * dispatches any OTHER queued item. Returns a disposition for the route.
   */
  async steerQueueItem(
    id: string,
    itemId: string,
    behavior: 'steer' | 'followUp' = 'steer',
  ): Promise<'not_found' | 'session_live' | 'dispatched' | 'failed'> {
    const found = await this.find(id);
    if (!found) return 'not_found';
    // Must currently be a `queued` item of THIS session (else 404).
    if (!found.queue.some((i) => i.id === itemId && i.status === 'queued')) return 'not_found';

    let session: Session;
    try {
      const live = await this.ensureRunning(id);
      if (!live) return 'not_found';
      session = live;
    } catch (err) {
      // Same ownership rule as send: another writer owns the file → 409.
      if (err instanceof SessionLiveError || err instanceof LeaseHeldError) return 'session_live';
      return 'failed'; // BusyError (capacity) / SpawnError / transport error → 502
    }

    // `dispatching` blocks the normal path from dispatching any OTHER queued
    // item while we steer. Wait for the slot (a §15 cancel's clear_queue +
    // re-queue, or another send, may hold it) instead of barging in.
    if (!await this.acquireDispatch(session, CANCEL_LOCK_WAIT_MS)) return 'failed';
    // Re-resolve after the awaits: the normal path may have claimed it meanwhile.
    // markRunning below flips it to `running` synchronously (no double-send).
    const item = session.queue.find((i) => i.id === itemId && i.status === 'queued');
    if (!item) {
      session.dispatching = false;
      return 'not_found';
    }
    try {
      // "Send now" = the host's Alt+Enter: interrupt the running turn (work so
      // far is kept), wait for it to settle, then deliver as a FRESH prompt.
      // Only if the abort does not settle in time fall back to steering, which
      // pi injects once the current tool finishes. `dispatching` (set above)
      // keeps the normal path from dispatching anything while we wait.
      let streamingBehavior: 'steer' | 'followUp' | undefined = behavior;
      if (behavior === 'steer' && session.isBusy) {
        await session.abort();
        const deadline = Date.now() + SEND_NOW_SETTLE_MS;
        while (session.isBusy && session.running && Date.now() < deadline) {
          await new Promise((r) => setTimeout(r, 50));
        }
        if (!session.isBusy && session.reservePrompt()) streamingBehavior = undefined;
      }
      if (item.status !== 'queued') return 'not_found'; // cancelled while interrupting
      this.markRunning(session, item);
      const ok = await this.send(session, item, { ...(streamingBehavior ? { streamingBehavior } : {}), steer: true });
      return ok ? 'dispatched' : 'failed';
    } finally {
      session.dispatching = false;
    }
  }

  /** Backoff (1 s … 30 s); after QUEUE_MAX_ATTEMPTS the item fails visibly. */
  private failAttempt(session: Session, item: QueueItem, err: Error): void {
    const attempts = item.attempts ?? 1;
    const msg = err.message || String(err);
    if (attempts >= QUEUE_MAX_ATTEMPTS) {
      item.status = 'failed';
      item.error = msg;
      item.completedAt = Date.now();
      this.queueImages.delete(item.id);
      this.options.log.error({ sessionId: session.id, itemId: item.id, err: msg }, 'queued prompt failed permanently');
      session.setError(`Queued message failed after ${attempts} attempts: ${msg}`);
    } else {
      item.status = 'queued';
      item.startedAt = null;
      item.error = msg;
      const delay = backoffMs(attempts);
      item.nextAttemptAt = Date.now() + delay;
      this.options.log.warn({ sessionId: session.id, itemId: item.id, attempts, delay, err: msg }, 'queue dispatch failed, backing off');
      this.scheduleDispatch(session, delay);
    }
    this.persistQueue(session);
    this.broadcastQueue(session);
  }

  private static readonly STUCK_RUNNING_MS = 10 * 60_000;

  /** Watchdog for `running` items whose completion signal never arrived. */
  recoverStuckRunning(session: Session): void {
    const now = Date.now();
    let changed = false;
    let needsEchoCheck = false;
    for (const item of session.queue) {
      if (item.status !== 'running') continue;
      if (this.completeIfInjected(item)) { changed = true; continue; }
      // A live echo can be missed (transport hiccup, attach race): the
      // persisted user row is authoritative. See reconcileEchoes().
      if (item.deliveredAt && !item.echoedAt && now - item.deliveredAt > 15_000) needsEchoCheck = true;
      const age = now - (item.startedAt ?? now);
      if (item.deliveredAt) {
        if (!session.isBusy && (now - item.deliveredAt > 180_000 || age > SessionManager.STUCK_RUNNING_MS)) {
          item.status = 'done';
          item.completedAt = now;
          changed = true;
        }
      } else if (age > 120_000 && !session.dispatching) {
        item.status = 'queued'; // the prompt RPC died without settling
        item.startedAt = null;
        changed = true;
      }
    }
    if (needsEchoCheck) void this.reconcileEchoes(session);
    if (changed) {
      if (!session.isBusy) session.releasePrompt();
      this.persistQueue(session);
      this.broadcastQueue(session);
      this.dispatchQueued(session);
    }
  }

  /**
   * Mark delivered-but-unechoed items as echoed when their user row is in the
   * session file: same text, timestamped at/after the item was queued, and
   * not already claimed by another item (oldest item claims the oldest row).
   */
  private async reconcileEchoes(session: Session): Promise<void> {
    let rows: ChatMessage[];
    try {
      rows = await this.history(session);
    } catch {
      return;
    }
    const claimed = new Set(session.queue.map((i) => i.messageTimestamp).filter((t): t is number => typeof t === 'number'));
    const waiting = session.queue
      .filter((i) => i.status === 'running' && i.deliveredAt && !i.echoedAt)
      .sort((a, b) => a.queuedAt - b.queuedAt);
    let changed = false;
    for (const item of waiting) {
      const text = item.message.trim();
      const row = rows.find((m) => m.role === 'user' && typeof m.timestamp === 'number'
        && m.timestamp >= item.queuedAt - 5_000 && !claimed.has(m.timestamp)
        && (m.text ?? '').trim() === text);
      if (!row || typeof row.timestamp !== 'number') continue;
      claimed.add(row.timestamp);
      item.echoedAt = Date.now();
      item.messageTimestamp = row.timestamp;
      session.cancelEcho(item.message, item.clientMessageId);
      this.completeIfInjected(item);
      this.options.log.info({ sessionId: session.id, itemId: item.id }, 'queue item echo recovered from the session file');
      changed = true;
    }
    if (changed) {
      this.persistQueue(session);
      this.broadcastQueue(session);
    }
  }

  private completeRunning(session: Session): void {
    let changed = false;
    for (const item of session.queue) {
      if (item.status === 'running' && item.deliveredAt) {
        item.status = 'done';
        item.completedAt = Date.now();
        changed = true;
      }
    }
    if (changed) {
      this.persistQueue(session);
      this.broadcastQueue(session);
    }
  }

  /** Wire queue hooks and restore the persisted queue (exactly once per Session). */
  private wireQueue(session: Session): void {
    if (session.queueWired) return;
    session.queueWired = true;
    this.restoreQueue(session);
    session.onIdle = () => {
      this.completeRunning(session);
      this.dispatchQueued(session);
    };
    session.onBusy = () => {
      if (session.queue.some((i) => i.status === 'queued')) this.dispatchQueued(session);
    };
    session.onExit = () => {
      this.lastBridgeExit.set(path.resolve(session.file), Date.now());
      let changed = false;
      for (const item of session.queue) {
        if (item.status !== 'running') continue;
        if (item.deliveredAt) {
          item.status = 'done'; // accepted by the agent — never re-send
          item.completedAt = Date.now();
        } else {
          item.status = 'queued';
          item.startedAt = null;
        }
        changed = true;
      }
      if (changed) {
        this.persistQueue(session);
        this.broadcastQueue(session);
      }
      if (session.queue.some((i) => i.status === 'queued')) this.scheduleDispatch(session, 2_000);
    };
    if (session.queue.some((i) => i.status === 'queued')) this.scheduleDispatch(session, 500);
  }

  private persistQueue(session: Session): void {
    session.queue = pruneQueue(session.queue);
    const file = queueFilePath(this.options.sessionDir, session.file);
    try {
      if (session.queue.length === 0) {
        try { fs.unlinkSync(file); } catch { /* none */ }
        return;
      }
      fs.mkdirSync(path.dirname(file), { recursive: true });
      writeAtomic(file, JSON.stringify(session.queue));
    } catch (err) {
      this.options.log.warn({ err: (err as Error).message }, 'queue persist failed');
    }
  }

  private restoreQueue(session: Session): void {
    const file = queueFilePath(this.options.sessionDir, session.file);
    let raw: unknown;
    try {
      raw = JSON.parse(fs.readFileSync(file, 'utf8'));
    } catch {
      return; // absent or corrupt
    }
    const before = Array.isArray(raw) ? raw.length : 0;
    session.queue = restoreItems(raw);
    if (session.queue.length !== before
        || (raw as QueueItem[]).some((i) => i?.status === 'running')) {
      this.persistQueue(session);
    }
  }

  /** CONTRACT §2: pending (queued/running) items only. Null = unknown session. */
  async getQueueItems(id: string): Promise<PendingItemView[] | null> {
    const session = await this.find(id);
    return session ? pendingView(session.queue) : null;
  }

  /**
   * CONTRACT-V2 §15 — cancel a pending item by id. A `queued` item is simply
   * removed (unchanged behaviour). A `running` item that pi still holds in its
   * steering / follow-up queue is pulled back out (see cancelSteered).
   */
  async cancelQueueItem(id: string, itemId: string): Promise<CancelResult> {
    const session = await this.find(id);
    if (!session) return { result: 'not_found' };
    return this.cancelItem(session, (i) => i.id === itemId);
  }

  /** §15 — the same, addressed by clientMessageId (a send whose POST response was lost). */
  async cancelQueueItemByClientId(id: string, clientMessageId: string): Promise<CancelResult> {
    const session = await this.find(id);
    if (!session) return { result: 'not_found' };
    return this.cancelItem(session, (i) => i.clientMessageId === clientMessageId);
  }

  private removeQueued(session: Session, item: QueueItem): CancelResult {
    const idx = session.queue.indexOf(item);
    if (idx >= 0) session.queue.splice(idx, 1);
    this.queueImages.delete(item.id);
    this.persistQueue(session);
    this.broadcastQueue(session);
    return { result: 'cancelled' };
  }

  private async cancelItem(session: Session, match: (i: QueueItem) => boolean): Promise<CancelResult> {
    const item = session.queue.find(match);
    if (!item) return { result: 'not_found' };
    switch (item.status) {
      case 'queued': return this.removeQueued(session, item);
      case 'cancelled': return { result: 'cancelled' }; // idempotent repeat
      case 'done': return { result: 'already_delivered' };
      case 'failed': return { result: 'not_found' };
      default: break;
    }
    // running: never cancellable once it started a turn or was echoed.
    if (item.deliveredAt && (!item.steered || item.echoedAt)) return { result: 'already_delivered' };

    // Serialize with the server's own dispatching (steerQueued / a send in
    // flight) so nothing is sent to pi between clear_queue and the re-queue.
    if (!await this.acquireDispatch(session, CANCEL_LOCK_WAIT_MS)) {
      return { result: 'busy', error: 'Another delivery to the agent is in progress — retry' };
    }
    try {
      // The slot holder may have settled it meanwhile (failed steer → queued, …).
      const status = item.status as QueueItem['status'];
      if (status === 'queued') return this.removeQueued(session, item);
      if (status === 'cancelled') return { result: 'cancelled' };
      if (status === 'done') return { result: 'already_delivered' };
      if (status !== 'running') return { result: 'not_found' };
      if (!isSteeredPending(item)) return { result: 'already_delivered' };
      return await this.cancelSteered(session, item);
    } finally {
      session.dispatching = false;
      if (session.queue.some((i) => i.status === 'queued')) setImmediate(() => this.dispatchQueued(session));
    }
  }

  private async acquireDispatch(session: Session, timeoutMs: number): Promise<boolean> {
    const deadline = Date.now() + timeoutMs;
    while (session.dispatching) {
      if (Date.now() >= deadline) return false;
      await new Promise((r) => setTimeout(r, 25));
    }
    session.dispatching = true;
    return true;
  }

  /**
   * §15: pi can only clear its WHOLE queue. clear_queue → drop the first
   * occurrence of this item's text → re-queue everything else (incl. messages
   * typed in the host terminal) in the original order with the original kind.
   * Caller holds the dispatch slot.
   */
  private async cancelSteered(session: Session, item: QueueItem): Promise<CancelResult> {
    if (!session.running) return { result: 'already_delivered' };
    if (session.isProxy && !session.ownerHas('clear_queue')) {
      return {
        result: 'unsupported',
        error: 'The host TUI cannot cancel a steered message (Remote Pi owner extension older than v7 — run /reload in the TUI)',
      };
    }
    const gone = (): boolean => !!item.echoedAt || item.status !== 'running';
    if (session.hasChild) {
      // pi's mirror lists lag the agent queue between a drain and its
      // message_start: wait for a point where they are exact.
      const deadline = Date.now() + CANCEL_SAFE_WAIT_MS;
      while (!session.queueClearSafe) {
        if (gone() || !session.running) return { result: 'already_delivered' };
        if (Date.now() >= deadline) return { result: 'busy', error: 'The agent is between turns — retry in a moment' };
        await new Promise((r) => setTimeout(r, 50));
      }
    }
    if (gone()) return { result: 'already_delivered' };

    let cleared: { steering?: unknown; followUp?: unknown } | null;
    try {
      cleared = await session.request<{ steering?: unknown; followUp?: unknown } | null>({ type: 'clear_queue' }, CANCEL_RPC_TIMEOUT_MS);
    } catch (err) {
      const msg = (err as Error).message || String(err);
      if (/unknown (op|command)/i.test(msg)) {
        return { result: 'unsupported', error: `The agent does not support clear_queue: ${msg}` };
      }
      this.options.log.error({ sessionId: session.id, itemId: item.id, err: msg }, 'clear_queue failed — pi queue state unknown');
      return { result: 'failed', error: `clear_queue failed: ${msg}` };
    }
    const strings = (v: unknown): string[] => (Array.isArray(v) ? v.filter((x): x is string => typeof x === 'string') : []);
    const steering = strings(cleared?.steering);
    const followUp = strings(cleared?.followUp);

    // Echoed during the round trip → pi delivered it; an identical text still
    // in the lists belongs to someone else (e.g. typed in the terminal). Remove nothing.
    let removed = false;
    if (!gone()) {
      const lists: string[][] = item.deliveredAs === 'followUp' ? [followUp, steering] : [steering, followUp];
      outer: for (const exact of [true, false]) {
        for (const list of lists) {
          const idx = list.findIndex((t) => (exact ? t === item.message : t.trim() === item.message.trim()));
          if (idx >= 0) {
            list.splice(idx, 1);
            removed = true;
            break outer;
          }
        }
      }
    }

    // Re-queue the rest, original order and kind. The owner maps prompt+steer →
    // op `steer`, prompt+followUp → op `enqueue` (Session.toOwnerOp).
    const lost: string[] = [];
    const batches: [string[], 'steer' | 'followUp'][] = [[steering, 'steer'], [followUp, 'followUp']];
    for (const [texts, streamingBehavior] of batches) {
      for (const message of texts) {
        try {
          await session.request({ type: 'prompt', message, streamingBehavior }, CANCEL_RPC_TIMEOUT_MS);
        } catch (err) {
          lost.push(message);
          this.options.log.error({ sessionId: session.id, err: (err as Error).message, streamingBehavior, chars: message.length }, 're-queue after clear_queue failed');
        }
      }
    }
    if (lost.length) session.setError(`${lost.length} queued message(s) could not be restored after a cancel`);
    this.options.log.info({ sessionId: session.id, itemId: item.id, removed, requeued: steering.length + followUp.length - lost.length }, 'steered item cancel');

    if (!removed) return { result: 'already_delivered' };
    item.status = 'cancelled';
    item.completedAt = Date.now();
    item.steered = false;
    this.queueImages.delete(item.id);
    session.cancelEcho(item.message, item.clientMessageId);
    this.persistQueue(session);
    this.broadcastQueue(session);
    return { result: 'cancelled' };
  }

  /* ---------------- history ---------------- */

  /**
   * Full history parsed from the session JSONL via the incremental cache
   * (only appended bytes are parsed after the first read). No temp pi
   * processes: an empty/unwritten file of a running child falls back to
   * get_messages on THAT child, otherwise it is simply empty.
   */
  async history(session: Session): Promise<ChatMessage[]> {
    let messages: ChatMessage[] = [];
    try {
      messages = await this.files.messages(session.file);
    } catch { /* not written yet */ }
    if (messages.length === 0 && session.hasChild) {
      try {
        const data = await session.request<{ messages?: AgentMessage[] }>({ type: 'get_messages' }, 15_000);
        // §13: same file-order key assignment as the JSONL mapping.
        const counter = new KeyCounter();
        messages = (data.messages ?? []).flatMap((raw) => {
          const key = counter.assign(raw);
          const m = mapAgentMessage(raw);
          if (!m) return [];
          if (key) m.key = key;
          return [m];
        });
      } catch { /* agent busy/booting — empty */ }
    }
    return this.decorateEchoes(session, messages);
  }

  /** CONTRACT §3: attach clientMessageId to user rows mapped to delivered queue items. */
  private decorateEchoes(session: Session, messages: ChatMessage[]): ChatMessage[] {
    const byTs = new Map<number, string>();
    for (const item of session.queue) {
      if (item.clientMessageId && typeof item.messageTimestamp === 'number') byTs.set(item.messageTimestamp, item.clientMessageId);
    }
    if (!byTs.size) return messages;
    return messages.map((m) => {
      const cmid = m.role === 'user' && m.timestamp !== null ? byTs.get(m.timestamp) : undefined;
      return cmid ? { ...m, clientMessageId: cmid } : m;
    });
  }

  /**
   * Working flag for /messages: lease/transport state when attached; for
   * unowned files a display heuristic (fresh file whose last row is a user
   * prompt).
   */
  async working(s: Session, messages?: ChatMessage[]): Promise<boolean> {
    if (s.running) return s.isBusy;
    try {
      const stat = await fs.promises.stat(s.file);
      if (Date.now() - stat.mtimeMs > 120_000) return false;
      const rows = messages ?? await this.history(s);
      const last = rows[rows.length - 1];
      return !!last && last.role === 'user';
    } catch {
      return false;
    }
  }

  /** Entry id of the last user message (default fork point). */
  async lastUserEntryId(id: string): Promise<string | null> {
    const s = await this.find(id);
    if (!s) return null;
    const rows = await this.history(s);
    for (let i = rows.length - 1; i >= 0; i--) {
      const m = rows[i]!;
      if (m.role === 'user' && !m.system && m.id) return m.id;
    }
    return null;
  }

  /**
   * §17: the bytes of the `index`-th image block in the entry `entryId`, read
   * lazily from the session JSONL (images are never held in the ChatMessage
   * list). Returns null if the entry/image is not found.
   */
  async readImage(id: string, entryId: string, index: number): Promise<{ data: Buffer; mimeType: string } | null> {
    const s = await this.find(id);
    if (!s) return null;
    // Stream line-by-line: session files can be hundreds of MB (image-heavy
    // sessions), which exceeds Node's max string length — readFileSync('utf8')
    // on such a file throws, so never load it whole.
    let found: { data: Buffer; mimeType: string } | null = null;
    try {
      const rl = readline.createInterface({ input: fs.createReadStream(s.file, 'utf8'), crlfDelay: Infinity });
      for await (const line of rl) {
        if (!line || line.indexOf(entryId) === -1) continue;
        let e: { id?: string; message?: { content?: unknown } };
        try { e = JSON.parse(line); } catch { continue; }
        if (e.id !== entryId) continue;
        const content = e.message?.content;
        if (Array.isArray(content)) {
          let i = 0;
          for (const b of content) {
            if (b && typeof b === 'object' && (b as { type?: string }).type === 'image') {
              const blk = b as { data?: unknown; mimeType?: unknown };
              if (typeof blk.data !== 'string' || !blk.data) continue;
              if (i === index) {
                found = { data: Buffer.from(blk.data, 'base64'), mimeType: typeof blk.mimeType === 'string' ? blk.mimeType : 'image/jpeg' };
                break;
              }
              i++;
            }
          }
        }
        break; // the entry id is unique: stop at the first matching line
      }
      rl.close();
    } catch {
      return null;
    }
    return found;
  }

  /* ---------------- rewind ---------------- */

  /**
   * CONTRACT §18 — rewind in place. pi `fork` at a user entry truncates to a
   * NEW session file holding only the branch BEFORE that message (and drops
   * its text into the editor). The transcript pipeline is linear (file order,
   * no branch tree), so a branched leaf in the same file would still render
   * every entry; a fresh truncated file renders exactly the rewound history.
   *
   * To keep it the SAME session for the app, the live session's own process
   * forks (switching itself to the new file), then the Session KEEPS its
   * app-facing id and only adopts the new file + pi id, reseeds §13 keys, and
   * starts a new stream epoch so clients reload the truncated transcript. The
   * forked-from user text is returned for the composer.
   */
  async rewind(id: string, entryId: string): Promise<{ text: string; cancelled: boolean } | null> {
    const s = await this.find(id);
    if (!s) return null;
    if (s.isBusy) throw new SpawnError('Agent is busy — rewind when the current turn finishes');
    const appId = s.id;
    const srcFile = s.file;
    const srcName = s.name;
    const srcWorkdir = s.workdir;
    if (!this.ensureAgentSlot()) throw new BusyError(this.options.maxAgents);
    // Fork in a dedicated child that only READS the source file (never takes
    // the source lease, never touches a host TUI owner). pi `fork` switches
    // THAT child to a new truncated file holding only the branch before the
    // message. We then retire the old transport and adopt the fork as the SAME
    // app session (keeping its id), so the linear transcript pipeline renders
    // exactly the rewound history.
    const child = new Session(
      `${this.nextId()}`, srcName, srcFile, this.options.bin, srcWorkdir,
      this.options.sessionDir, this.options.extraArgs, this.options.log.child({ rewind: true }), 'app',
    );
    child.keySource = (file) => this.files.keySnapshot(file);
    let newFile: string;
    let newPiId: string;
    let forkedText = '';
    try {
      await child.start({ noLease: true, passName: false });
      this.throwIfDead(child);
      const data = await child.request<{ text?: string; cancelled?: boolean }>({ type: 'fork', entryId }, 30_000);
      if (data.cancelled) throw new SpawnError('Rewind cancelled by an extension');
      const st = await child.request<AgentState>({ type: 'get_state' }, 15_000);
      if (!st.sessionFile || !st.sessionId || path.resolve(st.sessionFile) === path.resolve(srcFile)) {
        throw new SpawnError('pi did not switch to the rewound session file');
      }
      newFile = st.sessionFile;
      newPiId = st.sessionId;
      forkedText = data.text ?? '';
    } catch (err) {
      child.stop('rewind failed');
      throw err;
    }
    // Retire the old session transport; adopt the fork child under the SAME
    // app-facing id so the client stays put.
    for (const item of s.queue) this.queueImages.delete(item.id);
    s.queue = [];
    this.persistQueue(s);
    this.sessions.delete(appId);
    s.stop('rewound');
    child.id = appId;
    child.adoptForkedFile(newPiId, newFile);
    child.name = srcName;
    this.register(child);
    this.invalidateIndex();
    this.broadcastQueue(child);
    return { text: forkedText, cancelled: false };
  }

  /* ---------------- maintenance ---------------- */

  private sweep(): void {
    const now = Date.now();
    for (const [key, s] of [...this.sessions]) {
      const hasActive = s.queue.some(isActive);
      // H1: never idle-stop proxies or sessions somebody is watching.
      if (s.hasChild && !s.isBusy && !hasActive && s.sinkCount() === 0
          && now - s.lastActivityAt > this.options.idleKillMs) {
        this.options.log.info({ sessionId: s.id }, 'idle timeout, stopping agent');
        s.stop('idle');
      }
      if (s.queue.some((i) => i.status === 'running')) this.recoverStuckRunning(s);
      if (s.queue.some((i) => i.status === 'queued') && !s.dispatching && !s.queueTimer) this.dispatchQueued(s);
      // Unload dormant registry entries (memory), keeping anything with state.
      if (!s.running && !hasActive && s.sinkCount() === 0 && !s.restarting && !s.queueTimer
          && !s.dispatching && now - s.lastActivityAt > UNLOAD_AFTER_MS) {
        this.sessions.delete(key);
      }
    }
    for (const [k, v] of this.idempotency) if (now - v.at > CREATE_IDEMPOTENCY_MS) this.idempotency.delete(k);
    for (const [k, t] of this.lastBridgeExit) if (now - t > 10 * 60_000) this.lastBridgeExit.delete(k);
    this.wakeDiskQueues();
  }

  /** Post-restart: sessions not loaded yet may still have durable queued prompts. */
  private wakeDiskQueues(): void {
    const queueDir = path.join(this.options.sessionDir, '.queue');
    let names: string[];
    try {
      names = fs.readdirSync(queueDir).filter((f) => f.endsWith('.json'));
    } catch {
      return;
    }
    if (!names.length) return;
    const wanted = new Set(names.map((f) => path.join(queueDir, f)));
    for (const meta of this.peekIndex().values()) {
      const qf = queueFilePath(this.options.sessionDir, meta.file);
      if (!wanted.has(qf) || this.sessions.has(meta.id)) continue;
      try {
        const items = restoreItems(JSON.parse(fs.readFileSync(qf, 'utf8')));
        if (items.some((i) => i.status === 'queued')) this.sessionFor(meta); // wireQueue schedules dispatch
      } catch { /* corrupt queue file */ }
    }
  }
}

/** Re-export for routes that attach SSE sinks. */
export type { EventSink };
