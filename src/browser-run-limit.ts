import * as os from 'node:os';
import { execFileSync } from 'node:child_process';
import * as fs from 'node:fs';

export const BROWSER_CONCURRENCY_LIMIT_CODE = 'browser_concurrency_limit';

export interface BrowserRunHolder {
  runId: string;
  contextId: string;
  command: string;
  startedAt: number;
  lastSeenAt: number;
}

/** A crashed CLI stops heartbeating; reclaim its slot after this quiet period. */
export const BROWSER_RUN_TTL_MS = 10 * 60 * 1000;
const MEMORY_RESERVE_BYTES = 1.25 * 1024 ** 3;
/** Conservative working-set estimate for one browser run. */
const MEMORY_PER_BROWSER_RUN_BYTES = 512 * 1024 ** 2;

export function resolveBrowserRunLimit(
  env: NodeJS.ProcessEnv = process.env,
  totalMemoryBytes: number = os.totalmem(),
): number {
  const configured = env.OPENCLI_MAX_BROWSER_RUNS;
  if (configured !== undefined && configured !== '') {
    const value = Number(configured);
    if (Number.isInteger(value) && value > 0) return value;
  }

  const gib = totalMemoryBytes / 1024 ** 3;
  // Keep roughly 1 GiB for the host service and leave headroom for the OS;
  // browser runs are bursty, so these are practical throughput limits rather
  // than a theoretical fit calculation.
  if (gib <= 4) return 4;
  if (gib <= 8) return 8;
  if (gib <= 16) return 12;
  return 16;
}

export function getAvailableMemoryBytes(platform: NodeJS.Platform = process.platform): number {
  try {
    if (platform === 'linux') {
      const meminfo = fs.readFileSync('/proc/meminfo', 'utf8');
      const match = /^MemAvailable:\\s+(\\d+)\\s+kB$/m.exec(meminfo);
      if (match) return Number(match[1]) * 1024;
    }
    if (platform === 'darwin') {
      const output = execFileSync('vm_stat', [], { encoding: 'utf8', timeout: 500 }) as string;
      const pageSize = Number(/^Mach Virtual Memory Statistics: \(page size of (\d+) bytes\)/m.exec(output)?.[1] ?? 4096);
      const pages = (name: string): number => {
        const match = new RegExp(`^Pages ${name}:\\s+(\\d+)\\.?$`, 'm').exec(output);
        return match ? Number(match[1]) : 0;
      };
      return (pages('free') + pages('inactive') + pages('speculative') + pages('purgeable')) * pageSize;
    }
  } catch {
    // Fall through to Node's portable approximation.
  }
  return os.freemem();
}

export function resolveAdaptiveBrowserRunLimit(
  baseLimit: number,
  active: number,
  availableMemoryBytes: number = getAvailableMemoryBytes(),
): number {
  const headroom = availableMemoryBytes - MEMORY_RESERVE_BYTES;
  if (headroom <= 0) return active;
  // The cap is intentionally higher than the old static tiers. Current
  // headroom, not the tier alone, decides how many new runs are admissible.
  const memoryCapacity = Math.floor(headroom / MEMORY_PER_BROWSER_RUN_BYTES);
  return Math.max(active, Math.min(baseLimit, memoryCapacity));
}

export function isBrowserConcurrencyBypassed(env: NodeJS.ProcessEnv = process.env): boolean {
  return env.OPENCLI_BYPASS_BROWSER_CONCURRENCY === '1';
}

export class BrowserRunLimiter {
  private readonly holders = new Map<string, BrowserRunHolder>();

  constructor(
    private readonly limit: number,
    private readonly ttlMs: number = BROWSER_RUN_TTL_MS,
    private readonly availableMemory: () => number = getAvailableMemoryBytes,
  ) {}

  acquire(holder: BrowserRunHolder, now: number = Date.now()): { granted: true } | { granted: false; active: number; limit: number } {
    this.prune(now);
    const existing = this.holders.get(holder.runId);
    if (existing) {
      existing.lastSeenAt = now;
      return { granted: true };
    }
    const effectiveLimit = resolveAdaptiveBrowserRunLimit(this.limit, this.holders.size, this.availableMemory());
    if (this.holders.size >= effectiveLimit) {
      return { granted: false, active: this.holders.size, limit: effectiveLimit };
    }
    this.holders.set(holder.runId, { ...holder, lastSeenAt: now });
    return { granted: true };
  }

  heartbeat(runId: string, now: number = Date.now()): void {
    const holder = this.holders.get(runId);
    if (holder) holder.lastSeenAt = now;
  }

  release(runId: string): void {
    this.holders.delete(runId);
  }

  list(now: number = Date.now()): BrowserRunHolder[] {
    this.prune(now);
    return [...this.holders.values()];
  }

  get active(): number {
    this.prune(Date.now());
    return this.holders.size;
  }

  get max(): number {
    return resolveAdaptiveBrowserRunLimit(this.limit, this.active, this.availableMemory());
  }

  private prune(now: number): void {
    for (const [runId, holder] of this.holders) {
      if (now - holder.lastSeenAt > this.ttlMs) this.holders.delete(runId);
    }
  }
}

export function buildBrowserConcurrencyFailure(active: number, limit: number): {
  message: string;
  errorCode: string;
  errorHint: string;
  status: number;
} {
  return {
    message: `Browser concurrency limit reached (${active}/${limit} active runs).`,
    errorCode: BROWSER_CONCURRENCY_LIMIT_CODE,
    errorHint: 'Wait for an active browser command to finish. To bypass this limit for this process, set OPENCLI_BYPASS_BROWSER_CONCURRENCY=1; this may increase Chrome memory usage substantially.',
    status: 429,
  };
}
