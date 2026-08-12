import { describe, expect, it } from 'vitest';
import {
  BrowserRunLimiter,
  buildBrowserConcurrencyFailure,
  resolveAdaptiveBrowserRunLimit,
  isBrowserConcurrencyBypassed,
  resolveBrowserRunLimit,
} from './browser-run-limit.js';

describe('browser run limit', () => {
  it('chooses conservative limits after reserving room for other services', () => {
    expect(resolveBrowserRunLimit({}, 4 * 1024 ** 3)).toBe(4);
    expect(resolveBrowserRunLimit({}, 8 * 1024 ** 3)).toBe(8);
    expect(resolveBrowserRunLimit({}, 16 * 1024 ** 3)).toBe(12);
    expect(resolveBrowserRunLimit({}, 32 * 1024 ** 3)).toBe(16);
  });

  it('uses a valid explicit override and ignores invalid values', () => {
    expect(resolveBrowserRunLimit({ OPENCLI_MAX_BROWSER_RUNS: '5' }, 4 * 1024 ** 3)).toBe(5);
    expect(resolveBrowserRunLimit({ OPENCLI_MAX_BROWSER_RUNS: 'zero' }, 4 * 1024 ** 3)).toBe(4);
  });

  it('limits distinct logical runs and releases their slots', () => {
    const limiter = new BrowserRunLimiter(1);
    expect(limiter.acquire({ runId: 'a', contextId: 'default', command: 'chatgpt ask', startedAt: 1, lastSeenAt: 1 }, 1)).toEqual({ granted: true });
    expect(limiter.acquire({ runId: 'a', contextId: 'default', command: 'chatgpt ask', startedAt: 1, lastSeenAt: 1 }, 2)).toEqual({ granted: true });
    expect(limiter.acquire({ runId: 'b', contextId: 'default', command: 'gemini ask', startedAt: 2, lastSeenAt: 2 }, 2)).toEqual({ granted: false, active: 1, limit: 1 });
    limiter.release('a');
    expect(limiter.acquire({ runId: 'b', contextId: 'default', command: 'gemini ask', startedAt: 2, lastSeenAt: 2 }, 2)).toEqual({ granted: true });
  });

  it('reclaims slots that stop heartbeating after the TTL', () => {
    const limiter = new BrowserRunLimiter(1, 10);
    limiter.acquire({ runId: 'a', contextId: 'default', command: 'stuck', startedAt: 0, lastSeenAt: 0 }, 0);
    expect(limiter.acquire({ runId: 'b', contextId: 'default', command: 'next', startedAt: 11, lastSeenAt: 11 }, 11)).toEqual({ granted: true });
  });

  it('adapts the effective limit to current memory headroom without killing active runs', () => {
    expect(resolveAdaptiveBrowserRunLimit(4, 0, 4 * 1024 ** 3)).toBe(4);
    expect(resolveAdaptiveBrowserRunLimit(8, 0, 8 * 1024 ** 3)).toBe(8);
    expect(resolveAdaptiveBrowserRunLimit(8, 2, 1 * 1024 ** 3)).toBe(2);
    expect(resolveAdaptiveBrowserRunLimit(8, 2, 0.5 * 1024 ** 3)).toBe(2);
  });

  it('requires an explicit bypass value', () => {
    expect(isBrowserConcurrencyBypassed({ OPENCLI_BYPASS_BROWSER_CONCURRENCY: '1' })).toBe(true);
    expect(isBrowserConcurrencyBypassed({ OPENCLI_BYPASS_BROWSER_CONCURRENCY: 'true' })).toBe(false);
  });

  it('returns an actionable bypass warning', () => {
    expect(buildBrowserConcurrencyFailure(2, 2)).toMatchObject({
      errorCode: 'browser_concurrency_limit',
      status: 429,
      errorHint: expect.stringContaining('OPENCLI_BYPASS_BROWSER_CONCURRENCY=1'),
    });
  });
});
