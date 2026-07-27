import { spawn } from 'node:child_process';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import type { IPage } from '../types.js';

export interface BrowserRecordOptions {
  durationSeconds?: number;
  fps?: number;
  quality?: number;
  ffmpegPath?: string;
}

export interface BrowserRecordResult {
  path: string;
  durationSeconds: number;
  fps: number;
  frames: number;
  bytes: number;
}

export function parsePositiveNumber(raw: unknown, name: string, limits: { min: number; max: number }): number {
  const value = typeof raw === 'number' ? raw : Number(raw);
  if (!Number.isFinite(value) || value < limits.min || value > limits.max) {
    throw new Error(`${name} must be between ${limits.min} and ${limits.max}, got "${String(raw)}"`);
  }
  return value;
}

export function resolveFfmpegPath(explicitPath?: string): string {
  const executableName = process.platform === 'win32' ? 'ffmpeg.exe' : 'ffmpeg';
  const candidates = [
    explicitPath,
    process.env.OPENCLI_FFMPEG_PATH,
    ...String(process.env.PATH ?? '').split(path.delimiter).filter(Boolean).map((dir) => path.join(dir, executableName)),
  ].filter((candidate): candidate is string => Boolean(candidate));

  const cacheRoot = path.join(os.homedir(), '.cache', 'ms-playwright');
  try {
    for (const entry of fs.readdirSync(cacheRoot).sort().reverse()) {
      if (entry.startsWith('ffmpeg-')) candidates.push(path.join(cacheRoot, entry, process.platform === 'win32' ? 'ffmpeg.exe' : 'ffmpeg-linux'));
    }
  } catch {
    // Playwright cache is optional.
  }

  const found = candidates.find((candidate) => {
    try {
      fs.accessSync(candidate, fs.constants.X_OK);
      return true;
    } catch {
      return false;
    }
  });
  if (!found) {
    throw new Error('ffmpeg not found. Install ffmpeg or pass --ffmpeg <path> / OPENCLI_FFMPEG_PATH.');
  }
  return found;
}

export async function recordPageVideo(page: IPage, outputPath: string, options: BrowserRecordOptions = {}): Promise<BrowserRecordResult> {
  const durationSeconds = parsePositiveNumber(options.durationSeconds ?? 5, 'duration', { min: 0.2, max: 300 });
  const fps = parsePositiveNumber(options.fps ?? 8, 'fps', { min: 1, max: 30 });
  const quality = Math.round(parsePositiveNumber(options.quality ?? 75, 'quality', { min: 1, max: 100 }));
  const ffmpegPath = resolveFfmpegPath(options.ffmpegPath);
  const resolvedOutput = path.resolve(outputPath);
  fs.mkdirSync(path.dirname(resolvedOutput), { recursive: true });

  const ffmpeg = spawn(ffmpegPath, [
    '-hide_banner', '-loglevel', 'error', '-y',
    '-f', 'image2pipe', '-framerate', String(fps), '-vcodec', 'mjpeg', '-i', 'pipe:0',
    '-an', '-c:v', 'libvpx', '-deadline', 'realtime', '-cpu-used', '8', '-pix_fmt', 'yuv420p',
    resolvedOutput,
  ], { stdio: ['pipe', 'ignore', 'pipe'] });

  let stderr = '';
  ffmpeg.stderr.setEncoding('utf8');
  ffmpeg.stderr.on('data', (chunk: string) => { stderr += chunk; });
  const completion = new Promise<void>((resolve, reject) => {
    ffmpeg.once('error', reject);
    ffmpeg.once('close', (code) => code === 0
      ? resolve()
      : reject(new Error(`ffmpeg exited with code ${code}${stderr.trim() ? `: ${stderr.trim()}` : ''}`)));
  });

  const intervalMs = 1000 / fps;
  const frameTarget = Math.max(1, Math.ceil(durationSeconds * fps));
  const startedAt = performance.now();
  let frames = 0;
  try {
    for (let index = 0; index < frameTarget; index += 1) {
      const base64 = await page.screenshot({ format: 'jpeg', quality });
      const frame = Buffer.from(base64, 'base64');
      if (!ffmpeg.stdin.write(frame)) {
        await new Promise<void>((resolve, reject) => {
          ffmpeg.stdin.once('drain', resolve);
          ffmpeg.stdin.once('error', reject);
        });
      }
      frames += 1;
      const targetTime = startedAt + ((index + 1) * intervalMs);
      const waitMs = targetTime - performance.now();
      if (waitMs > 0) await new Promise((resolve) => setTimeout(resolve, waitMs));
    }
    ffmpeg.stdin.end();
    await completion;
  } catch (err) {
    ffmpeg.stdin.destroy();
    ffmpeg.kill('SIGTERM');
    throw err;
  }

  const stat = fs.statSync(resolvedOutput);
  return { path: resolvedOutput, durationSeconds, fps, frames, bytes: stat.size };
}
