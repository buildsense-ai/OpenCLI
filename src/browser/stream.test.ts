import { afterEach, describe, expect, it, vi } from "vitest";
import { WebSocket } from "ws";
import type { IPage } from "../types.js";
import { startBrowserStream, type BrowserStreamHandle } from "./stream.js";

const handles: BrowserStreamHandle[] = [];
afterEach(async () => {
  while (handles.length) await handles.pop()!.close();
});

function fakePage() {
  const cdp = vi.fn(async (method: string) => {
    if (method === "Page.getLayoutMetrics")
      return { cssLayoutViewport: { clientWidth: 1000, clientHeight: 500 } };
    if (method === "Page.captureScreenshot")
      return { data: Buffer.from("jpeg-frame").toString("base64") };
    return {};
  });
  const evaluate = vi.fn(async () => ({}));
  const screenshot = vi.fn(async () => {
    throw new Error("stream should use direct CDP capture");
  });
  return {
    page: { cdp, evaluate, screenshot } as unknown as IPage,
    cdp,
    evaluate,
    screenshot,
  };
}

function connect(url: string, token: string): Promise<WebSocket> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(
      `${url.replace(/^http/, "ws")}?token=${encodeURIComponent(token)}`,
    );
    ws.once("open", () => resolve(ws));
    ws.once("error", reject);
  });
}

function wait(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("browser stream", () => {
  it("streams only with viewers and forwards mouse and held keyboard lifecycle", async () => {
    const { page, cdp, screenshot } = fakePage();
    const stream = await startBrowserStream(page, {
      fps: 10,
      port: 0,
      token: "test-token",
    });
    handles.push(stream);
    await wait(140);
    expect(screenshot).not.toHaveBeenCalled();

    const ws = await connect(stream.url, stream.token);
    const frame = new Promise<Buffer>((resolve) =>
      ws.on("message", (data, binary) => {
        if (binary) resolve(Buffer.from(data as Buffer));
      }),
    );
    expect((await frame).toString()).toBe("jpeg-frame");
    expect(screenshot).not.toHaveBeenCalled();
    expect(cdp).toHaveBeenCalledWith(
      "Page.captureScreenshot",
      expect.objectContaining({
        format: "jpeg",
        quality: 58,
        clip: { x: 0, y: 0, width: 1000, height: 500, scale: 0.96 },
      }),
    );
    ws.send(JSON.stringify({ type: "click", x: 0.25, y: 0.5 }));
    ws.send(JSON.stringify({ type: "keydown", key: "ArrowRight" }));
    await wait(80);
    ws.close();
    await wait(80);

    expect(cdp).toHaveBeenCalledWith(
      "Input.dispatchMouseEvent",
      expect.objectContaining({ type: "mousePressed", x: 250, y: 250 }),
    );
    expect(cdp).toHaveBeenCalledWith(
      "Input.dispatchKeyEvent",
      expect.objectContaining({ type: "keyDown", code: "ArrowRight" }),
    );
    expect(cdp).toHaveBeenCalledWith(
      "Input.dispatchKeyEvent",
      expect.objectContaining({ type: "keyUp", code: "ArrowRight" }),
    );
    expect(
      cdp.mock.calls.filter(([method]) => method === "Page.getLayoutMetrics"),
    ).toHaveLength(1);
  });

  it("uses the page viewport without waiting for Page.getLayoutMetrics", async () => {
    const { page, cdp, evaluate } = fakePage();
    evaluate.mockResolvedValue({ x: 12, y: 34, width: 800, height: 400 });
    cdp.mockImplementation(async (method: string) => {
      if (method === "Page.getLayoutMetrics")
        throw new Error("layout metrics should not be called");
      if (method === "Page.captureScreenshot")
        return { data: Buffer.from("fast-viewport").toString("base64") };
      return {};
    });
    const stream = await startBrowserStream(page, {
      port: 0,
      token: "fast-viewport",
    });
    handles.push(stream);
    const ws = await connect(stream.url, stream.token);
    await new Promise<void>((resolve) => ws.once("message", () => resolve()));
    expect(cdp).toHaveBeenCalledWith(
      "Page.captureScreenshot",
      expect.objectContaining({
        clip: { x: 12, y: 34, width: 800, height: 400, scale: 1 },
      }),
    );
    expect(
      cdp.mock.calls.some(([method]) => method === "Page.getLayoutMetrics"),
    ).toBe(false);
    ws.close();
  });

  it("reports delivery metrics and custom capture bounds", async () => {
    const { page, cdp } = fakePage();
    const stream = await startBrowserStream(page, {
      fps: 10,
      port: 0,
      token: "metrics",
      maxWidth: 500,
      maxHeight: 250,
      quality: 60,
    });
    handles.push(stream);
    const ws = await connect(stream.url, stream.token);
    await new Promise<void>((resolve) => ws.once("message", () => resolve()));
    const health = (await fetch(`${stream.url}health`).then((response) =>
      response.json(),
    )) as Record<string, number>;
    expect(health).toEqual(
      expect.objectContaining({
        fps: 10,
        maxWidth: 500,
        maxHeight: 250,
        capturedFrames: 1,
        sentFrames: 1,
        captureErrors: 0,
      }),
    );
    expect(cdp).toHaveBeenCalledWith(
      "Page.captureScreenshot",
      expect.objectContaining({
        quality: 60,
        clip: { x: 0, y: 0, width: 1000, height: 500, scale: 0.5 },
      }),
    );
    ws.close();
  });

  it("captures the current scrolled viewport and keeps low configured quality as the ceiling", async () => {
    const { page, cdp } = fakePage();
    cdp.mockImplementation(async (method: string) => {
      if (method === "Page.getLayoutMetrics")
        return {
          cssLayoutViewport: {
            pageX: 40,
            pageY: 120,
            clientWidth: 1000,
            clientHeight: 500,
          },
        };
      if (method === "Page.captureScreenshot")
        return { data: Buffer.from("scrolled").toString("base64") };
      return {};
    });
    const stream = await startBrowserStream(page, {
      port: 0,
      token: "scroll",
      quality: 20,
    });
    handles.push(stream);
    const ws = await connect(stream.url, stream.token);
    await new Promise<void>((resolve) => ws.once("message", () => resolve()));
    expect(cdp).toHaveBeenCalledWith(
      "Page.captureScreenshot",
      expect.objectContaining({
        quality: 20,
        clip: { x: 40, y: 120, width: 1000, height: 500, scale: 0.96 },
      }),
    );
    const health = (await fetch(`${stream.url}health`).then((response) =>
      response.json(),
    )) as Record<string, number>;
    expect(health.quality).toBe(20);
    ws.close();
  });

  it("makes concurrent close calls wait for an in-flight capture", async () => {
    const { page, cdp } = fakePage();
    let captureStarted!: () => void;
    let unblockCapture!: () => void;
    const started = new Promise<void>((resolve) => {
      captureStarted = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      unblockCapture = resolve;
    });
    cdp.mockImplementation(async (method: string) => {
      if (method === "Page.getLayoutMetrics")
        return { cssLayoutViewport: { clientWidth: 1000, clientHeight: 500 } };
      if (method === "Page.captureScreenshot") {
        captureStarted();
        await gate;
        return { data: Buffer.from("late").toString("base64") };
      }
      return {};
    });
    const stream = await startBrowserStream(page, {
      port: 0,
      token: "close-race",
    });
    const ws = await connect(stream.url, stream.token);
    await started;
    const first = stream.close();
    const second = stream.close();
    expect(second).toBe(first);
    let settled = false;
    void second.then(() => {
      settled = true;
    });
    await wait(20);
    expect(settled).toBe(false);
    unblockCapture();
    await Promise.all([first, second]);
    expect(settled).toBe(true);
    ws.close();
  });

  it("rejects clients without the stream token and permits only one controller", async () => {
    const { page } = fakePage();
    const stream = await startBrowserStream(page, { port: 0, token: "secret" });
    handles.push(stream);
    const badCode = await new Promise<number>((resolve, reject) => {
      const ws = new WebSocket(
        `${stream.url.replace(/^http/, "ws")}?token=wrong`,
      );
      ws.once("close", resolve);
      ws.once("error", reject);
    });
    expect(badCode).toBe(1008);
    const first = await connect(stream.url, stream.token);
    const busyCode = await new Promise<number>((resolve, reject) => {
      const ws = new WebSocket(
        `${stream.url.replace(/^http/, "ws")}?token=${stream.token}`,
      );
      ws.once("close", resolve);
      ws.once("error", reject);
    });
    expect(busyCode).toBe(1013);
    first.close();
  });

  it("serializes disconnect release behind queued keydown", async () => {
    const { page, cdp } = fakePage();
    let unblock!: () => void;
    const gate = new Promise<void>((resolve) => {
      unblock = resolve;
    });
    cdp.mockImplementation(async (method: string) => {
      if (method === "Input.dispatchKeyEvent") await gate;
      return method === "Page.getLayoutMetrics"
        ? { cssLayoutViewport: { clientWidth: 1000, clientHeight: 500 } }
        : {};
    });
    const stream = await startBrowserStream(page, { port: 0, token: "race" });
    handles.push(stream);
    const ws = await connect(stream.url, stream.token);
    ws.send(JSON.stringify({ type: "keydown", key: "ArrowRight" }));
    await wait(20);
    ws.close();
    unblock();
    await wait(100);
    expect(cdp).toHaveBeenCalledWith(
      "Input.dispatchKeyEvent",
      expect.objectContaining({ type: "keyDown", code: "ArrowRight" }),
    );
    expect(cdp).toHaveBeenCalledWith(
      "Input.dispatchKeyEvent",
      expect.objectContaining({ type: "keyUp", code: "ArrowRight" }),
    );
  });

  it("drops excess queued input events instead of growing without bound", async () => {
    const { page, cdp } = fakePage();
    let unblock!: () => void;
    const gate = new Promise<void>((resolve) => {
      unblock = resolve;
    });
    cdp.mockImplementation(async (method: string) => {
      if (method === "Input.insertText") await gate;
      if (method === "Page.captureScreenshot")
        return { data: Buffer.from("frame").toString("base64") };
      return method === "Page.getLayoutMetrics"
        ? { cssLayoutViewport: { clientWidth: 1000, clientHeight: 500 } }
        : {};
    });
    const stream = await startBrowserStream(page, {
      port: 0,
      token: "bounded-input",
    });
    handles.push(stream);
    const ws = await connect(stream.url, stream.token);
    for (let index = 0; index < 100; index += 1) {
      ws.send(JSON.stringify({ type: "text", text: String(index) }));
    }
    await wait(50);
    const health = (await fetch(`${stream.url}health`).then((response) =>
      response.json(),
    )) as Record<string, number>;
    expect(health.pendingInputEvents).toBeLessThanOrEqual(32);
    expect(health.droppedInputEvents).toBeGreaterThan(0);
    unblock();
    ws.close();
  });

  it("closes after a permanently stalled capture reaches its deadline", async () => {
    const { page, cdp } = fakePage();
    let captureStarted!: () => void;
    const started = new Promise<void>((resolve) => {
      captureStarted = resolve;
    });
    cdp.mockImplementation(async (method: string) => {
      if (method === "Page.captureScreenshot") {
        captureStarted();
        return new Promise<never>(() => undefined);
      }
      return method === "Page.getLayoutMetrics"
        ? { cssLayoutViewport: { clientWidth: 1000, clientHeight: 500 } }
        : {};
    });
    const stream = await startBrowserStream(page, {
      port: 0,
      token: "capture-timeout",
    });
    const ws = await connect(stream.url, stream.token);
    await started;
    await expect(stream.close()).resolves.toBeUndefined();
    ws.close();
  }, 4_000);

  it("rejects an explicitly empty stream token", async () => {
    const { page } = fakePage();
    await expect(
      startBrowserStream(page, { port: 0, token: "" }),
    ).rejects.toThrow(/token must not be empty/);
  });

  it("formats an IPv6 localhost stream URL", async () => {
    const { page } = fakePage();
    const stream = await startBrowserStream(page, {
      host: "::1",
      port: 0,
      token: "ipv6",
    });
    handles.push(stream);
    expect(stream.url).toMatch(/^http:\/\/\[::1\]:\d+\/$/);
  });

  it("blocks non-localhost exposure", async () => {
    const { page } = fakePage();
    await expect(startBrowserStream(page, { host: "0.0.0.0" })).rejects.toThrow(
      /localhost only/,
    );
  });
});
