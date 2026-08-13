import { createServer, type Server } from "node:http";
import { randomBytes } from "node:crypto";
import { WebSocketServer, WebSocket, type RawData } from "ws";
import type { IPage } from "../types.js";
import { parsePositiveNumber } from "./record.js";

export interface BrowserStreamOptions {
  host?: string;
  port?: number;
  fps?: number;
  quality?: number;
  maxWidth?: number;
  maxHeight?: number;
  token?: string;
}

export interface BrowserStreamHandle {
  host: string;
  port: number;
  url: string;
  token: string;
  close(): Promise<void>;
  waitUntilClosed(): Promise<void>;
}

type ClientState = { heldKeys: Set<string> };
type Viewport = {
  x: number;
  y: number;
  width: number;
  height: number;
  refreshedAt: number;
};
type CaptureResult = { data?: string };

const INPUT_QUEUE_LIMIT = 32;
const CDP_TIMEOUT_MS = 2_000;

function withDeadline<T>(
  promise: Promise<T>,
  timeoutMs: number,
  label: string,
): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`${label} timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

const KEY_MAP: Record<
  string,
  { key: string; code: string; windowsVirtualKeyCode: number }
> = {
  ArrowLeft: { key: "ArrowLeft", code: "ArrowLeft", windowsVirtualKeyCode: 37 },
  ArrowUp: { key: "ArrowUp", code: "ArrowUp", windowsVirtualKeyCode: 38 },
  ArrowRight: {
    key: "ArrowRight",
    code: "ArrowRight",
    windowsVirtualKeyCode: 39,
  },
  ArrowDown: { key: "ArrowDown", code: "ArrowDown", windowsVirtualKeyCode: 40 },
  Space: { key: " ", code: "Space", windowsVirtualKeyCode: 32 },
  Enter: { key: "Enter", code: "Enter", windowsVirtualKeyCode: 13 },
  Backspace: { key: "Backspace", code: "Backspace", windowsVirtualKeyCode: 8 },
  KeyA: { key: "a", code: "KeyA", windowsVirtualKeyCode: 65 },
  KeyD: { key: "d", code: "KeyD", windowsVirtualKeyCode: 68 },
  KeyW: { key: "w", code: "KeyW", windowsVirtualKeyCode: 87 },
  KeyJ: { key: "j", code: "KeyJ", windowsVirtualKeyCode: 74 },
  KeyR: { key: "r", code: "KeyR", windowsVirtualKeyCode: 82 },
};

function html(token: string, fps: number): string {
  return `<!doctype html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1"><title>opencli Tab Stream</title><style>
*{box-sizing:border-box}html,body{margin:0;background:#080d16;color:#eef5ff;font-family:system-ui,sans-serif}body{min-height:100vh;display:grid;place-items:center;padding:12px}.shell{width:min(1100px,100%);border:1px solid #293a51;border-radius:16px;overflow:hidden;background:#101a29}.bar{height:44px;display:flex;align-items:center;padding:0 14px;background:#152236}.bar b{font-size:14px}.state{margin-left:auto;font-size:12px;color:#84d7a8}.stage{position:relative;aspect-ratio:16/9;background:#02050a;display:grid;place-items:center;touch-action:none;cursor:crosshair}.stage img{width:100%;height:100%;object-fit:contain;pointer-events:none}.waiting{position:absolute;color:#8593a7}.controls{padding:12px;display:grid;grid-template-columns:1fr auto 1fr;gap:16px;align-items:center}.group{display:flex;justify-content:center;gap:10px}.pad{min-width:68px;height:62px;border:1px solid #45627f;border-radius:14px;background:#20344d;color:#fff;font-size:21px;font-weight:800;touch-action:none;user-select:none}.pad.action{width:78px;height:78px;border-radius:50%}.pad.active{transform:translateY(3px);filter:brightness(1.3)}.hint{text-align:center;font-size:11px;color:#91a2b8;padding:0 10px 10px}.text{display:flex;gap:7px;padding:0 12px 12px}.text input{flex:1;min-width:0;height:42px;border:1px solid #40536f;background:#0a1422;color:white;border-radius:9px;padding:0 11px}.text button{border:0;border-radius:9px;background:#15945c;color:#fff;padding:0 17px;font-weight:700}@media(max-width:600px){body{padding:0}.shell{border:0;border-radius:0}.controls{gap:6px;padding:9px 6px}.group{gap:6px}.pad{min-width:56px;height:58px}.pad.action{width:66px;height:66px}.hint{font-size:10px}}
</style></head><body><main class="shell"><div class="bar"><b>opencli · 当前 Tab</b><span id="state" class="state">连接中</span></div><div id="stage" class="stage"><span id="waiting" class="waiting">等待画面…</span><img id="screen" alt="当前浏览器 Tab"></div><section class="controls"><div class="group"><button class="pad hold" data-key="ArrowLeft">←</button><button class="pad hold" data-key="ArrowRight">→</button></div><div class="group"><button class="pad tap" data-key="KeyR">R</button></div><div class="group"><button class="pad action hold" data-key="Space">跳</button><button class="pad action hold" data-key="KeyJ">射</button></div></section><div class="hint">页面聚焦时可直接使用鼠标和实体键盘 A D W J R；切窗或断线会自动释放按键</div><div class="text"><input id="text" placeholder="中文或英文文本"><button id="send">发送</button></div></main><script>
(()=>{const token=${JSON.stringify(token)},state=document.querySelector('#state'),stage=document.querySelector('#stage'),img=document.querySelector('#screen'),waiting=document.querySelector('#waiting'),input=document.querySelector('#text');let ws,url,retry=500;const held=new Map(),pointers=new Map();function send(v){if(ws?.readyState===1)ws.send(JSON.stringify(v))}function hold(key,src){let s=held.get(key);if(!s){s=new Set();held.set(key,s)}if(s.has(src))return;s.add(src);if(s.size===1)send({type:'keydown',key})}function release(key,src){const s=held.get(key);if(!s||!s.delete(src))return;if(!s.size){held.delete(key);send({type:'keyup',key})}}function releaseAll(){for(const [k,s] of held)for(const src of [...s])release(k,src);held.clear();pointers.clear();document.querySelectorAll('.active').forEach(x=>x.classList.remove('active'));send({type:'releaseAll'})}function connect(){const scheme=location.protocol==='https:'?'wss://':'ws://',path=location.pathname.endsWith('/')?location.pathname:location.pathname+'/';ws=new WebSocket(scheme+location.host+path+'?token='+encodeURIComponent(token));ws.binaryType='blob';ws.onopen=()=>{state.textContent='在线 · ${fps}fps';retry=500};ws.onmessage=e=>{if(typeof e.data==='string')return;if(url)URL.revokeObjectURL(url);url=URL.createObjectURL(e.data);img.src=url;waiting.hidden=true};ws.onclose=()=>{releaseAll();state.textContent='重连中';setTimeout(connect,retry);retry=Math.min(4000,retry*1.7)};ws.onerror=()=>ws.close()}for(const b of document.querySelectorAll('.hold')){b.onpointerdown=e=>{e.preventDefault();const r={key:b.dataset.key,src:'p'+e.pointerId,b};pointers.set(e.pointerId,r);try{b.setPointerCapture(e.pointerId)}catch{}b.classList.add('active');hold(r.key,r.src)};const up=e=>{const r=pointers.get(e.pointerId);if(!r)return;pointers.delete(e.pointerId);release(r.key,r.src);r.b.classList.remove('active')};b.onpointerup=b.onpointercancel=b.onlostpointercapture=up;b.oncontextmenu=e=>e.preventDefault()}document.querySelectorAll('.tap').forEach(b=>b.onclick=()=>send({type:'key',key:b.dataset.key}));addEventListener('pointerup',e=>{const r=pointers.get(e.pointerId);if(r){pointers.delete(e.pointerId);release(r.key,r.src);r.b.classList.remove('active')}},true);stage.onpointerup=e=>{const r=stage.getBoundingClientRect(),iw=img.naturalWidth||r.width,ih=img.naturalHeight||r.height,scale=Math.min(r.width/iw,r.height/ih),w=iw*scale,h=ih*scale,left=r.left+(r.width-w)/2,top=r.top+(r.height-h)/2;if(e.clientX<left||e.clientX>left+w||e.clientY<top||e.clientY>top+h)return;send({type:'click',x:(e.clientX-left)/w,y:(e.clientY-top)/h})};const allowed=new Set(['ArrowLeft','ArrowRight','ArrowUp','ArrowDown','Space','KeyA','KeyD','KeyW','KeyJ']);addEventListener('keydown',e=>{if(e.target===input||e.isComposing)return;if(allowed.has(e.code)){e.preventDefault();if(!e.repeat)hold(e.code,'k'+e.code)}else if((e.code==='KeyR'||e.code==='Enter')&&!e.repeat){e.preventDefault();send({type:'key',key:e.code})}});addEventListener('keyup',e=>{if(allowed.has(e.code)){e.preventDefault();release(e.code,'k'+e.code)}});addEventListener('blur',releaseAll);addEventListener('pagehide',releaseAll);document.addEventListener('visibilitychange',()=>document.hidden&&releaseAll());document.querySelector('#send').onclick=()=>{if(input.value){send({type:'text',text:input.value.slice(0,512)});input.value=''}};input.onkeydown=e=>{if(e.key==='Enter'){e.preventDefault();document.querySelector('#send').click()}};connect()})();
</script></body></html>`;
}

function keyParams(
  code: string,
  type: "keyDown" | "keyUp",
): Record<string, unknown> | null {
  const mapped = KEY_MAP[code];
  if (!mapped) return null;
  return {
    type,
    key: mapped.key,
    code: mapped.code,
    windowsVirtualKeyCode: mapped.windowsVirtualKeyCode,
    nativeVirtualKeyCode: mapped.windowsVirtualKeyCode,
  };
}

async function releaseClientKeys(
  page: IPage,
  state: ClientState,
): Promise<void> {
  if (!page.cdp) return;
  const heldKeys = [...state.heldKeys];
  state.heldKeys.clear();
  await Promise.all(
    heldKeys.map(async (code) => {
      const params = keyParams(code, "keyUp");
      if (params) {
        await withDeadline(
          page.cdp!("Input.dispatchKeyEvent", params),
          CDP_TIMEOUT_MS,
          "release key",
        ).catch(() => undefined);
      }
    }),
  );
}

export async function startBrowserStream(
  page: IPage,
  options: BrowserStreamOptions = {},
): Promise<BrowserStreamHandle> {
  if (!page.cdp)
    throw new Error(
      "The active Browser Bridge page does not support raw CDP input",
    );
  const host = options.host ?? "127.0.0.1";
  if (host !== "127.0.0.1" && host !== "localhost" && host !== "::1") {
    throw new Error(
      "browser stream currently supports localhost only; remote control exposure is intentionally blocked",
    );
  }
  const port = Math.round(
    parsePositiveNumber(options.port ?? 0, "port", { min: 0, max: 65535 }),
  );
  const fps = parsePositiveNumber(options.fps ?? 10, "fps", {
    min: 1,
    max: 30,
  });
  const quality = Math.round(
    parsePositiveNumber(options.quality ?? 58, "quality", { min: 1, max: 100 }),
  );
  const maxWidth = Math.round(
    parsePositiveNumber(options.maxWidth ?? 960, "maxWidth", {
      min: 160,
      max: 3840,
    }),
  );
  const maxHeight = Math.round(
    parsePositiveNumber(options.maxHeight ?? 540, "maxHeight", {
      min: 90,
      max: 2160,
    }),
  );
  const token = options.token ?? randomBytes(18).toString("base64url");
  if (!token.trim()) throw new Error("browser stream token must not be empty");
  let closed = false;
  let closeResolve!: () => void;
  const closedPromise = new Promise<void>((resolve) => {
    closeResolve = resolve;
  });
  const clients = new Map<WebSocket, ClientState>();
  let inputChain = Promise.resolve();
  let pendingInputEvents = 0;
  let droppedInputEvents = 0;
  let viewport: Viewport | undefined;
  let currentQuality = quality;
  let capturedFrames = 0;
  let sentFrames = 0;
  let skippedFrames = 0;
  let captureErrors = 0;
  let sendErrors = 0;
  let deadlineMisses = 0;
  let captureMsTotal = 0;
  const getViewport = async (force = false): Promise<Viewport> => {
    if (!force && viewport && performance.now() - viewport.refreshedAt < 1000)
      return viewport;

    const value = (await withDeadline(
      page.evaluate(
        "({x:scrollX,y:scrollY,width:innerWidth,height:innerHeight})",
      ),
      CDP_TIMEOUT_MS,
      "read viewport",
    )) as { x?: number; y?: number; width?: number; height?: number };
    if (Number(value?.width) > 0 && Number(value?.height) > 0) {
      viewport = {
        x: Number(value?.x) || 0,
        y: Number(value?.y) || 0,
        width: Number(value?.width),
        height: Number(value?.height),
        refreshedAt: performance.now(),
      };
      return viewport;
    }

    const metrics = (await withDeadline(
      page.cdp!("Page.getLayoutMetrics", {}),
      CDP_TIMEOUT_MS,
      "read layout metrics",
    )) as {
      cssLayoutViewport?: {
        pageX?: number;
        pageY?: number;
        clientWidth?: number;
        clientHeight?: number;
      };
    };
    viewport = {
      x: Number(metrics.cssLayoutViewport?.pageX) || 0,
      y: Number(metrics.cssLayoutViewport?.pageY) || 0,
      width: Math.max(1, Number(metrics.cssLayoutViewport?.clientWidth) || 1),
      height: Math.max(1, Number(metrics.cssLayoutViewport?.clientHeight) || 1),
      refreshedAt: performance.now(),
    };
    return viewport;
  };
  const captureFrame = async (): Promise<Buffer> => {
    const size = await getViewport();
    const scale = Math.min(1, maxWidth / size.width, maxHeight / size.height);
    const result = (await withDeadline(
      page.cdp!("Page.captureScreenshot", {
        format: "jpeg",
        quality: currentQuality,
        fromSurface: true,
        captureBeyondViewport: false,
        clip: {
          x: size.x,
          y: size.y,
          width: size.width,
          height: size.height,
          scale,
        },
      }),
      CDP_TIMEOUT_MS,
      "capture screenshot",
    )) as CaptureResult;
    if (typeof result.data !== "string" || result.data.length === 0)
      throw new Error("CDP returned an empty screenshot");
    return Buffer.from(result.data, "base64");
  };

  const server: Server = createServer((req, res) => {
    if (req.url === "/" || req.url?.startsWith("/?")) {
      res.writeHead(200, {
        "content-type": "text/html; charset=utf-8",
        "cache-control": "no-store",
        "x-content-type-options": "nosniff",
      });
      res.end(html(token, fps));
      return;
    }
    if (req.url === "/health") {
      const memory = process.memoryUsage();
      res.writeHead(200, {
        "content-type": "application/json",
        "cache-control": "no-store",
      });
      const averageCaptureMs = capturedFrames
        ? Math.round((captureMsTotal / capturedFrames) * 10) / 10
        : 0;
      res.end(
        JSON.stringify({
          ok: true,
          fps,
          clients: clients.size,
          rssMB: Math.round(memory.rss / 1048576),
          maxWidth,
          maxHeight,
          quality: currentQuality,
          capturedFrames,
          sentFrames,
          skippedFrames,
          captureErrors,
          sendErrors,
          deadlineMisses,
          pendingInputEvents,
          droppedInputEvents,
          averageCaptureMs,
        }),
      );
      return;
    }
    res.writeHead(404);
    res.end("not found");
  });
  const wss = new WebSocketServer({
    server,
    perMessageDeflate: false,
    maxPayload: 2048,
  });
  wss.on("connection", (ws, req) => {
    if (closed) {
      ws.close(1012, "stream closing");
      return;
    }
    const supplied = new URL(
      req.url ?? "/",
      "http://localhost",
    ).searchParams.get("token");
    if (supplied !== token) {
      ws.close(1008, "invalid token");
      return;
    }
    if (clients.size >= 1) {
      ws.close(1013, "one controller at a time");
      return;
    }
    const state: ClientState = { heldKeys: new Set() };
    clients.set(ws, state);
    ws.on("message", (raw: RawData, binary: boolean) => {
      if (closed) return;
      const text = binary ? "" : raw.toString();
      if (binary || Buffer.byteLength(text) > 2048) return;
      if (pendingInputEvents >= INPUT_QUEUE_LIMIT) {
        droppedInputEvents += 1;
        return;
      }
      pendingInputEvents += 1;
      inputChain = inputChain
        .then(async () => {
          if (closed) return;
          let msg: Record<string, unknown>;
          try {
            msg = JSON.parse(text) as Record<string, unknown>;
          } catch {
            return;
          }
          if (
            msg.type === "click" &&
            Number.isFinite(msg.x) &&
            Number.isFinite(msg.y)
          ) {
            const metrics = await getViewport();
            const width = metrics.width;
            const height = metrics.height;
            const x = Math.max(0, Math.min(width, Number(msg.x) * width));
            const y = Math.max(0, Math.min(height, Number(msg.y) * height));
            await page.cdp!("Input.dispatchMouseEvent", {
              type: "mousePressed",
              x,
              y,
              button: "left",
              clickCount: 1,
            });
            await page.cdp!("Input.dispatchMouseEvent", {
              type: "mouseReleased",
              x,
              y,
              button: "left",
              clickCount: 1,
            });
          } else if (
            (msg.type === "keydown" ||
              msg.type === "keyup" ||
              msg.type === "key") &&
            typeof msg.key === "string"
          ) {
            const code = msg.key;
            if (msg.type === "key") {
              const down = keyParams(code, "keyDown");
              const up = keyParams(code, "keyUp");
              if (down && up) {
                await withDeadline(
                  page.cdp!("Input.dispatchKeyEvent", down),
                  CDP_TIMEOUT_MS,
                  "key down",
                );
                await withDeadline(
                  page.cdp!("Input.dispatchKeyEvent", up),
                  CDP_TIMEOUT_MS,
                  "key up",
                );
              }
            } else {
              const type = msg.type === "keydown" ? "keyDown" : "keyUp";
              const params = keyParams(code, type);
              if (params) {
                await withDeadline(
                  page.cdp!("Input.dispatchKeyEvent", params),
                  CDP_TIMEOUT_MS,
                  "key input",
                );
                if (type === "keyDown") state.heldKeys.add(code);
                else state.heldKeys.delete(code);
              }
            }
          } else if (
            msg.type === "text" &&
            typeof msg.text === "string" &&
            msg.text.length <= 512
          ) {
            await withDeadline(
              page.cdp!("Input.insertText", { text: msg.text }),
              CDP_TIMEOUT_MS,
              "insert text",
            );
          } else if (msg.type === "releaseAll") {
            await releaseClientKeys(page, state);
          }
        })
        .catch(() => undefined)
        .finally(() => {
          pendingInputEvents -= 1;
        });
    });
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      inputChain = inputChain
        .then(() => releaseClientKeys(page, state))
        .finally(() => {
          clients.delete(ws);
        });
    };
    ws.once("close", release);
    ws.once("error", release);
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, () => resolve());
  });
  const address = server.address();
  if (!address || typeof address === "string")
    throw new Error("Could not resolve stream server address");

  const intervalMs = 1000 / fps;
  const minimumQuality = Math.min(35, quality);
  const captureLoop = (async () => {
    let nextFrameAt = performance.now();
    while (!closed) {
      const now = performance.now();
      if (now < nextFrameAt) {
        await new Promise((resolve) => setTimeout(resolve, nextFrameAt - now));
        if (closed) break;
      }
      const frameStartedAt = performance.now();
      if (frameStartedAt > nextFrameAt + intervalMs) {
        deadlineMisses += Math.floor(
          (frameStartedAt - nextFrameAt) / intervalMs,
        );
      }
      nextFrameAt = Math.max(nextFrameAt + intervalMs, frameStartedAt);
      const targets = [...clients.keys()].filter(
        (ws) => ws.readyState === WebSocket.OPEN,
      );
      if (!targets.length) continue;
      const maxBuffered = Math.max(...targets.map((ws) => ws.bufferedAmount));
      if (maxBuffered >= 512_000) {
        skippedFrames += 1;
        currentQuality = Math.max(minimumQuality, currentQuality - 5);
        continue;
      }
      const started = performance.now();
      let frame: Buffer;
      try {
        frame = await captureFrame();
        capturedFrames += 1;
        captureMsTotal += performance.now() - started;
      } catch {
        captureErrors += 1;
        viewport = undefined;
        continue;
      }
      if (closed) break;
      let enqueued = false;
      for (const ws of targets) {
        if (ws.readyState !== WebSocket.OPEN || ws.bufferedAmount >= 512_000)
          continue;
        try {
          ws.send(frame, { binary: true });
          enqueued = true;
        } catch {
          sendErrors += 1;
        }
      }
      if (enqueued) sentFrames += 1;
      else skippedFrames += 1;
      currentQuality =
        maxBuffered > 128_000
          ? Math.max(minimumQuality, currentQuality - 3)
          : Math.min(quality, currentQuality + 1);
    }
  })();

  let closePromise: Promise<void> | undefined;
  const close = (): Promise<void> => {
    if (closePromise) return closePromise;
    closed = true;
    closePromise = (async () => {
      try {
        for (const ws of clients.keys()) ws.removeAllListeners("message");
        inputChain = inputChain.then(async () => {
          for (const state of clients.values())
            await releaseClientKeys(page, state);
          clients.clear();
        });
        for (const ws of wss.clients) ws.terminate();
        await inputChain;
        await captureLoop;
        await new Promise<void>((resolve) => wss.close(() => resolve()));
        await new Promise<void>((resolve) => server.close(() => resolve()));
      } finally {
        closeResolve();
      }
    })();
    return closePromise;
  };
  const urlHost = host.includes(":") ? `[${host}]` : host;
  const url = `http://${urlHost}:${address.port}/`;
  return {
    host,
    port: address.port,
    url,
    token,
    close,
    waitUntilClosed: () => closedPromise,
  };
}
