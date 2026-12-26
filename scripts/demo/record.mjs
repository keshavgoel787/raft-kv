// Records the visualizer while it runs a scripted failover, as PNG frames
// plus an ffmpeg concat list. Run it with record.sh rather than directly.
//
// Usage: node record.mjs <cdpPort> <pageURL> <outDir>
//
// It drives a Chrome that is already listening on the DevTools port, so it
// needs no npm packages: just Node's built-in fetch and WebSocket.
import fs from "node:fs";
import path from "node:path";

const [cdpPort, url, outDir] = process.argv.slice(2);
const WIDTH = 1280, HEIGHT = 1000, FPS = 12; // FPS only pads the last frame

const target = await (await fetch(`http://127.0.0.1:${cdpPort}/json/new?about:blank`, { method: "PUT" })).json();
const ws = new WebSocket(target.webSocketDebuggerUrl);
let nextID = 0;
const pending = new Map();
ws.onmessage = (e) => {
  const m = JSON.parse(e.data);
  if (pending.has(m.id)) { pending.get(m.id)(m); pending.delete(m.id); }
};
await new Promise((r) => (ws.onopen = r));
const send = (method, params = {}) => new Promise((r) => {
  const id = ++nextID;
  pending.set(id, r);
  ws.send(JSON.stringify({ id, method, params }));
});
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
// Runs JS in the page. Top-level `let`s in the page script (like `frame`) are visible.
const page = async (expr) => (await send("Runtime.evaluate", { expression: expr, returnByValue: true, awaitPromise: true })).result?.result?.value;
const waitFor = async (expr, timeoutMs = 5000) => {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) { if (await page(expr)) return; await sleep(50); }
  throw new Error(`timed out waiting for: ${expr}`);
};

await send("Emulation.setDeviceMetricsOverride", { width: WIDTH, height: HEIGHT, deviceScaleFactor: 1, mobile: false });
await send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-color-scheme", value: "dark" }] });
await send("Page.enable");
await send("Page.navigate", { url });
await waitFor(`frame && frame.nodes.some(n => n.role === "leader")`);
await sleep(1500); // let the timer rings settle before the first frame

// Chrome streams frames from its compositor as it paints them (a screenshot
// per frame is far too slow on a page that animates constantly). Each frame
// must be acked before Chrome sends the next one.
fs.mkdirSync(outDir, { recursive: true });
const shots = [];
const onFrame = (m) => {
  if (m.method !== "Page.screencastFrame") return;
  const { data, metadata, sessionId } = m.params;
  const file = `f${String(shots.length).padStart(4, "0")}.jpg`;
  fs.writeFileSync(path.join(outDir, file), Buffer.from(data, "base64"));
  shots.push({ file, at: metadata.timestamp * 1000 });
  send("Page.screencastFrameAck", { sessionId });
};
const baseHandler = ws.onmessage;
ws.onmessage = (e) => { baseHandler(e); onFrame(JSON.parse(e.data)); };
await send("Page.startScreencast", { format: "jpeg", quality: 92, maxWidth: WIDTH, maxHeight: HEIGHT });

const leader = `(frame.nodes.find(n => n.role === "leader" && n.connected) || {}).id`;
const put = async (via, key, val) => page(`(() => {
  $("via").value = "${via}"; $("key").value = "${key}"; $("val").value = "${val}";
  $("put").click();
})()`);

// The scenario: steady state, cut off the leader, watch the election,
// write through a follower, then reconnect and watch the old leader catch up.
await sleep(2000);
const oldLeader = await page(leader);
await page(`$("killLeader").click()`);
await waitFor(`(() => { const l = ${leader}; return l !== undefined && l !== ${oldLeader}; })()`);
await sleep(1500);
const newLeader = await page(leader);
const follower = (await page(`frame.nodes.map(n => n.id)`)).find((id) => id !== oldLeader && id !== newLeader);
await put(follower, "fruit", "cherry");
await waitFor(`$("kvresult").textContent.includes("200") || $("kvresult").textContent.includes("204")`);
await sleep(2500);
await page(`$("healAll").click()`);
await waitFor(`frame.nodes.every(n => n.connected && n.commitIndex === frame.nodes[0].commitIndex)`);
await sleep(2500);

await send("Page.stopScreencast");
await fetch(`http://127.0.0.1:${cdpPort}/json/close/${target.id}`);

// ffmpeg's concat demuxer takes each frame's real on-screen duration, so the
// GIF plays at true speed even if captures were uneven.
const lines = shots.map((s, i) => {
  const dur = ((shots[i + 1]?.at ?? s.at + 1000 / FPS) - s.at) / 1000;
  return `file '${s.file}'\nduration ${dur.toFixed(3)}`;
});
lines.push(`file '${shots.at(-1).file}'`); // concat ignores the last duration otherwise
fs.writeFileSync(path.join(outDir, "frames.txt"), lines.join("\n") + "\n");
console.log(`captured ${shots.length} frames over ${((shots.at(-1).at - shots[0].at) / 1000).toFixed(1)}s`);
process.exit(0);
