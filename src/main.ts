import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import { openUrl } from "@tauri-apps/plugin-opener";
import {
  isPermissionGranted,
  requestPermission,
  sendNotification,
} from "@tauri-apps/plugin-notification";
import {
  onTextUpdate,
  startListening,
  writeText,
} from "tauri-plugin-clipboard-api";

console.log("システムの監視を開始しました...");

// ---------- 画面の部品 ----------
const $text = document.getElementById("text") as HTMLTextAreaElement;
const $devices = document.getElementById("devices") as HTMLUListElement;
const $empty = document.getElementById("empty") as HTMLDivElement;
const $log = document.getElementById("log") as HTMLDivElement;
const $me = document.getElementById("me") as HTMLDivElement;

function showLog(msg: string) {
  $log.textContent = msg;
}

// ---------- 通知 ----------
async function notify(title: string, body: string) {
  let granted = await isPermissionGranted();
  if (!granted) granted = (await requestPermission()) === "granted";
  if (granted) sendNotification({ title, body });
}

// ---------- クリップボード監視（このPC内の処理） ----------
let lastText = "";
let lastTime = 0;

// 同じ内容を短時間に二重処理しないための目印
function markHandled(text: string) {
  lastText = text;
  lastTime = Date.now();
}

async function handleClipboardText(raw: string) {
  const text = raw.trim();
  if (!text || (text === lastText && Date.now() - lastTime < 1500)) return;
  markHandled(text);

  console.log("自動検知:", text);
  if (/^https?:\/\/\S+$/.test(text)) {
    try {
      await openUrl(text);
    } catch (e) {
      console.error("ブラウザ起動エラー:", e);
    }
  } else {
    await notify("クリップボード", text.slice(0, 100));
  }
}

// ---------- デバイス管理 ----------
type DeviceInfo = {
  name: string; // mDNSのフルネーム（識別用）
  addrs: string[];
  port: number;
};

type Peer = { info: DeviceInfo; ws: WebSocket | null };
const peers = new Map<string, Peer>();
let myName = "";

// 「PC-1._workflowhub._tcp.local.」→「PC-1」
function shortName(fullname: string) {
  return fullname.split(".")[0];
}

function renderDevices() {
  $devices.innerHTML = "";
  $empty.style.display = peers.size === 0 ? "block" : "none";

  for (const [key, peer] of peers) {
    const connected = peer.ws?.readyState === WebSocket.OPEN;

    const li = document.createElement("li");
    const dot = document.createElement("span");
    dot.className = "dot" + (connected ? "" : " off");
    const name = document.createElement("span");
    name.className = "name";
    name.textContent = shortName(key);
    const btn = document.createElement("button");
    btn.textContent = "送る";
    btn.disabled = !connected;
    btn.onclick = () => sendText(key);

    li.append(dot, name, btn);
    $devices.append(li);
  }
}

// 相手のサーバーへ自分から接続する（送信用）。双方が互いに接続し合う
function connectToPeer(info: DeviceInfo) {
  const existing = peers.get(info.name);
  if (existing?.ws && existing.ws.readyState <= WebSocket.OPEN) return; // 接続中/済み
  if (info.addrs.length === 0) return;

  const peer: Peer = { info, ws: null };
  peers.set(info.name, peer);

  const url = `ws://${info.addrs[0]}:${info.port}/ws`;
  console.log("接続を試みます:", url);
  const ws = new WebSocket(url);
  peer.ws = ws;

  ws.onopen = () => {
    console.log("接続成功:", info.name);
    renderDevices();
  };
  ws.onerror = (e) => console.error("WebSocketエラー:", info.name, e);
  ws.onclose = () => {
    console.log("切断:", info.name);
    if (peers.get(info.name)?.ws === ws) peer.ws = null;
    renderDevices();
  };
  renderDevices();
}

// ---------- テキスト送信 ----------
function sendText(key: string) {
  const text = $text.value.trim();
  if (!text) {
    showLog("送る内容を入力してください");
    return;
  }
  const ws = peers.get(key)?.ws;
  if (!ws || ws.readyState !== WebSocket.OPEN) {
    showLog("接続されていません");
    return;
  }
  ws.send(JSON.stringify({ type: "text", from: myName, text }));
  showLog(`${shortName(key)} に送りました`);
}

// ---------- テキスト受信（自分のサーバーに届いたメッセージ） ----------
async function handleIncoming(raw: string) {
  let msg: { type?: string; from?: string; text?: string };
  try {
    msg = JSON.parse(raw);
  } catch {
    return;
  }
  if (msg.type !== "text" || !msg.text) return;

  const from = msg.from ?? "別のPC";
  console.log("受信:", from, msg.text);

  // 自分のクリップボード監視が二重に反応しないようにしてから書き込む
  markHandled(msg.text.trim());
  await writeText(msg.text);
  await notify(`${from} から受信`, msg.text.slice(0, 100));

  // URLなら開く
  if (/^https?:\/\/\S+$/.test(msg.text.trim())) {
    try {
      await openUrl(msg.text.trim());
    } catch (e) {
      console.error("ブラウザ起動エラー:", e);
    }
  }
}

// ---------- 起動 ----------
const unlisteners: Array<() => void> = [];

async function init() {
  myName = await invoke<string>("get_device_name");
  $me.textContent = `このPC: ${myName}`;

  await startListening();
  console.log("クリップボード監視エンジンが起動しました");
  unlisteners.push(await onTextUpdate(handleClipboardText));

  unlisteners.push(
    await listen<DeviceInfo>("device-found", (event) => {
      console.log("デバイス発見:", event.payload);
      connectToPeer(event.payload);
    }),
  );

  unlisteners.push(
    await listen<string>("device-lost", (event) => {
      console.log("デバイス消失:", event.payload);
      peers.get(event.payload)?.ws?.close();
      peers.delete(event.payload);
      renderDevices();
    }),
  );

  unlisteners.push(
    await listen<string>("ws-message", (event) => handleIncoming(event.payload)),
  );

  renderDevices();
}

init().catch(console.error);

// ホットリロード時にリスナー・接続を解除（二重登録防止）
if (import.meta.hot) {
  import.meta.hot.dispose(() => {
    unlisteners.forEach((fn) => fn());
    peers.forEach((p) => p.ws?.close());
    peers.clear();
  });
}