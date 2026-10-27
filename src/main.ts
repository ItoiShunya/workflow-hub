import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import { getCurrentWindow } from "@tauri-apps/api/window";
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
const $pairsSection = document.getElementById("pairs-section") as HTMLElement;
const $pairs = document.getElementById("pairs") as HTMLDivElement;
const $inboxSection = document.getElementById("inbox-section") as HTMLElement;
const $inbox = document.getElementById("inbox") as HTMLDivElement;

function showLog(msg: string) {
  $log.textContent = msg;
}

// ---------- 通知・ウィンドウ ----------
async function notify(title: string, body: string) {
  let granted = await isPermissionGranted();
  if (!granted) granted = (await requestPermission()) === "granted";
  if (granted) sendNotification({ title, body });
}

async function bringToFront() {
  try {
    const w = getCurrentWindow();
    await w.show();
    await w.unminimize();
    await w.setFocus();
  } catch (e) {
    console.warn("ウィンドウを前面に出せませんでした:", e);
  }
}

// ---------- 乱数 ----------
function randomHex(bytes: number) {
  const a = new Uint8Array(bytes);
  crypto.getRandomValues(a);
  return Array.from(a, (b) => b.toString(16).padStart(2, "0")).join("");
}
function randomCode() {
  const a = new Uint32Array(1);
  crypto.getRandomValues(a);
  return String(a[0] % 1000000).padStart(6, "0");
}

// ---------- ペア済みデバイスの保存（名前 → 共有トークン） ----------
const TRUST_KEY = "workflowhub.trusted";
function loadTrusted(): Record<string, string> {
  try {
    return JSON.parse(localStorage.getItem(TRUST_KEY) ?? "{}");
  } catch {
    return {};
  }
}
const trusted: Record<string, string> = loadTrusted();
function saveTrusted() {
  try {
    localStorage.setItem(TRUST_KEY, JSON.stringify(trusted));
  } catch (e) {
    console.warn("ペア情報を保存できませんでした:", e);
  }
}

// ---------- クリップボード監視（このPC内の処理） ----------
let lastText = "";
let lastTime = 0;

function markHandled(text: string) {
  lastText = text;
  lastTime = Date.now();
}

async function handleClipboardText(raw: string) {
  const text = raw.trim();
  if (!text || (text === lastText && Date.now() - lastTime < 1500)) return;
  markHandled(text);

  console.log("自動検知:", text);
  if (isUrl(text)) {
    try {
      await openUrl(text);
    } catch (e) {
      console.error("ブラウザ起動エラー:", e);
    }
  } else {
    await notify("クリップボード", text.slice(0, 100));
  }
}

function isUrl(text: string) {
  return /^https?:\/\/\S+$/.test(text.trim());
}

// ---------- デバイス管理 ----------
type DeviceInfo = { name: string; addrs: string[]; port: number };
type Peer = { info: DeviceInfo; ws: WebSocket | null };

const peers = new Map<string, Peer>(); // key = mDNSのフルネーム
let myName = "";

// 「PC-1._workflowhub._tcp.local.」→「PC-1」
function shortName(fullname: string) {
  return fullname.split(".")[0];
}

function findPeerWs(name: string): WebSocket | null {
  for (const [key, peer] of peers) {
    if (shortName(key) === name && peer.ws?.readyState === WebSocket.OPEN) {
      return peer.ws;
    }
  }
  return null;
}

// 相手のサーバーへ自分から接続する。双方が互いに接続し合う
function connectToPeer(info: DeviceInfo) {
  const existing = peers.get(info.name);
  if (existing?.ws && existing.ws.readyState <= WebSocket.OPEN) return;
  if (info.addrs.length === 0) return;

  const peer: Peer = { info, ws: null };
  peers.set(info.name, peer);

  const url = `ws://${info.addrs[0]}:${info.port}/ws`;
  console.log("接続を試みます:", url);
  const ws = new WebSocket(url);
  peer.ws = ws;

  ws.onopen = () => {
    console.log("接続成功:", info.name);
    render();
  };
  ws.onerror = (e) => console.error("WebSocketエラー:", info.name, e);
  ws.onclose = () => {
    console.log("切断:", info.name);
    if (peers.get(info.name)?.ws === ws) peer.ws = null;
    render();
  };
  render();
}

// 指定した名前の相手に送る（自分の名前を必ず付ける）
function sendTo(name: string, payload: Record<string, unknown>): boolean {
  const ws = findPeerWs(name);
  if (!ws) {
    showLog("接続されていません");
    return false;
  }
  ws.send(JSON.stringify({ ...payload, from: myName }));
  return true;
}

// ---------- ペアリング ----------
const PAIR_TTL_MS = 60_000;
const MAX_ATTEMPTS = 3;

// 受け取った側：相手に入力してもらうコードを表示中
type IncomingPair = { code: string; attempts: number; timer: number };
const incomingPairs = new Map<string, IncomingPair>();

// 要求した側：相手の画面のコード入力待ち
type OutgoingPair = { timer: number };
const outgoingPairs = new Map<string, OutgoingPair>();
const codeDrafts = new Map<string, string>();

function startPairing(name: string) {
  if (!sendTo(name, { type: "pair-request" })) return;
  cancelOutgoing(name);
  const timer = window.setTimeout(() => {
    outgoingPairs.delete(name);
    showLog(`${name} とのペアリングがタイムアウトしました`);
    render();
  }, PAIR_TTL_MS);
  outgoingPairs.set(name, { timer });
  showLog(`${name} の画面に表示されるコードを入力してください`);
  render();
}

function cancelOutgoing(name: string) {
  const p = outgoingPairs.get(name);
  if (p) window.clearTimeout(p.timer);
  outgoingPairs.delete(name);
  codeDrafts.delete(name);
}

function submitCode(name: string) {
  const code = (codeDrafts.get(name) ?? "").trim();
  if (!/^\d{6}$/.test(code)) {
    showLog("6桁の数字を入力してください");
    return;
  }
  sendTo(name, { type: "pair-confirm", code });
}

function clearIncoming(name: string) {
  const p = incomingPairs.get(name);
  if (p) window.clearTimeout(p.timer);
  incomingPairs.delete(name);
}

function rejectPairRequest(name: string) {
  clearIncoming(name);
  sendTo(name, { type: "pair-reject" });
  render();
}

function unpair(name: string) {
  const token = trusted[name];
  if (token) sendTo(name, { type: "unpair", token });
  delete trusted[name];
  saveTrusted();
  showLog(`${name} のペアを解除しました`);
  render();
}

// ---------- テキスト送信 ----------
function sendText(name: string) {
  const text = $text.value.trim();
  if (!text) {
    showLog("送る内容を入力してください");
    return;
  }
  const token = trusted[name];
  if (!token) {
    showLog("先にペアリングしてください");
    return;
  }
  if (sendTo(name, { type: "text", token, text })) {
    showLog(`${name} に送りました`);
  }
}

// ---------- 受信箱（確認待ち） ----------
type InboxItem = { id: string; from: string; text: string };
const inbox: InboxItem[] = [];

async function acceptItem(item: InboxItem, open: boolean) {
  markHandled(item.text.trim());
  await writeText(item.text);
  if (open && isUrl(item.text)) {
    try {
      await openUrl(item.text.trim());
    } catch (e) {
      console.error("ブラウザ起動エラー:", e);
    }
  }
  removeItem(item.id);
  showLog(open ? "URLを開きました" : "クリップボードにコピーしました");
}

function removeItem(id: string) {
  const i = inbox.findIndex((x) => x.id === id);
  if (i >= 0) inbox.splice(i, 1);
  render();
}

// ---------- 受信処理 ----------
type Msg = {
  type?: string;
  from?: string;
  token?: string;
  code?: string;
  text?: string;
  reason?: string;
  retry?: boolean;
};

async function handleIncoming(raw: string) {
  let msg: Msg;
  try {
    msg = JSON.parse(raw);
  } catch {
    return;
  }
  const from = msg.from;
  if (!from || typeof from !== "string" || from === myName) return;

  switch (msg.type) {
    case "pair-request": {
      clearIncoming(from);
      const code = randomCode();
      const timer = window.setTimeout(() => {
        incomingPairs.delete(from);
        render();
      }, PAIR_TTL_MS);
      incomingPairs.set(from, { code, attempts: 0, timer });
      render();
      await notify("ペアリングの要求", `${from} がペアリングを求めています`);
      await bringToFront();
      break;
    }

    case "pair-confirm": {
      const p = incomingPairs.get(from);
      if (!p) {
        sendTo(from, { type: "pair-fail", reason: "要求が無効か期限切れです" });
        break;
      }
      if (msg.code === p.code) {
        const token = randomHex(32);
        trusted[from] = token;
        saveTrusted();
        clearIncoming(from);
        sendTo(from, { type: "pair-accept", token });
        showLog(`${from} とペアリングしました`);
      } else {
        p.attempts += 1;
        const retry = p.attempts < MAX_ATTEMPTS;
        if (!retry) clearIncoming(from);
        sendTo(from, {
          type: "pair-fail",
          reason: retry ? "コードが違います" : "失敗が続いたため中止しました",
          retry,
        });
      }
      render();
      break;
    }

    case "pair-accept": {
      if (!outgoingPairs.has(from) || typeof msg.token !== "string") break;
      trusted[from] = msg.token;
      saveTrusted();
      cancelOutgoing(from);
      showLog(`${from} とペアリングしました`);
      render();
      break;
    }

    case "pair-fail": {
      if (!outgoingPairs.has(from)) break;
      if (!msg.retry) cancelOutgoing(from);
      showLog(msg.reason ?? "ペアリングに失敗しました");
      render();
      break;
    }

    case "pair-reject": {
      if (!outgoingPairs.has(from)) break;
      cancelOutgoing(from);
      showLog(`${from} がペアリングを拒否しました`);
      render();
      break;
    }

    case "unpair": {
      if (trusted[from] && msg.token === trusted[from]) {
        delete trusted[from];
        saveTrusted();
        showLog(`${from} がペアを解除しました`);
        render();
      }
      break;
    }

    case "text": {
      // ペア済みで、トークンが一致する相手だけ受け付ける
      if (!trusted[from] || msg.token !== trusted[from] || !msg.text) {
        console.warn("未ペアリングの相手からのメッセージを無視しました:", from);
        break;
      }
      inbox.push({ id: randomHex(8), from, text: msg.text });
      render();
      await notify(`${from} から受信`, msg.text.slice(0, 100));
      await bringToFront();
      break;
    }
  }
}

// ---------- 画面の描画 ----------
function button(label: string, onClick: () => void, disabled = false) {
  const b = document.createElement("button");
  b.textContent = label;
  b.disabled = disabled;
  b.onclick = onClick;
  return b;
}

function renderDevices() {
  $devices.innerHTML = "";
  $empty.style.display = peers.size === 0 ? "block" : "none";

  for (const [key, peer] of peers) {
    const name = shortName(key);
    const connected = peer.ws?.readyState === WebSocket.OPEN;
    const paired = !!trusted[name];

    const li = document.createElement("li");

    const dot = document.createElement("span");
    dot.className = "dot" + (connected ? "" : " off");

    const label = document.createElement("span");
    label.className = "name";
    label.textContent = name;
    if (paired) {
      const tag = document.createElement("span");
      tag.className = "tag";
      tag.textContent = "ペア済み";
      label.append(tag);
    }

    li.append(dot, label);

    if (paired) {
      li.append(
        button("送る", () => sendText(name), !connected),
        button("解除", () => unpair(name)),
      );
    } else if (outgoingPairs.has(name)) {
      const input = document.createElement("input");
      input.className = "code";
      input.inputMode = "numeric";
      input.maxLength = 6;
      input.placeholder = "6桁のコード";
      input.value = codeDrafts.get(name) ?? "";
      input.oninput = () => codeDrafts.set(name, input.value);
      input.onkeydown = (e) => {
        if (e.key === "Enter") submitCode(name);
      };
      li.append(
        input,
        button("確認", () => submitCode(name)),
        button("取消", () => {
          cancelOutgoing(name);
          render();
        }),
      );
    } else {
      li.append(button("ペアリング", () => startPairing(name), !connected));
    }

    $devices.append(li);
  }
}

function renderPairRequests() {
  $pairs.innerHTML = "";
  $pairsSection.hidden = incomingPairs.size === 0;

  for (const [name, p] of incomingPairs) {
    const box = document.createElement("div");
    box.className = "card";

    const title = document.createElement("div");
    title.textContent = `${name} がペアリングを求めています。相手の画面に、次のコードを入力してください。`;

    const code = document.createElement("div");
    code.className = "bigcode";
    code.textContent = p.code;

    box.append(title, code, button("拒否", () => rejectPairRequest(name)));
    $pairs.append(box);
  }
}

function renderInbox() {
  $inbox.innerHTML = "";
  $inboxSection.hidden = inbox.length === 0;

  for (const item of inbox) {
    const box = document.createElement("div");
    box.className = "card";

    const title = document.createElement("div");
    title.textContent = `${item.from} から受信`;

    const body = document.createElement("pre");
    body.textContent = item.text;

    const actions = document.createElement("div");
    actions.className = "actions";
    actions.append(button("コピーする", () => acceptItem(item, false)));
    if (isUrl(item.text)) {
      actions.append(button("開く", () => acceptItem(item, true)));
    }
    actions.append(button("破棄", () => removeItem(item.id)));

    box.append(title, body, actions);
    $inbox.append(box);
  }
}

function render() {
  renderDevices();
  renderPairRequests();
  renderInbox();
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
      render();
    }),
  );

  unlisteners.push(
    await listen<string>("ws-message", (event) => handleIncoming(event.payload)),
  );

  render();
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