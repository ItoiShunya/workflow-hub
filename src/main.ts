import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import { getCurrentWebview } from "@tauri-apps/api/webview";
import { getCurrentWindow } from "@tauri-apps/api/window";
import { disable, enable, isEnabled } from "@tauri-apps/plugin-autostart";
import { openUrl, revealItemInDir } from "@tauri-apps/plugin-opener";
import {
  isPermissionGranted,
  requestPermission,
  sendNotification,
} from "@tauri-apps/plugin-notification";
import { readText, writeText } from "tauri-plugin-clipboard-api";

console.log("システムの監視を開始しました...");

// ---------- 画面の部品 ----------
const $text = document.getElementById("text") as HTMLTextAreaElement;
const $files = document.getElementById("files") as HTMLDivElement;
const $clear = document.getElementById("clear") as HTMLButtonElement;
const $devices = document.getElementById("devices") as HTMLUListElement;
const $empty = document.getElementById("empty") as HTMLDivElement;
const $log = document.getElementById("log") as HTMLDivElement;
const $me = document.getElementById("me") as HTMLDivElement;
const $auto = document.getElementById("auto") as HTMLInputElement;
const $autostart = document.getElementById("autostart") as HTMLInputElement;
const $pairsSection = document.getElementById("pairs-section") as HTMLElement;
const $pairs = document.getElementById("pairs") as HTMLDivElement;
const $inboxSection = document.getElementById("inbox-section") as HTMLElement;
const $inbox = document.getElementById("inbox") as HTMLDivElement;
const $receivedSection = document.getElementById("received-section") as HTMLElement;
const $received = document.getElementById("received") as HTMLDivElement;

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

// ---------- 設定の保存 ----------
const TRUST_KEY = "workflowhub.trusted";
const AUTO_KEY = "workflowhub.autoAccept";

function loadTrusted(): Record<string, string> {
  try {
    return JSON.parse(localStorage.getItem(TRUST_KEY) ?? "{}");
  } catch {
    return {};
  }
}
const trusted: Record<string, string> = loadTrusted();
// 旧バージョン（ホスト名をキーにしていた頃）のペア情報は使えないので捨てる。必要なら、ペアリングし直す
for (const k of Object.keys(trusted)) {
  if (!/^wh-[0-9a-f]{12}$/.test(k)) delete trusted[k];
}

// 相手の表示名（ID → ホスト名）。画面や通知では、IDではなく名前を出す。
// オフラインの相手も名前で出せるよう、保存しておく
const NAMES_KEY = "workflowhub.names";
function loadNames(): Record<string, string> {
  try {
    return JSON.parse(localStorage.getItem(NAMES_KEY) ?? "{}");
  } catch {
    return {};
  }
}
const names: Record<string, string> = loadNames();

function rememberName(id: string, display: string) {
  if (!display || names[id] === display) return;
  names[id] = display;
  try {
    localStorage.setItem(NAMES_KEY, JSON.stringify(names));
  } catch {
    /* 保存できなくても動作には影響しない */
  }
}

// IDから表示名を引く。同じ名前の端末が複数あるときは、IDの末尾4文字を添えて区別する
function labelOf(id: string): string {
  const n = names[id];
  if (!n) return id;
  const dup = Object.entries(names).some(([k, v]) => k !== id && v === n);
  return dup ? `${n} (${id.slice(-4)})` : n;
}

// ペア済み一覧を保存し、Rust側（ファイル受信の認証）にも同期する
function saveTrusted() {
  try {
    localStorage.setItem(TRUST_KEY, JSON.stringify(trusted));
  } catch (e) {
    console.warn("ペア情報を保存できませんでした:", e);
  }
  syncTrusted();
}
function syncTrusted() {
  invoke("set_trusted", { map: trusted }).catch(console.error);
}

function loadAuto(): boolean {
  try {
    return localStorage.getItem(AUTO_KEY) !== "false"; // 初期値はオン
  } catch {
    return true;
  }
}
let autoAccept = loadAuto();
$auto.checked = autoAccept;
$auto.onchange = () => {
  autoAccept = $auto.checked;
  try {
    localStorage.setItem(AUTO_KEY, String(autoAccept));
  } catch {
    /* 保存できなくても動作には影響しない */
  }
};

// ---------- URL判定 ----------
function isUrl(text: string) {
  return /^https?:\/\/\S+$/.test(text.trim());
}

// ---------- デバイス管理 ----------
// name は mDNSのフルネーム（「wh-xxxx._workflowhub._tcp.local.」）、display は相手のホスト名
type DeviceInfo = { name: string; display?: string; addrs: string[]; port: number };
type Peer = { info: DeviceInfo; ws: WebSocket | null };

const peers = new Map<string, Peer>(); // key = mDNSのフルネーム
let myName = ""; // 自分のID（メッセージの送り主として使う）
let myDisplay = ""; // 自分の表示名

// 「wh-1a2b3c4d5e6f._workflowhub._tcp.local.」→「wh-1a2b3c4d5e6f」（= 相手のID）
function shortName(fullname: string) {
  return fullname.split(".")[0];
}

function findPeer(name: string): Peer | null {
  for (const [key, peer] of peers) {
    if (shortName(key) === name) return peer;
  }
  return null;
}

function findPeerWs(name: string): WebSocket | null {
  const ws = findPeer(name)?.ws;
  return ws && ws.readyState === WebSocket.OPEN ? ws : null;
}

// 切断されたとき、間隔を空けながら再接続する（3秒→6秒→…→最大60秒）。
// つながっている間は何もしないので、待機中の負荷はない。
const retryCount = new Map<string, number>();
const retryTimers = new Map<string, number>();

function scheduleRetry(info: DeviceInfo) {
  if (retryTimers.has(info.name)) return;
  const n = retryCount.get(info.name) ?? 0;
  retryCount.set(info.name, n + 1);
  const delay = Math.min(60_000, 3_000 * 2 ** n);
  const t = window.setTimeout(() => {
    retryTimers.delete(info.name);
    // 相手のIPが変わっている場合に備えて、最新の情報で接続し直す
    const latest = peers.get(info.name)?.info;
    if (latest) connectToPeer(latest);
  }, delay);
  retryTimers.set(info.name, t);
}

function cancelRetry(name: string) {
  const t = retryTimers.get(name);
  if (t !== undefined) window.clearTimeout(t);
  retryTimers.delete(name);
  retryCount.delete(name);
}

// 相手のサーバーへ自分から接続する。双方が互いに接続し合う
function connectToPeer(info: DeviceInfo) {
  rememberName(shortName(info.name), info.display ?? "");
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
    retryCount.delete(info.name);
    render();
  };
  ws.onerror = (e) => console.error("WebSocketエラー:", info.name, e);
  ws.onclose = () => {
    console.log("切断:", info.name);
    if (peers.get(info.name)?.ws === ws) peer.ws = null;
    if (peers.has(info.name)) scheduleRetry(info);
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

// ---------- 文章の送信と、届いたかの確認 ----------
// 送ったあと、相手が「受け取った」と返事をしたかを確認する
// （接続が実は切れていても、send() だけでは分からないため）
type SendResult = "ok" | "unconfirmed" | "failed";
const pendingAcks = new Map<string, () => void>();

function sendTextWithAck(
  name: string,
  token: string,
  text: string,
  id: string = randomHex(8),
): Promise<SendResult> {
  return new Promise((resolve) => {
    const timer = window.setTimeout(() => {
      pendingAcks.delete(id);
      resolve("unconfirmed");
    }, 3000);
    pendingAcks.set(id, () => {
      window.clearTimeout(timer);
      pendingAcks.delete(id);
      resolve("ok");
    });
    if (!sendTo(name, { type: "text", token, text, id })) {
      window.clearTimeout(timer);
      pendingAcks.delete(id);
      resolve("failed");
    }
  });
}

// 接続を作り直す。長時間の放置などで、見かけ上は「つながっている」のに実際は切れている接続を捨てる。
// 作り直した接続が開くまで待ち、開けば true を返す（イベントで待つので、ウィンドウを隠していても遅くならない）
async function reconnect(name: string): Promise<boolean> {
  const peer = findPeer(name);
  if (!peer) return false;
  const info = peer.info;
  cancelRetry(info.name);

  const old = peer.ws;
  if (old) {
    // 切れた接続は close() しても反応が返らないことがあるので、イベントを外して捨てる
    old.onopen = old.onerror = old.onclose = null;
    old.close();
    peer.ws = null;
  }
  connectToPeer(info);

  const ws = findPeer(name)?.ws;
  if (!ws) return false;
  return new Promise((resolve) => {
    const t = window.setTimeout(() => resolve(false), 3000);
    ws.addEventListener(
      "open",
      () => {
        window.clearTimeout(t);
        resolve(true);
      },
      { once: true },
    );
    ws.addEventListener(
      "close",
      () => {
        window.clearTimeout(t);
        resolve(false);
      },
      { once: true },
    );
  });
}

// 返事（ack）がなければ、接続が切れている可能性が高い。接続を作り直して、1回だけ送り直す。
// 同じIDで送り直すので、最初のも届いていた場合でも、受信側は1回しか処理しない
async function sendTextReliably(name: string, token: string, text: string): Promise<SendResult> {
  const id = randomHex(8);
  const first = await sendTextWithAck(name, token, text, id);
  if (first !== "unconfirmed") return first;

  showLog("返事がないので、接続を作り直して送り直します…");
  if (!(await reconnect(name))) return "unconfirmed";
  return sendTextWithAck(name, token, text, id);
}

// 再送で同じ文章が2回届いても、1回しか処理しないよう、直近の送信IDを覚えておく
const seenIds: string[] = [];
function alreadySeen(id: string): boolean {
  if (seenIds.includes(id)) return true;
  seenIds.push(id);
  if (seenIds.length > 50) seenIds.shift();
  return false;
}

// ---------- ペアリング ----------
const PAIR_TTL_MS = 60_000;
const MAX_ATTEMPTS = 3;
// ペアリング要求の連打・総当たり対策
const PAIR_REQUEST_COOLDOWN_MS = 10_000;
const PAIR_BLOCK_MS = 5 * 60_000;
let lastPairRequestAt = 0;
let pairBlockedUntil = 0;

type IncomingPair = { code: string; attempts: number; timer: number };
const incomingPairs = new Map<string, IncomingPair>();

type OutgoingPair = { timer: number };
const outgoingPairs = new Map<string, OutgoingPair>();
const codeDrafts = new Map<string, string>();

function startPairing(name: string) {
  if (!sendTo(name, { type: "pair-request" })) return;
  cancelOutgoing(name);
  const timer = window.setTimeout(() => {
    outgoingPairs.delete(name);
    showLog(`${labelOf(name)} とのペアリングがタイムアウトしました`);
    render();
  }, PAIR_TTL_MS);
  outgoingPairs.set(name, { timer });
  showLog(`${labelOf(name)} の画面に表示されるコードを入力してください`);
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
  showLog(`${labelOf(name)} のペアを解除しました`);
  render();
}

// ---------- 送るファイルの選択（ドラッグ&ドロップ） ----------
const selectedFiles: string[] = [];

function baseName(path: string) {
  return path.split(/[\\/]/).pop() ?? path;
}

function addFiles(paths: string[]) {
  for (const p of paths) {
    if (!selectedFiles.includes(p)) selectedFiles.push(p);
  }
  render();
}

$clear.onclick = () => {
  $text.value = "";
  selectedFiles.length = 0;
  showLog("");
  render();
};

// ---------- 送信（テキスト＋ファイル） ----------
let sending = false;

async function sendAll(name: string) {
  if (sending) return;
  const text = $text.value.trim();
  if (!text && selectedFiles.length === 0) {
    showLog("送る内容を入力するか、ファイルをドロップしてください");
    return;
  }
  const token = trusted[name];
  const info = findPeer(name)?.info;
  if (!token || !info || info.addrs.length === 0) {
    showLog("先にペアリングしてください（または相手と接続されていません）");
    return;
  }

  sending = true;
  render();
  try {
    let textResult: SendResult = "ok";
    if (text) {
      textResult = await sendTextReliably(name, token, text);
      if (textResult === "failed") return; // 接続されていない（理由は sendTo が表示済み）
    }

    for (const path of [...selectedFiles]) {
      showLog(`${baseName(path)} を送信中…`);
      await invoke("send_file", {
        path,
        addr: info.addrs[0],
        port: info.port,
        from: myName,
        token,
      });
    }

    if (textResult === "unconfirmed") {
      // 届いたか確認できなかったときは、入力を残して、もう一度送れるようにする
      showLog(`${labelOf(name)} に送りましたが、文章が届いたか確認できませんでした。相手の画面を確認してください`);
    } else {
      showLog(`${labelOf(name)} に送りました`);
      $text.value = "";
      selectedFiles.length = 0;
    }
  } catch (e) {
    showLog(`送信に失敗しました: ${e}`);
  } finally {
    sending = false;
    render();
  }
}

// ---------- 受信箱（自動受け取りをオフにしたときの確認待ち） ----------
type InboxItem = { id: string; from: string; text: string };
const inbox: InboxItem[] = [];

// テキストを自分のクリップボードに入れる（URLなら開く）
async function deliverText(text: string, open: boolean) {
  await writeText(text);
  if (open && isUrl(text)) {
    try {
      await openUrl(text.trim());
    } catch (e) {
      console.error("ブラウザ起動エラー:", e);
    }
  }
}

async function acceptItem(item: InboxItem, open: boolean) {
  await deliverText(item.text, open);
  removeItem(item.id);
  showLog(open ? "URLを開きました" : "クリップボードにコピーしました");
}

function removeItem(id: string) {
  const i = inbox.findIndex((x) => x.id === id);
  if (i >= 0) inbox.splice(i, 1);
  render();
}

// ---------- 受信したファイルの一覧 ----------
type ReceivedFile = { id: string; from: string; name: string; path: string; size: number };
const receivedFiles: ReceivedFile[] = [];

function formatSize(bytes: number) {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / 1024 / 1024).toFixed(1)} MB`;
  return `${(bytes / 1024 / 1024 / 1024).toFixed(2)} GB`;
}

async function handleFileReceived(f: { from: string; name: string; path: string; size: number }) {
  console.log("ファイル受信:", f);
  receivedFiles.unshift({ id: randomHex(8), ...f });
  if (receivedFiles.length > 20) receivedFiles.length = 20;
  render();
  await notify(`${labelOf(f.from)} からファイルを受信`,`${f.name}（${formatSize(f.size)}）`);
}

// ---------- メッセージ受信 ----------
type Msg = {
  type?: string;
  from?: string;
  token?: string;
  code?: string;
  text?: string;
  reason?: string;
  retry?: boolean;
  id?: string;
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
      const now = Date.now();
      if (now < pairBlockedUntil || now - lastPairRequestAt < PAIR_REQUEST_COOLDOWN_MS) {
        sendTo(from, { type: "pair-fail", reason: "しばらくしてからもう一度試してください" });
        break;
      }
      lastPairRequestAt = now;
      clearIncoming(from);
      const code = randomCode();
      const timer = window.setTimeout(() => {
        incomingPairs.delete(from);
        render();
      }, PAIR_TTL_MS);
      incomingPairs.set(from, { code, attempts: 0, timer });
      render();
      await notify("ペアリングの要求", `${labelOf(from)} がペアリングを求めています`);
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
        // 返事を送れたときだけ保存する（送れないと、片方だけがペア済みになってしまうため）
        if (!sendTo(from, { type: "pair-accept", token })) {
          showLog(`${labelOf(from)} に返事を送れず、ペアリングできませんでした。接続を確認してやり直してください`);
          render();
          break;
        }
        trusted[from] = token;
        saveTrusted();
        clearIncoming(from);
        showLog(`${labelOf(from)} とペアリングしました`);
      } else {
        p.attempts += 1;
        const retry = p.attempts < MAX_ATTEMPTS;
        if (!retry) {
          clearIncoming(from);
          // 総当たり対策：しばらく、新しいペアリング要求を受け付けない
          pairBlockedUntil = Date.now() + PAIR_BLOCK_MS;
        }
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
      showLog(`${labelOf(from)} とペアリングしました`);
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
      showLog(`${labelOf(from)} がペアリングを拒否しました`);
      render();
      break;
    }

    case "unpair": {
      if (trusted[from] && msg.token === trusted[from]) {
        delete trusted[from];
        saveTrusted();
        showLog(`${labelOf(from)} がペアを解除しました`);
        render();
      }
      break;
    }

    case "ack": {
      if (typeof msg.id === "string") pendingAcks.get(msg.id)?.();
      break;
    }

    case "text": {
      // ペア済みで、トークンが一致する相手だけ受け付ける
      if (!trusted[from] || msg.token !== trusted[from] || !msg.text) {
        console.warn("未ペアリングの相手からのメッセージを無視しました:", from);
        break;
      }
      // 「受け取った」と送信側へ返事をする
      if (typeof msg.id === "string") {
        sendTo(from, { type: "ack", id: msg.id });
        if (alreadySeen(msg.id)) break; // 再送で2回届いたものは、返事だけして処理しない
      }
      if (autoAccept) {
        await deliverText(msg.text, true);
        showLog(`${labelOf(from)} から受け取りました`);
        await notify(`${labelOf(from)} から受信`, msg.text.slice(0, 100));
      } else {
        inbox.push({ id: randomHex(8), from, text: msg.text });
        render();
        await notify(`${labelOf(from)} から受信`, msg.text.slice(0, 100));
        await bringToFront();
      }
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

function renderFiles() {
  $files.innerHTML = "";
  for (const path of selectedFiles) {
    const row = document.createElement("div");
    row.className = "row";
    const name = document.createElement("span");
    name.className = "name";
    name.textContent = `📎 ${baseName(path)}`;
    row.append(
      name,
      button("外す", () => {
        selectedFiles.splice(selectedFiles.indexOf(path), 1);
        render();
      }),
    );
    $files.append(row);
  }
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
    label.textContent = labelOf(name);
    if (paired) {
      const tag = document.createElement("span");
      tag.className = "tag";
      tag.textContent = "ペア済み";
      label.append(tag);
    }

    li.append(dot, label);

    if (paired) {
      li.append(
        button("送る", () => sendAll(name), !connected || sending),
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
    title.textContent = `${labelOf(name)} がペアリングを求めています。相手の画面に、次のコードを入力してください。`;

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
    title.textContent = `${labelOf(item.from)} から受信`;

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

function renderReceived() {
  $received.innerHTML = "";
  $receivedSection.hidden = receivedFiles.length === 0;

  for (const f of receivedFiles) {
    const box = document.createElement("div");
    box.className = "card";

    const title = document.createElement("div");
    title.textContent = `${labelOf(f.from)} から:${f.name}（${formatSize(f.size)}）`;

    const actions = document.createElement("div");
    actions.className = "actions";
    actions.append(
      button("場所を開く", () => {
        revealItemInDir(f.path).catch((e) => showLog(`開けませんでした: ${e}`));
      }),
      button("一覧から消す", () => {
        const i = receivedFiles.findIndex((x) => x.id === f.id);
        if (i >= 0) receivedFiles.splice(i, 1);
        render();
      }),
    );

    box.append(title, actions);
    $received.append(box);
  }
}

function render() {
  renderFiles();
  renderDevices();
  renderPairRequests();
  renderInbox();
  renderReceived();
}

// ---------- 画面を開かずに送る（トレイ／ショートカット） ----------
async function sendClipboardToPeer() {
  let text = "";
  try {
    text = ((await readText()) ?? "").trim();
  } catch {
    /* 画像など、テキスト以外のときは空として扱う */
  }
  if (!text) {
    await notify("送れません", "クリップボードにテキストがありません");
    return;
  }

  // ペア済みで、いま接続できている相手
  const targets: string[] = [];
  for (const [key, peer] of peers) {
    const name = shortName(key);
    if (trusted[name] && peer.ws?.readyState === WebSocket.OPEN) targets.push(name);
  }

  if (targets.length === 0) {
    await notify("送れません", "接続中のペア済みの相手がいません");
    return;
  }
  if (targets.length > 1) {
    // 相手が複数のときは、画面で選んでもらう
    $text.value = text;
    showLog("送り先を選んでください");
    await bringToFront();
    return;
  }

  const name = targets[0];
  const result = await sendTextReliably(name, trusted[name], text);
  if (result === "ok") {
    await notify("届きました", `${labelOf(name)} に届きました`);
  } else if (result === "unconfirmed") {
    await notify("送りました（未確認）", `${labelOf(name)} に送りましたが、届いたか確認できませんでした`);
  } else {
    await notify("送れません", `${labelOf(name)} と接続されていません`);
  }
}

// ---------- 起動 ----------
const unlisteners: Array<() => void> = [];

async function init() {
  const me = await invoke<{ id: string; name: string }>("get_identity");
  myName = me.id;
  myDisplay = me.name;
  $me.textContent = `このPC: ${myDisplay}`;
  syncTrusted(); // 保存済みのペア情報をRust側へ渡す

  // PC起動時の自動起動の設定
  try {
    $autostart.checked = await isEnabled();
  } catch (e) {
    console.warn("自動起動の状態を取得できませんでした:", e);
  }
  $autostart.onchange = async () => {
    const want = $autostart.checked;
    try {
      if (want) await enable();
      else await disable();
      showLog(want ? "PC起動時に自動で起動します" : "自動起動をやめました");
    } catch (e) {
      $autostart.checked = !want; // 失敗したら元に戻す
      showLog(`自動起動の設定に失敗しました: ${e}`);
    }
  };

  unlisteners.push(
    await listen<DeviceInfo>("device-found", (event) => {
      console.log("デバイス発見:", event.payload);
      connectToPeer(event.payload);
    }),
  );

  unlisteners.push(
    await listen<string>("device-lost", (event) => {
      console.log("デバイス消失:", event.payload);
      cancelRetry(event.payload);
      peers.get(event.payload)?.ws?.close();
      peers.delete(event.payload);
      render();
    }),
  );

  unlisteners.push(
    await listen<string>("ws-message", (event) => handleIncoming(event.payload)),
  );

  unlisteners.push(
    await listen<{ from: string; name: string; path: string; size: number }>(
      "file-received",
      (event) => handleFileReceived(event.payload),
    ),
  );

  unlisteners.push(
    await listen<{ name: string; sent: number; size: number }>(
      "send-progress",
      (event) => {
        const { name, sent, size } = event.payload;
        const pct = size > 0 ? Math.min(100, Math.floor((sent / size) * 100)) : 100;
        showLog(`${name} を送信中… ${pct}%`);
      },
    ),
  );

  // トレイのメニュー／ショートカットからの「クリップボードを送る」
  unlisteners.push(
    await listen("send-clipboard", () => {
      sendClipboardToPeer().catch(console.error);
    }),
  );

  // ファイルのドラッグ&ドロップ
  unlisteners.push(
    await getCurrentWebview().onDragDropEvent((event) => {
      const p = event.payload;
      if (p.type === "enter" || p.type === "over") {
        document.body.classList.add("dragging");
      } else if (p.type === "drop") {
        document.body.classList.remove("dragging");
        addFiles(p.paths);
      } else {
        document.body.classList.remove("dragging");
      }
    }),
  );

  // 画面の準備前に見つかったデバイスを取りこぼさないよう、起動時に1回だけ
  // Rust側の一覧を取得する（定期的な確認はしない）
  try {
    const found = await invoke<DeviceInfo[]>("get_devices");
    found.forEach(connectToPeer);
  } catch (e) {
    console.warn("デバイス一覧を取得できませんでした:", e);
  }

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