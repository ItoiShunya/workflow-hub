import { listen } from "@tauri-apps/api/event";
import { openUrl } from "@tauri-apps/plugin-opener";
import {
  isPermissionGranted,
  requestPermission,
  sendNotification,
} from "@tauri-apps/plugin-notification";
import { onTextUpdate, startListening } from "tauri-plugin-clipboard-api";

console.log("システムの監視を開始しました...");

// ---------- 通知 ----------
async function notify(title: string, body: string) {
  let granted = await isPermissionGranted();
  if (!granted) granted = (await requestPermission()) === "granted";
  if (granted) sendNotification({ title, body });
}

// ---------- クリップボード監視（URLは自動で開く／文字列は通知） ----------
let lastText = "";
let lastTime = 0;

async function handleClipboardText(raw: string) {
  const text = raw.trim();
  const now = Date.now();
  if (!text || (text === lastText && now - lastTime < 1000)) return;
  lastText = text;
  lastTime = now;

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

// ---------- 発見した相手とのWebSocket接続 ----------
type DeviceInfo = {
  name: string;
  addrs: string[];
  port: number;
  initiator: boolean;
};

const peers = new Map<string, WebSocket>(); // key = mDNSのフルネーム

function connectToPeer(device: DeviceInfo) {
  if (!device.initiator) return; // 接続は片方（名前が小さい側）だけが行う
  if (peers.has(device.name)) return; // 接続済み／接続中
  if (device.addrs.length === 0) return;

  const url = `ws://${device.addrs[0]}:${device.port}/ws`;
  console.log("接続を試みます:", url);

  const ws = new WebSocket(url);
  peers.set(device.name, ws);

  ws.onopen = () => {
    console.log("接続成功:", device.name);
    ws.send(JSON.stringify({ type: "ping", at: Date.now() }));
  };
  ws.onmessage = (e) => {
    console.log("受信:", device.name, e.data);
  };
  ws.onerror = (e) => {
    console.error("WebSocketエラー:", device.name, e);
  };
  ws.onclose = () => {
    console.log("切断:", device.name);
    peers.delete(device.name); // 再発見時に再接続できるようにする
  };
}

// 接続中の全相手にメッセージを送る（次のステップで使う）
export function sendToPeers(payload: unknown) {
  const msg = JSON.stringify(payload);
  for (const ws of peers.values()) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

// ---------- 起動 ----------
const unlisteners: Array<() => void> = [];

async function init() {
  await startListening();
  console.log("クリップボード監視エンジンが起動しました");

  unlisteners.push(await onTextUpdate(handleClipboardText));

  // mDNSで相手を発見
  unlisteners.push(
    await listen<DeviceInfo>("device-found", (event) => {
      console.log("デバイス発見:", event.payload);
      connectToPeer(event.payload);
    }),
  );

  // 相手がmDNSから消えた
  unlisteners.push(
    await listen<string>("device-lost", (event) => {
      console.log("デバイス消失:", event.payload);
      peers.get(event.payload)?.close();
      peers.delete(event.payload);
    }),
  );

  // 自分のサーバーで受信したメッセージ（相手から接続してきた場合）
  unlisteners.push(
    await listen<string>("ws-message", (event) => {
      console.log("サーバー受信:", event.payload);
    }),
  );
}

init().catch(console.error);

// ホットリロード時にリスナー・接続を解除（二重登録防止）
if (import.meta.hot) {
  import.meta.hot.dispose(() => {
    unlisteners.forEach((fn) => fn());
    peers.forEach((ws) => ws.close());
    peers.clear();
  });
}