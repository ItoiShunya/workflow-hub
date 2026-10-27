use futures_util::{SinkExt, StreamExt};
use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use std::thread;
use tauri::{AppHandle, Emitter};
use warp::ws::{Message, WebSocket};
use warp::Filter;

const PORT: u16 = 48500; // macOSのAirPlay(5000)と衝突しない番号
const SERVICE_TYPE: &str = "_workflowhub._tcp.local."; // WebSocketはTCP

// ホスト名をmDNS向けに安全な文字列へ
fn device_name() -> String {
    gethostname::gethostname()
        .to_string_lossy()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' { c } else { '-' })
        .collect()
}

// フロントエンドから自分のデバイス名を取得する
#[tauri::command]
fn get_device_name() -> String {
    device_name()
}

// --- mDNS（デバイス発見）の処理 ---
fn setup_mdns(app: AppHandle, name: String) {
    thread::spawn(move || {
        let mdns = ServiceDaemon::new().expect("mDNSの起動に失敗");

        let ip = local_ip_address::local_ip()
            .expect("ローカルIPの取得に失敗")
            .to_string();
        let host = format!("{}.local.", name);

        let my_service = ServiceInfo::new(SERVICE_TYPE, &name, &host, ip.as_str(), PORT, None)
            .expect("ServiceInfoの作成に失敗");
        let my_fullname = my_service.get_fullname().to_string();
        mdns.register(my_service).expect("mDNS登録に失敗");

        let receiver = mdns.browse(SERVICE_TYPE).expect("検索に失敗");
        while let Ok(event) = receiver.recv() {
            match event {
                ServiceEvent::ServiceResolved(info) => {
                    let fullname = info.get_fullname().to_string();
                    if fullname == my_fullname {
                        continue; // 自分自身は無視
                    }
                    // IPv4のみ使う
                    let addrs: Vec<String> = info
                        .get_addresses()
                        .iter()
                        .map(|a| a.to_string())
                        .filter(|a| !a.contains(':'))
                        .collect();
                    let _ = app.emit(
                        "device-found",
                        serde_json::json!({
                            "name": fullname,
                            "addrs": addrs,
                            "port": info.get_port(),
                            // 双方が接続し合わないよう、名前が小さい側だけ接続する
                            "initiator": my_fullname < fullname,
                        }),
                    );
                }
                ServiceEvent::ServiceRemoved(_, fullname) => {
                    let _ = app.emit("device-lost", fullname);
                }
                _ => {}
            }
        }
    });
}

// --- WebSocketサーバーの処理（受信側） ---
async fn handle_connection(websocket: WebSocket, app: AppHandle, name: String) {
    let (mut tx, mut rx) = websocket.split();

    let hello = serde_json::json!({ "type": "hello", "name": name }).to_string();
    let _ = tx.send(Message::text(hello)).await;

    while let Some(result) = rx.next().await {
        match result {
            Ok(msg) => {
                if let Ok(text) = msg.to_str() {
                    let _ = app.emit("ws-message", text.to_string());
                }
            }
            Err(e) => {
                eprintln!("WebSocketエラー: {e}");
                break;
            }
        }
    }
    println!("WebSocket: 接続が切れました");
}

fn setup_websocket(app: AppHandle, name: String) {
    tauri::async_runtime::spawn(async move {
        let ws_route = warp::path("ws").and(warp::ws()).map(move |ws: warp::ws::Ws| {
            let app = app.clone();
            let name = name.clone();
            ws.on_upgrade(move |websocket| handle_connection(websocket, app, name))
        });
        warp::serve(ws_route).run(([0, 0, 0, 0], PORT)).await;
    });
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_clipboard::init())
        .plugin(tauri_plugin_notification::init())
        .invoke_handler(tauri::generate_handler![get_device_name])
        .setup(|app| {
            let name = device_name();
            setup_mdns(app.handle().clone(), name.clone());
            setup_websocket(app.handle().clone(), name);
            Ok(())
        })
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}