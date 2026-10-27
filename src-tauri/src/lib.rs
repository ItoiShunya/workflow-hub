use futures_util::{SinkExt, Stream, StreamExt};
use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use percent_encoding::{percent_decode_str, utf8_percent_encode, NON_ALPHANUMERIC};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use tauri::{AppHandle, Emitter, Manager};
use tokio::io::AsyncWriteExt;
use tokio_util::io::ReaderStream;
use warp::http::StatusCode;
use warp::hyper::body::Buf;
use warp::ws::{Message, WebSocket};
use warp::Filter;

const PORT: u16 = 48500; // macOSのAirPlay(5000)と衝突しない番号
const SERVICE_TYPE: &str = "_workflowhub._tcp.local."; // WebSocketはTCP
const MAX_FILE_BYTES: u64 = 4 * 1024 * 1024 * 1024; // 1ファイルの上限 4GB

// ペア済みの相手（名前 → 共有トークン）。フロントエンドから同期される
type Trusted = Arc<Mutex<HashMap<String, String>>>;
struct TrustedState(Trusted);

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

// フロントエンドからペア済み一覧を受け取る（ファイル受信の認証に使う）
#[tauri::command]
fn set_trusted(state: tauri::State<'_, TrustedState>, map: HashMap<String, String>) {
    if let Ok(mut guard) = state.0.lock() {
        *guard = map;
    }
}

// ---------- ファイル送信（ディスクから直接ストリーム送信） ----------
#[tauri::command]
async fn send_file(
    app: AppHandle,
    path: String,
    addr: String,
    port: u16,
    from: String,
    token: String,
) -> Result<(), String> {
    let p = PathBuf::from(&path);
    let name = p
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("ファイル名が正しくありません")?
        .to_string();

    let file = tokio::fs::File::open(&p)
        .await
        .map_err(|e| format!("ファイルを開けません: {e}"))?;
    let meta = file.metadata().await.map_err(|e| e.to_string())?;
    if meta.is_dir() {
        return Err("フォルダは送れません（zipにまとめてください）".into());
    }
    let size = meta.len();
    if size > MAX_FILE_BYTES {
        return Err("ファイルが大きすぎます（上限4GB）".into());
    }

    let sent = Arc::new(AtomicU64::new(0));
    let app2 = app.clone();
    let name2 = name.clone();
    let stream = ReaderStream::with_capacity(file, 64 * 1024).map(move |chunk| {
        if let Ok(bytes) = &chunk {
            let n = bytes.len() as u64;
            let prev = sent.fetch_add(n, Ordering::Relaxed);
            let total = prev + n;
            // 0.5MBごとに進捗を通知
            if prev / 524_288 != total / 524_288 {
                let _ = app2.emit(
                    "send-progress",
                    serde_json::json!({ "name": name2, "sent": total, "size": size }),
                );
            }
        }
        chunk
    });

    let url = format!("http://{}:{}/upload", addr, port);
    let resp = reqwest::Client::new()
        .post(url)
        .header("x-from", from)
        .header("x-token", token)
        .header("x-filename", utf8_percent_encode(&name, NON_ALPHANUMERIC).to_string())
        .body(reqwest::Body::wrap_stream(stream))
        .send()
        .await
        .map_err(|e| format!("送信に失敗しました: {e}"))?;

    if !resp.status().is_success() {
        return Err(format!("相手が受け取れませんでした ({})", resp.status()));
    }
    Ok(())
}

// ---------- ファイル受信 ----------
fn sanitize_filename(raw: &str) -> String {
    let decoded = percent_decode_str(raw).decode_utf8_lossy().to_string();
    // パス区切りより後ろだけを使う（../ などによる別フォルダへの書き込みを防ぐ）
    let base = decoded.rsplit(|c| c == '/' || c == '\\').next().unwrap_or("");
    let cleaned: String = base
        .chars()
        .filter(|c| !c.is_control() && !"<>:\"|?*".contains(*c))
        .collect();
    let cleaned = cleaned.trim().trim_end_matches('.').trim().to_string();
    if cleaned.is_empty() {
        "file".to_string()
    } else {
        cleaned
    }
}

// 同名ファイルがあれば「名前 (1).拡張子」のようにずらす
fn unique_path(dir: &Path, name: &str) -> PathBuf {
    let first = dir.join(name);
    if !first.exists() {
        return first;
    }
    let path = Path::new(name);
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("file")
        .to_string();
    let ext = path.extension().and_then(|e| e.to_str()).map(|e| e.to_string());
    for i in 1..10_000 {
        let candidate = match &ext {
            Some(e) => format!("{stem} ({i}).{e}"),
            None => format!("{stem} ({i})"),
        };
        let p = dir.join(candidate);
        if !p.exists() {
            return p;
        }
    }
    dir.join(format!("{name}-{}", std::process::id()))
}

async fn receive_file<S, B>(
    from: String,
    token: String,
    raw_name: String,
    body: S,
    app: AppHandle,
    trusted: Trusted,
) -> warp::reply::WithStatus<String>
where
    S: Stream<Item = Result<B, warp::Error>> + Send + 'static,
    B: Buf,
{
    let reply = |status: StatusCode, msg: &str| warp::reply::with_status(msg.to_string(), status);

    // ペア済みで、トークンが一致する相手だけ受け付ける
    let authorized = trusted
        .lock()
        .ok()
        .and_then(|g| g.get(&from).cloned())
        .map_or(false, |t| t == token);
    if !authorized {
        return reply(StatusCode::UNAUTHORIZED, "unauthorized");
    }

    let dir = match app.path().download_dir() {
        Ok(d) => d.join("WorkflowHub"),
        Err(_) => return reply(StatusCode::INTERNAL_SERVER_ERROR, "no download dir"),
    };
    if tokio::fs::create_dir_all(&dir).await.is_err() {
        return reply(StatusCode::INTERNAL_SERVER_ERROR, "cannot create dir");
    }

    let name = sanitize_filename(&raw_name);
    let final_path = unique_path(&dir, &name);
    let tmp_path = PathBuf::from(format!("{}.part", final_path.display()));

    let mut file = match tokio::fs::File::create(&tmp_path).await {
        Ok(f) => f,
        Err(_) => return reply(StatusCode::INTERNAL_SERVER_ERROR, "cannot create file"),
    };

    let mut body = Box::pin(body);
    let mut total: u64 = 0;
    while let Some(chunk) = body.next().await {
        let mut chunk = match chunk {
            Ok(c) => c,
            Err(_) => {
                drop(file);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return reply(StatusCode::BAD_REQUEST, "read error");
            }
        };
        while chunk.has_remaining() {
            let n = chunk.chunk().len();
            total += n as u64;
            if total > MAX_FILE_BYTES {
                drop(file);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return reply(StatusCode::PAYLOAD_TOO_LARGE, "too large");
            }
            if file.write_all(chunk.chunk()).await.is_err() {
                drop(file);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return reply(StatusCode::INTERNAL_SERVER_ERROR, "write error");
            }
            chunk.advance(n);
        }
    }

    if file.flush().await.is_err() {
        drop(file);
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return reply(StatusCode::INTERNAL_SERVER_ERROR, "flush error");
    }
    drop(file);

    if tokio::fs::rename(&tmp_path, &final_path).await.is_err() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return reply(StatusCode::INTERNAL_SERVER_ERROR, "rename error");
    }

    let saved_name = final_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("")
        .to_string();
    let _ = app.emit(
        "file-received",
        serde_json::json!({
            "from": from,
            "name": saved_name,
            "path": final_path.to_string_lossy(),
            "size": total,
        }),
    );
    reply(StatusCode::OK, "ok")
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

// --- WebSocket（メッセージ）とHTTP（ファイル）のサーバー ---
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

fn setup_server(app: AppHandle, name: String, trusted: Trusted) {
    tauri::async_runtime::spawn(async move {
        let ws_app = app.clone();
        let ws_name = name.clone();
        let ws_route = warp::path("ws").and(warp::ws()).map(move |ws: warp::ws::Ws| {
            let app = ws_app.clone();
            let name = ws_name.clone();
            ws.on_upgrade(move |websocket| handle_connection(websocket, app, name))
        });

        let state = warp::any().map(move || (app.clone(), trusted.clone()));
        let upload_route = warp::path("upload")
            .and(warp::path::end())
            .and(warp::post())
            .and(warp::header::<String>("x-from"))
            .and(warp::header::<String>("x-token"))
            .and(warp::header::<String>("x-filename"))
            .and(warp::body::stream())
            .and(state)
            .then(
                |from: String, token: String, filename: String, body, (app, trusted): (AppHandle, Trusted)| async move {
                    receive_file(from, token, filename, body, app, trusted).await
                },
            );

        warp::serve(ws_route.or(upload_route))
            .run(([0, 0, 0, 0], PORT))
            .await;
    });
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_clipboard::init())
        .plugin(tauri_plugin_notification::init())
        .invoke_handler(tauri::generate_handler![
            get_device_name,
            set_trusted,
            send_file
        ])
        .setup(|app| {
            let trusted: Trusted = Arc::new(Mutex::new(HashMap::new()));
            app.manage(TrustedState(trusted.clone()));

            let name = device_name();
            setup_mdns(app.handle().clone(), name.clone());
            setup_server(app.handle().clone(), name, trusted);
            Ok(())
        })
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}