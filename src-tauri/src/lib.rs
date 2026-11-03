use futures_util::{SinkExt, Stream, StreamExt};
use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use percent_encoding::{percent_decode_str, utf8_percent_encode, NON_ALPHANUMERIC};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tauri::menu::{Menu, MenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::{AppHandle, Emitter, Manager, WindowEvent};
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

// 画面に表示する名前。macOSのホスト名は「xxx.local」のように末尾に付くことがあるので、
// 最初の「.」より前だけを使う。長すぎると mDNS のTXTに入らないので切る
fn display_name() -> String {
    let host = gethostname::gethostname().to_string_lossy().to_string();
    let short = host.split('.').next().unwrap_or(&host);
    short.chars().take(40).collect()
}

// 端末の識別子（初回起動時に作って保存する）。例: "wh-1a2b3c4d5e6f"
// mDNSの名前・ペア情報のキー・メッセージの送り主として使う。
// ホスト名は被ることがある（日本語名だと全部「-」になる等）ので、IDで区別する
const ID_FILE: &str = "device_id";

fn is_valid_id(s: &str) -> bool {
    s.len() == 15 && s.starts_with("wh-") && s[3..].chars().all(|c| c.is_ascii_hexdigit())
}

fn load_or_create_device_id(app: &tauri::App) -> String {
    let dir = app.path().app_data_dir().ok();
    if let Some(dir) = &dir {
        if let Ok(s) = std::fs::read_to_string(dir.join(ID_FILE)) {
            let s = s.trim().to_string();
            if is_valid_id(&s) {
                return s;
            }
        }
    }
    let id = format!("wh-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    if let Some(dir) = &dir {
        let _ = std::fs::create_dir_all(dir);
        if let Err(e) = std::fs::write(dir.join(ID_FILE), &id) {
            eprintln!("デバイスIDを保存できませんでした（次回起動時に変わります）: {e}");
        }
    }
    id
}

// 自分の情報（ID と表示名）
#[derive(Clone, serde::Serialize)]
struct Identity {
    id: String,
    name: String,
}
struct IdentityState(Identity);

// 発見済みのデバイス（画面の準備前に届いた通知を取りこぼさないために覚えておく）
type Discovered = Arc<Mutex<HashMap<String, serde_json::Value>>>;
struct DiscoveredState(Discovered);

#[tauri::command]
fn get_devices(state: tauri::State<'_, DiscoveredState>) -> Vec<serde_json::Value> {
    state
        .0
        .lock()
        .map(|g| g.values().cloned().collect())
        .unwrap_or_default()
}

// フロントエンドから自分のID・表示名を取得する
#[tauri::command]
fn get_identity(state: tauri::State<'_, IdentityState>) -> Identity {
    state.0.clone()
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
    // LAN内の通信なので、システムのプロキシは使わない。相手が応答しないときに固まらないよう、接続に期限を付ける
    let client = reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| format!("通信の準備に失敗しました: {e}"))?;
    let resp = client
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
fn setup_mdns(app: AppHandle, id: String, display: String, discovered: Discovered) {
    thread::spawn(move || {
        // リリース版は panic = "abort" のため、ここで panic するとアプリごと落ちる。
        // 失敗しても落とさず、成功するまで待って再試行する
        // （ログイン直後でWi-Fiがまだつながっていなくても動くようにするため）
        let mdns = loop {
            match ServiceDaemon::new() {
                Ok(d) => break d,
                Err(e) => {
                    eprintln!("mDNSの起動に失敗。再試行します: {e}");
                    thread::sleep(Duration::from_secs(5));
                }
            }
        };

        let ip = loop {
            match local_ip_address::local_ip() {
                Ok(ip) => break ip.to_string(),
                Err(e) => {
                    eprintln!("ローカルIPを取得できません。再試行します: {e}");
                    thread::sleep(Duration::from_secs(5));
                }
            }
        };
        let host = format!("{}.local.", id);

        // 表示名はTXTレコードに入れて相手に伝える（名前そのものはIDにする）
        let mut props: HashMap<String, String> = HashMap::new();
        props.insert("name".to_string(), display);

        let my_service = match ServiceInfo::new(SERVICE_TYPE, &id, &host, ip.as_str(), PORT, props)
        {
            Ok(s) => s,
            Err(e) => {
                eprintln!("ServiceInfoの作成に失敗: {e}");
                return;
            }
        };
        let my_fullname = my_service.get_fullname().to_string();
        if let Err(e) = mdns.register(my_service) {
            eprintln!("mDNS登録に失敗: {e}");
            return;
        }

        let receiver = match mdns.browse(SERVICE_TYPE) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("検索に失敗: {e}");
                return;
            }
        };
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
                    let display = info
                        .get_property_val_str("name")
                        .unwrap_or("")
                        .to_string();
                    let payload = serde_json::json!({
                        "name": fullname,
                        "display": display,
                        "addrs": addrs,
                        "port": info.get_port(),
                    });
                    if let Ok(mut g) = discovered.lock() {
                        g.insert(fullname.clone(), payload.clone());
                    }
                    let _ = app.emit("device-found", payload);
                }
                ServiceEvent::ServiceRemoved(_, fullname) => {
                    if let Ok(mut g) = discovered.lock() {
                        g.remove(&fullname);
                    }
                    let _ = app.emit("device-lost", fullname);
                }
                _ => {}
            }
        }
    });
}

// --- WebSocket（メッセージ）とHTTP（ファイル）のサーバー ---
// 接続の生存確認。一定間隔でpingを送り、相手（ブラウザは自動でpongを返す）から何も届かない状態が
// 続いたら接続を閉じる。これで、ルーターやスリープで無音のまま切れた接続に気づき、
// 相手側が自動で再接続できる。画面側（WebView）ではなくRust側で行うので、ウィンドウを隠していても遅くならない
const PING_INTERVAL: Duration = Duration::from_secs(30);
const IDLE_TIMEOUT: Duration = Duration::from_secs(90);

async fn handle_connection(websocket: WebSocket, app: AppHandle, name: String) {
    let (mut tx, mut rx) = websocket.split();

    let hello = serde_json::json!({ "type": "hello", "name": name }).to_string();
    let _ = tx.send(Message::text(hello)).await;

    let mut ticker = tokio::time::interval(PING_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_seen = Instant::now();

    loop {
        tokio::select! {
            incoming = rx.next() => {
                match incoming {
                    Some(Ok(msg)) => {
                        last_seen = Instant::now(); // pongを含め、何か届いたら生きているとみなす
                        if let Ok(text) = msg.to_str() {
                            let _ = app.emit("ws-message", text.to_string());
                        }
                    }
                    Some(Err(e)) => {
                        eprintln!("WebSocketエラー: {e}");
                        break;
                    }
                    None => break,
                }
            }
            _ = ticker.tick() => {
                // スリープから復帰した直後も、ここで古い接続を閉じられる
                if last_seen.elapsed() > IDLE_TIMEOUT {
                    eprintln!("応答がないため、接続を閉じます");
                    break;
                }
                if tx.send(Message::ping(Vec::<u8>::new())).await.is_err() {
                    break;
                }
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
            // 認証前の相手から巨大なメッセージを送り込まれないよう、1MBに制限する
            ws.max_message_size(1024 * 1024)
                .on_upgrade(move |websocket| handle_connection(websocket, app, name))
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

        // リリース版は panic = "abort" のため、ポートが使用中でも落とさずログだけ出す
        match warp::serve(ws_route.or(upload_route)).try_bind_ephemeral(([0, 0, 0, 0], PORT)) {
            Ok((_addr, server)) => server.await,
            Err(e) => eprintln!("ポート{PORT}を使用できません（他のアプリが使用中の可能性）: {e}"),
        }
    });
}

// ---------- タスクトレイ常駐 ----------
fn show_main_window(app: &AppHandle) {
    if let Some(w) = app.get_webview_window("main") {
        let _ = w.show();
        let _ = w.unminimize();
        let _ = w.set_focus();
    }
}

fn setup_tray(app: &tauri::App) -> tauri::Result<()> {
    let open = MenuItem::with_id(app, "open", "WorkflowHubを開く", true, None::<&str>)?;
    let send = MenuItem::with_id(
        app,
        "send",
        "クリップボードを相手に送る (Ctrl+Shift+Y)",
        true,
        None::<&str>,
    )?;
    let quit = MenuItem::with_id(app, "quit", "終了", true, None::<&str>)?;
    let menu = Menu::with_items(app, &[&send, &open, &quit])?;

    TrayIconBuilder::new()
        .icon(app.default_window_icon().unwrap().clone())
        .tooltip("WorkflowHub")
        .menu(&menu)
        .show_menu_on_left_click(false) // 左クリックは「開く」、右クリックでメニュー
        .on_menu_event(|app, event| match event.id.as_ref() {
            "open" => show_main_window(app),
            "send" => {
                let _ = app.emit("send-clipboard", ());
            }
            "quit" => app.exit(0),
            _ => {}
        })
        .on_tray_icon_event(|tray, event| {
            if let TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                ..
            } = event
            {
                show_main_window(tray.app_handle());
            }
        })
        .build(app)?;
    Ok(())
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        // 二重起動を防ぐ（ポート48500の衝突対策）。2つ目を起動したら既存の画面を出す
        .plugin(tauri_plugin_single_instance::init(|app, _args, _cwd| {
            show_main_window(app);
        }))
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_clipboard::init())
        .plugin(tauri_plugin_notification::init())
        // PC起動時の自動起動。自動起動のときは「--hidden」を付けて、画面を出さずにトレイに入る
        .plugin(tauri_plugin_autostart::init(
            tauri_plugin_autostart::MacosLauncher::LaunchAgent,
            Some(vec!["--hidden"]),
        ))
        .invoke_handler(tauri::generate_handler![
            get_identity,
            get_devices,
            set_trusted,
            send_file
        ])
        .setup(|app| {
            // 自動起動（--hidden）のときは、画面を出さずにトレイだけに入る
            if std::env::args().any(|a| a == "--hidden") {
                if let Some(w) = app.get_webview_window("main") {
                    let _ = w.hide();
                }
            }

            let trusted: Trusted = Arc::new(Mutex::new(HashMap::new()));
            app.manage(TrustedState(trusted.clone()));

            let id = load_or_create_device_id(app);
            let display = display_name();
            app.manage(IdentityState(Identity {
                id: id.clone(),
                name: display.clone(),
            }));
            let discovered: Discovered = Arc::new(Mutex::new(HashMap::new()));
            app.manage(DiscoveredState(discovered.clone()));
            setup_mdns(app.handle().clone(), id.clone(), display, discovered);
            setup_server(app.handle().clone(), id, trusted);
            setup_tray(app)?;

            // ショートカット Ctrl+Shift+Y：画面を開かずにクリップボードを相手へ送る
            #[cfg(desktop)]
            {
                use tauri_plugin_global_shortcut::{
                    Code, GlobalShortcutExt, Modifiers, Shortcut, ShortcutState,
                };
                let send_shortcut =
                    Shortcut::new(Some(Modifiers::CONTROL | Modifiers::SHIFT), Code::KeyY);
                app.handle().plugin(
                    tauri_plugin_global_shortcut::Builder::new()
                        .with_handler(move |app, shortcut, event| {
                            if shortcut == &send_shortcut
                                && event.state() == ShortcutState::Pressed
                            {
                                let _ = app.emit("send-clipboard", ());
                            }
                        })
                        .build(),
                )?;
                // 他のアプリと被って登録できなくても、アプリ自体は起動させる
                if let Err(e) = app.global_shortcut().register(send_shortcut) {
                    eprintln!("ショートカットを登録できませんでした: {e}");
                }
            }
            Ok(())
        })
        // ×ボタンでは終了せず、ウィンドウを隠してトレイに常駐する
        .on_window_event(|window, event| {
            if let WindowEvent::CloseRequested { api, .. } = event {
                api.prevent_close();
                let _ = window.hide();
            }
        })
        .build(tauri::generate_context!())
        .expect("error while building tauri application")
        .run(|app, event| {
            // macOS：Dockのアイコンをクリックしたら画面を出す
            #[cfg(target_os = "macos")]
            if let tauri::RunEvent::Reopen { .. } = event {
                show_main_window(app);
            }
            #[cfg(not(target_os = "macos"))]
            {
                let _ = (app, event);
            }
        });
}