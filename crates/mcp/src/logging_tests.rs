//! Tool logs against a loopback fixture bridge; no real configuration or store.
use super::*;
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

struct Capture(Mutex<Vec<String>>);
static CAPTURE: Capture = Capture(Mutex::new(Vec::new()));
impl log::Log for Capture {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.target().starts_with("whatsapp_mcp_server") && metadata.level() <= log::Level::Info
    }
    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            self.0.lock().unwrap().push(record.args().to_string());
        }
    }
    fn flush(&self) {}
}
fn take_logs() -> String {
    std::mem::take(&mut *CAPTURE.0.lock().unwrap()).join("\n")
}

fn fixture(body: Value, status: u16) -> (String, thread::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/api", listener.local_addr().unwrap());
    let task = thread::spawn(move || {
        // The tool's request, or a failed test: not a wait without end
        // (a proxy from the environment would take the request elsewhere).
        listener.set_nonblocking(true).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let (mut stream, _) = loop {
            match listener.accept() {
                Ok(connection) => break connection,
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        && std::time::Instant::now() < deadline =>
                {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("no request from the tool: {e}"),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = Vec::new();
        let mut buf = [0; 1024];
        loop {
            let n = stream.read(&mut buf).unwrap();
            assert!(n > 0);
            request.extend_from_slice(&buf[..n]);
            if let Some(end) = request.windows(4).position(|b| b == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&request[..end]);
                let length: usize = headers
                    .lines()
                    .filter_map(|l| l.split_once(':'))
                    .find(|(key, _)| key.eq_ignore_ascii_case("content-length"))
                    .unwrap()
                    .1
                    .trim()
                    .parse()
                    .unwrap();
                if request.len() >= end + 4 + length {
                    break;
                }
            }
        }
        let body = body.to_string();
        write!(stream, "HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
    });
    (url, task)
}

#[test]
fn configured_content_logging_controls_download_and_database_diagnostics() {
    log::set_logger(&CAPTURE).unwrap();
    log::set_max_level(log::LevelFilter::Info);
    let dir = tempfile::tempdir().unwrap();
    let chat = "distinctive-chat-73921@lid";
    let filename = "distinctive-photo-73921.jpg";
    let path = format!("/fixture/{chat}/{filename}");
    // A store that cannot be opened (no such folder), and one that opens but
    // has no tables: the two read-tool log lines. Both name the chat.
    let missing = Store::new(dir.path().join("missing").join(chat));
    let empty_dir = dir.path().join(chat);
    std::fs::create_dir(&empty_dir).unwrap();
    std::fs::write(empty_dir.join("messages.db"), b"").unwrap();
    let empty = Store::new(&empty_dir);
    for enabled in [false, true] {
        for success in [true, false] {
            let body = if success {
                json!({"success": true, "path": path})
            } else {
                json!({"success": false, "message": format!("cannot download {path}")})
            };
            let (url, fixture) = fixture(body, if success { 200 } else { 500 });
            let config = Config::load_from(
                |name| {
                    Ok(match name {
                        "WHATSAPP_BRIDGE_TOKEN" => {
                            Some("fixture-token-not-a-real-secret-32".into())
                        }
                        "WHATSAPP_LOG_CONTENT" if enabled => Some("yes".into()),
                        _ => None,
                    })
                },
                None,
            )
            .unwrap();
            let server = Server::new(
                &config,
                ServeOptions {
                    store_dir: dir.path().into(),
                    bridge_url: url,
                },
            );
            assert_eq!(LOG_CONTENT.load(Ordering::Relaxed), enabled);
            let context = send_tools::SendContext {
                bridge: &server.bridge,
                media_dir: None,
            };
            let arguments = json!({"message_id": "fixture", "chat_jid": chat});
            take_logs();
            let output = send_tools::call(
                &context,
                "download_media",
                &args::Args::new(arguments.as_object()),
            )
            .unwrap()
            .unwrap()
            .into_result();
            fixture.join().unwrap();
            // Logging preferences do not redact tool results sent to the caller.
            assert!(serde_json::to_string(&output).unwrap().contains(filename));
            let logs = take_logs();
            if enabled {
                assert!(logs.contains(&path), "{logs}");
            } else {
                assert!(logs.contains(if success {
                    "Media downloaded"
                } else {
                    "Download failed"
                }));
                assert!(
                    !logs.contains(filename)
                        && !logs.contains(chat)
                        && !logs.contains("cannot download"),
                    "{logs}"
                );
            }
        }
        // SQLite's reasons and the store's path name the chat. The tool
        // result keeps them either way; the log only with log_content on.
        for (store, line, detail) in [
            (&missing, "Cannot open the message database", chat),
            (&empty, "Database error", "no such table"),
        ] {
            for (name, arguments) in [
                ("search_contacts", json!({"query": "fixture"})),
                ("list_messages", json!({})),
            ] {
                take_logs();
                let Err(output::ToolError(message)) =
                    read_tools::call(store, name, &args::Args::new(arguments.as_object())).unwrap()
                else {
                    panic!("{name}: not an error");
                };
                assert!(message.contains(detail), "{name}: {message}");
                let logs = take_logs();
                assert!(logs.contains(line), "{name}: {logs}");
                assert_eq!(logs.contains(detail), enabled, "{name}: {logs}");
            }
        }
    }
}
