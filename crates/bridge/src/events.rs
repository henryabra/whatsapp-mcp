//! Bounded, read-only notifications of successful message writes. No replay.
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::BodyExt;
use http_body_util::combinators::UnsyncBoxBody;
use hyper::body::{Body, Frame};
use jiff::ZonedDateTime;
use jiff::tz::TimeZone;
use serde::Serialize;
use tokio::sync::{mpsc, watch};
use whatsapp_mcp_store::NewMessage;

pub const QUEUE_SIZE: usize = 16;
pub const MAX_SUBSCRIBERS: usize = 32;

#[derive(Default)]
struct Subscribers {
    next: u64,
    clients: BTreeMap<u64, Client>,
}
struct Client {
    chat: String,
    queue: mpsc::Sender<Bytes>,
    closed: watch::Sender<bool>,
}

/// Shared broadcaster. Filtering happens before a subscriber's queue is used.
#[derive(Clone)]
pub struct Events {
    subscribers: Arc<Mutex<Subscribers>>,
    heartbeat: Duration,
}
impl Default for Events {
    fn default() -> Self {
        Self::with_heartbeat(Duration::from_secs(25))
    }
}

#[derive(Serialize)]
struct MessageEvent<'a> {
    id: &'a str,
    chat_jid: &'a str,
    sender: &'a str,
    content: &'a str,
    timestamp: String,
    is_from_me: bool,
    media_type: &'a str,
    filename: &'a str,
}

impl Events {
    /// An injectable heartbeat for fixture tests. Must be nonzero.
    pub fn with_heartbeat(heartbeat: Duration) -> Self {
        assert!(!heartbeat.is_zero());
        Self {
            subscribers: Arc::default(),
            heartbeat,
        }
    }

    /// Publish only the public persisted fields; media secrets never enter a queue.
    pub fn publish(&self, row: &NewMessage) {
        let mut subscribers = self.subscribers.lock().unwrap();
        if subscribers.clients.is_empty() {
            return;
        }
        let event = MessageEvent {
            id: &row.id,
            chat_jid: &row.chat_jid,
            sender: &row.sender,
            content: &row.content,
            timestamp: row
                .timestamp
                .as_ref()
                .map(rfc3339)
                .unwrap_or_else(|| "0001-01-01T00:00:00+00:00".into()),
            is_from_me: row.is_from_me,
            media_type: &row.media_type,
            filename: &row.filename,
        };
        let frame = Bytes::from(format!(
            "data: {}\n\n",
            serde_json::to_string(&event).expect("string fields serialize")
        ));
        let before = subscribers.clients.len();
        subscribers.clients.retain(|_, client| {
            if !client.chat.is_empty() && client.chat != row.chat_jid {
                return true;
            }
            if client.queue.try_send(frame.clone()).is_err() {
                let _ = client.closed.send(true);
                false
            } else {
                true
            }
        });
        let dropped = before - subscribers.clients.len();
        if dropped > 0 {
            crate::log::warning(&format!("Event subscribers disconnected: {dropped}"));
        }
    }

    pub fn subscriber_count(&self) -> usize {
        self.subscribers.lock().unwrap().clients.len()
    }

    /// The response owns its subscription: dropping the body unregisters it.
    pub fn subscribe(&self, chat: String) -> Option<UnsyncBoxBody<Bytes, Infallible>> {
        let mut subscribers = self.subscribers.lock().unwrap();
        if subscribers.clients.len() >= MAX_SUBSCRIBERS {
            return None;
        }
        let id = subscribers.next;
        subscribers.next += 1;
        let (tx, rx) = mpsc::channel(QUEUE_SIZE);
        let (closed, cancel) = watch::channel(false);
        subscribers.clients.insert(
            id,
            Client {
                chat,
                queue: tx,
                closed,
            },
        );
        let events = self.clone();
        // Polling the watch future registers the body's waker, even when no
        // data are being consumed. Queue overflow closes the stream immediately.
        let cancelled = Box::pin(async move {
            let mut cancel = cancel;
            let _ = cancel.changed().await;
        });
        Some(
            EventBody {
                events,
                id,
                rx,
                connected: false,
                cancelled,
                ping: Box::pin(tokio::time::sleep(self.heartbeat)),
            }
            .boxed_unsync(),
        )
    }
}

struct EventBody {
    events: Events,
    id: u64,
    rx: mpsc::Receiver<Bytes>,
    connected: bool,
    cancelled: Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
    ping: Pin<Box<tokio::time::Sleep>>,
}
impl Drop for EventBody {
    fn drop(&mut self) {
        self.events
            .subscribers
            .lock()
            .unwrap()
            .clients
            .remove(&self.id);
    }
}
impl Body for EventBody {
    type Data = Bytes;
    type Error = Infallible;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        if self.cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        if !self.connected {
            self.connected = true;
            return Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(
                b": connected\n\n",
            )))));
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(frame)) => return Poll::Ready(Some(Ok(Frame::data(frame)))),
            Poll::Ready(None) => return Poll::Ready(None),
            Poll::Pending => {}
        }
        if self.ping.as_mut().poll(cx).is_ready() {
            let next = tokio::time::Instant::now() + self.events.heartbeat;
            self.ping.as_mut().reset(next);
            return Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b": ping\n\n")))));
        }
        Poll::Pending
    }
}

/// A moment as RFC 3339 with a numeric offset, `+00:00` for UTC. RFC 3339
/// has no seconds in an offset, so a moment with such an offset (local mean
/// time, before time zones) is given in UTC.
fn rfc3339(moment: &ZonedDateTime) -> String {
    let utc;
    let moment = if moment.offset().seconds() % 60 == 0 {
        moment
    } else {
        utc = moment.with_time_zone(TimeZone::UTC);
        &utc
    };
    moment.strftime("%Y-%m-%dT%H:%M:%S%:z").to_string()
}
