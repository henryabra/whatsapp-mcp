//! Fixture-only tests for bounded fanout and the common persistence hook.
use bytes::Bytes;
use http_body_util::{BodyExt, combinators::UnsyncBoxBody};
use std::convert::Infallible;
use std::time::Duration;
use whatsapp_mcp_bridge::events::{Events, MAX_SUBSCRIBERS, QUEUE_SIZE};
use whatsapp_mcp_store::{NewMessage, Writer};

type Stream = UnsyncBoxBody<Bytes, Infallible>;
async fn frame(stream: &mut Stream) -> String {
    let frame = tokio::time::timeout(Duration::from_secs(1), stream.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap()
}
fn row(chat: &str) -> NewMessage {
    NewMessage {
        id: "id".into(),
        chat_jid: chat.into(),
        content: "line\n\"quoted\"".into(),
        timestamp: Some(
            jiff::civil::date(2026, 11, 17)
                .at(12, 0, 0, 0)
                .to_zoned_datetime(jiff::tz::TimeZone::fixed(jiff::tz::offset(2)))
                .unwrap(),
        ),
        url: "secret-url".into(),
        media_key: vec![1, 2, 3],
        ..Default::default()
    }
}
#[tokio::test]
async fn fanout_filter_framing_and_heartbeat() {
    let events = Events::with_heartbeat(Duration::from_millis(10));
    let mut all = events.subscribe(String::new()).unwrap();
    let mut chat = events.subscribe("chat".into()).unwrap();
    let mut other = events.subscribe("chat@lid".into()).unwrap();
    for stream in [&mut all, &mut chat, &mut other] {
        assert_eq!(frame(stream).await, ": connected\n\n");
    }
    events.publish(&row("chat"));
    let data = frame(&mut all).await;
    assert_eq!(data, frame(&mut chat).await);
    assert_eq!(data.lines().count(), 2);
    let value: serde_json::Value =
        serde_json::from_str(data.strip_prefix("data: ").unwrap().trim_end()).unwrap();
    assert_eq!(value.as_object().unwrap().len(), 8);
    assert_eq!(value["content"], "line\n\"quoted\"");
    assert_eq!(value["timestamp"], "2026-11-17T12:00:00+02:00");
    assert_eq!(value["filename"], "");
    assert_eq!(value["media_type"], "");
    assert!(!data.contains("secret-url"));
    assert_eq!(frame(&mut other).await, ": ping\n\n");
}
#[tokio::test]
async fn slow_subscriber_is_dropped_and_fast_one_keeps_working() {
    let events = Events::default();
    let mut slow = events.subscribe(String::new()).unwrap();
    let mut fast = events.subscribe(String::new()).unwrap();
    frame(&mut fast).await;
    frame(&mut slow).await;
    for _ in 0..=QUEUE_SIZE {
        events.publish(&row("chat"));
        assert!(frame(&mut fast).await.starts_with("data: "));
    }
    assert_eq!(events.subscriber_count(), 1);
    assert!(slow.frame().await.is_none());
    drop(slow); // idempotent after overflow
    drop(fast);
    assert_eq!(events.subscriber_count(), 0);
}
#[tokio::test]
async fn cap_and_cancel_release_subscriptions() {
    let events = Events::default();
    let streams: Vec<_> = (0..MAX_SUBSCRIBERS)
        .map(|_| events.subscribe(String::new()).unwrap())
        .collect();
    assert!(events.subscribe(String::new()).is_none());
    drop(streams);
    assert_eq!(events.subscriber_count(), 0);
    let stream = events.subscribe(String::new()).unwrap();
    let task = tokio::spawn(async move {
        let mut stream = stream;
        loop {
            let _ = stream.frame().await;
        }
    });
    task.abort();
    let _ = task.await;
    assert_eq!(events.subscriber_count(), 0);
}
#[tokio::test]
async fn successful_incoming_sent_history_writes_only() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = Writer::open(dir.path()).unwrap();
    let events = Events::default();
    let hook = events.clone();
    writer.set_message_observer(move |row| hook.publish(row));
    let mut stream = events.subscribe(String::new()).unwrap();
    frame(&mut stream).await;
    let mut message = row("chat");
    writer
        .store_chat("chat", "fixture", message.timestamp.as_ref().unwrap())
        .unwrap();
    // All three bridge paths call this same writer method (including replacements).
    for (id, own) in [("incoming", false), ("sent", true), ("history", false)] {
        message.id = id.into();
        message.is_from_me = own;
        writer.store_message(&message).unwrap();
        let data = frame(&mut stream).await;
        let value: serde_json::Value = serde_json::from_str(data[6..].trim_end()).unwrap();
        assert_eq!(value["id"], id);
        assert_eq!(value["is_from_me"], own);
    }
    // A history sync chunk is one transaction: nothing is told before the
    // commit, when other connections cannot read the rows yet.
    let transaction = writer.connection().unchecked_transaction().unwrap();
    for id in ["chunk-1", "chunk-2"] {
        message.id = id.into();
        writer.store_message(&message).unwrap();
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(20), stream.frame())
            .await
            .is_err()
    );
    transaction.commit().unwrap();
    writer.transaction_ended(true);
    for id in ["chunk-1", "chunk-2"] {
        let data = frame(&mut stream).await;
        let value: serde_json::Value = serde_json::from_str(data[6..].trim_end()).unwrap();
        assert_eq!(value["id"], id);
    }
    // A chunk that is rolled back was never stored: no events, also not
    // with the next commit.
    let transaction = writer.connection().unchecked_transaction().unwrap();
    message.id = "rolled-back".into();
    writer.store_message(&message).unwrap();
    transaction.rollback().unwrap();
    writer.transaction_ended(false);
    assert!(writer.media_info("rolled-back", "chat").unwrap().is_none());
    message.id = "after-rollback".into();
    writer.store_message(&message).unwrap();
    let data = frame(&mut stream).await;
    let value: serde_json::Value = serde_json::from_str(data[6..].trim_end()).unwrap();
    assert_eq!(value["id"], "after-rollback");

    // A message that reuses another sender's ID is not stored: no event.
    let reused = NewMessage {
        id: "incoming".into(),
        sender: "someone-else".into(),
        ..message.clone()
    };
    writer.store_message(&reused).unwrap();
    // Also not inside a history sync chunk, next to a row that is stored.
    let transaction = writer.connection().unchecked_transaction().unwrap();
    writer.store_message(&reused).unwrap();
    message.id = "in-chunk".into();
    writer.store_message(&message).unwrap();
    transaction.commit().unwrap();
    writer.transaction_ended(true);
    let data = frame(&mut stream).await;
    let value: serde_json::Value = serde_json::from_str(data[6..].trim_end()).unwrap();
    assert_eq!(value["id"], "in-chunk");
    writer.store_message(&NewMessage::default()).unwrap();
    message.chat_jid = "missing-parent-chat".into();
    assert!(writer.store_message(&message).is_err());
    assert!(
        tokio::time::timeout(Duration::from_millis(20), stream.frame())
            .await
            .is_err()
    );
}

/// Timestamps are RFC 3339 with a numeric offset: `+00:00` for UTC, and
/// UTC for an offset with seconds, which RFC 3339 cannot write.
#[tokio::test]
async fn timestamps_are_rfc_3339() {
    let events = Events::default();
    let mut stream = events.subscribe(String::new()).unwrap();
    frame(&mut stream).await;
    let noon = jiff::civil::date(2026, 11, 17).at(12, 0, 0, 0);
    for (offset, expected) in [
        (jiff::tz::Offset::UTC, "2026-11-17T12:00:00+00:00"),
        (jiff::tz::offset(-5), "2026-11-17T12:00:00-05:00"),
        (
            jiff::tz::Offset::from_seconds(5 * 3600 + 30 * 60).unwrap(),
            "2026-11-17T12:00:00+05:30",
        ),
        (
            jiff::tz::Offset::from_seconds(2 * 3600 + 20 * 60 + 54).unwrap(),
            "2026-11-17T09:39:06+00:00",
        ),
    ] {
        let mut message = row("chat");
        message.timestamp = Some(
            noon.to_zoned_datetime(jiff::tz::TimeZone::fixed(offset))
                .unwrap(),
        );
        events.publish(&message);
        let data = frame(&mut stream).await;
        let value: serde_json::Value = serde_json::from_str(data[6..].trim_end()).unwrap();
        assert_eq!(value["timestamp"], expected);
    }
}

#[tokio::test]
async fn unrelated_chats_do_not_fill_filtered_queue() {
    let events = Events::default();
    let mut stream = events.subscribe("target".into()).unwrap();
    for _ in 0..QUEUE_SIZE * 2 {
        events.publish(&row("other"));
    }
    assert_eq!(events.subscriber_count(), 1);
    assert_eq!(frame(&mut stream).await, ": connected\n\n");
    events.publish(&row("target"));
    assert!(frame(&mut stream).await.starts_with("data: "));
}
