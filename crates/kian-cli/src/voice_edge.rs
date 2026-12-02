//! The outbound voice edge (ADR-067).
//!
//! A channel whose config says `voice: true` is registered behind this
//! decorator. The Router's `reply_voice` emits an *intent* — a
//! `ChannelDelivery` whose content is `{"voice": {"text": …}}` — because
//! the bundle owns no provider and no artifact store. The edge turns that
//! intent into bytes exactly once per send: it synthesizes speech through
//! the ADR-061 tool, reads the artifact back, and rewrites the content to
//! `{"voice": {"text", "base64", "media_type", "audio"}}` before handing
//! the delivery to the adapter. Every other delivery passes through
//! byte-identically, so a channel gains voice without changing what it
//! already sends.

use std::sync::Arc;

use crate::media_wire::{DEFAULT_AUDIO_MEDIA_TYPE, base64_encode};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use kian_core::seams::{
    ChannelAdapter, ChannelDelivery, ChannelError, ChannelEvent, SendReceipt, ToolCall,
    ToolProvider,
};
use kian_store::ArtifactStore;
use serde_json::{Value, json};

/// The bridge's outbound voice cap (CHANNEL-IMESSAGE §3.2). Enforced here
/// too, so an over-size payload never crosses the channel boundary: the
/// adapter would otherwise learn about it as a 413 after the round trip.
pub const MAX_VOICE_BYTES: usize = 1024 * 1024;

/// The speech-synthesis tool name (ADR-061).
const SPEECH_TOOL: &str = "speech_synthesize";

/// The channel-edge voice decorator: text intent in, audio bytes out.
#[derive(Clone)]
pub struct VoiceEdge {
    inner: Arc<dyn ChannelAdapter>,
    tools: Arc<dyn ToolProvider>,
    store: Arc<ArtifactStore>,
}

impl VoiceEdge {
    /// Wraps `inner` so a voice intent on it arrives as bytes. The caller
    /// has already proven the assembly has both a `media:` edge and an
    /// artifact store.
    pub fn wrap(
        inner: Arc<dyn ChannelAdapter>,
        tools: Arc<dyn ToolProvider>,
        store: Arc<ArtifactStore>,
    ) -> Arc<dyn ChannelAdapter> {
        Arc::new(Self {
            inner,
            tools,
            store,
        })
    }

    /// Rewrites one delivery: the intent's text becomes the synthesized
    /// artifact's bytes. A delivery without the `voice` key is returned
    /// untouched.
    async fn prepare(
        &self,
        mut delivery: ChannelDelivery,
    ) -> Result<ChannelDelivery, ChannelError> {
        let Some(voice) = delivery.content.get("voice") else {
            return Ok(delivery);
        };
        let object = voice.as_object().ok_or_else(|| {
            ChannelError::DeliveryFailed(
                "voice delivery content must be {\"voice\": {\"text\": …}}".into(),
            )
        })?;
        let text = object
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        if text.trim().is_empty() {
            return Err(ChannelError::DeliveryFailed(
                "voice delivery carries no text to speak".into(),
            ));
        }
        let audio = object.get("audio").and_then(Value::as_bool).unwrap_or(true);
        let artifact = self.synthesize(&text).await?;
        let bytes = self
            .store
            .get(&artifact.id)
            .map_err(|e| {
                ChannelError::DeliveryFailed(format!(
                    "voice artifact `{}` is unreadable: {e}",
                    artifact.id
                ))
            })?
            .ok_or_else(|| {
                ChannelError::DeliveryFailed(format!(
                    "voice artifact `{}` is no longer available (the store aged it out)",
                    artifact.id
                ))
            })?;
        if bytes.len() > MAX_VOICE_BYTES {
            return Err(ChannelError::DeliveryFailed(format!(
                "voice artifact `{}` is {} bytes, over the {} byte channel cap",
                artifact.id,
                bytes.len(),
                MAX_VOICE_BYTES
            )));
        }
        delivery.content = json!({
            "voice": {
                "text": text,
                "base64": base64_encode(&bytes),
                "media_type": artifact.media_type,
                "audio": audio,
            }
        });
        Ok(delivery)
    }

    /// One synthesis through the ADR-061 tool. A tool-level failure is a
    /// delivery failure carrying the tool's own honest output text.
    async fn synthesize(&self, text: &str) -> Result<Artifact, ChannelError> {
        let call = ToolCall {
            id: format!("voice-edge:{}", uuid::Uuid::new_v4()),
            name: SPEECH_TOOL.to_string(),
            arguments: json!({"text": text}),
        };
        let result = self.tools.invoke(call).await.map_err(|e| {
            ChannelError::DeliveryFailed(format!("{SPEECH_TOOL} refused the voice reply: {e}"))
        })?;
        if result.is_error {
            return Err(ChannelError::DeliveryFailed(format!(
                "voice synthesis failed: {}",
                result.output
            )));
        }
        let artifact = result.output.get("artifact").ok_or_else(|| {
            ChannelError::DeliveryFailed("voice synthesis returned no artifact reference".into())
        })?;
        let id = artifact
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                ChannelError::DeliveryFailed("voice artifact reference has no id".into())
            })?
            .to_string();
        let media_type = artifact
            .get("media_type")
            .and_then(Value::as_str)
            .unwrap_or(DEFAULT_AUDIO_MEDIA_TYPE)
            .to_string();
        Ok(Artifact { id, media_type })
    }
}

/// The part of a synthesized artifact this edge needs.
struct Artifact {
    id: String,
    media_type: String,
}

impl ChannelAdapter for VoiceEdge {
    fn subscribe(&self) -> BoxStream<'static, ChannelEvent> {
        self.inner.subscribe()
    }

    fn send(&self, out: ChannelDelivery) -> BoxFuture<'static, Result<SendReceipt, ChannelError>> {
        let this = self.clone();
        Box::pin(async move {
            let delivery = this.prepare(out).await?;
            this.inner.send(delivery).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use futures::stream;
    use kian_core::seams::{ToolError, ToolResult, ToolSchema};
    use std::sync::Mutex;

    /// Records what the adapter was handed and answers every send.
    struct Recorder {
        sent: Mutex<Vec<ChannelDelivery>>,
    }

    impl ChannelAdapter for Recorder {
        fn subscribe(&self) -> BoxStream<'static, ChannelEvent> {
            stream::empty().boxed()
        }

        fn send(
            &self,
            out: ChannelDelivery,
        ) -> BoxFuture<'static, Result<SendReceipt, ChannelError>> {
            self.sent.lock().expect("sent").push(out);
            Box::pin(async move {
                Ok(SendReceipt {
                    message_id: "mid-1".to_string(),
                    ts_ms: 1_761_900_000_000,
                })
            })
        }
    }

    /// A synthesis provider stub: records calls, stores bytes, and either
    /// answers with an artifact reference or reports a tool-level failure.
    struct SynthTools {
        calls: Mutex<Vec<ToolCall>>,
        store: Arc<ArtifactStore>,
        audio: Vec<u8>,
        fail: bool,
    }

    impl ToolProvider for SynthTools {
        fn schemas(&self) -> Vec<ToolSchema> {
            Vec::new()
        }

        fn invoke(&self, call: ToolCall) -> BoxFuture<'static, Result<ToolResult, ToolError>> {
            self.calls.lock().expect("calls").push(call.clone());
            let call_id = call.id;
            if self.fail {
                return Box::pin(async move {
                    Ok(ToolResult {
                        call_id,
                        output: json!({"error": "no tts"}),
                        is_error: true,
                        redactions: Vec::new(),
                    })
                });
            }
            let stored = self.store.put(&self.audio, "audio/mpeg").map(|reference| {
                json!({"artifact": {
                    "id": reference.id,
                    "media_type": reference.media_type,
                    "size": reference.size,
                }})
            });
            let output = stored.map_err(|e| ToolError::Execution(format!("store: {e}")));
            Box::pin(async move {
                Ok(ToolResult {
                    call_id,
                    output: output?,
                    is_error: false,
                    redactions: Vec::new(),
                })
            })
        }
    }

    fn temp_dir() -> std::path::PathBuf {
        std::env::temp_dir().join(format!("kian-voice-edge-{}", uuid::Uuid::new_v4()))
    }

    struct Harness {
        edge: Arc<dyn ChannelAdapter>,
        recorder: Arc<Recorder>,
        tools: Arc<SynthTools>,
    }

    fn edge_with(audio: &[u8], fail: bool) -> Harness {
        let store = Arc::new(ArtifactStore::open(temp_dir()).expect("store"));
        let tools = Arc::new(SynthTools {
            calls: Mutex::new(Vec::new()),
            store: Arc::clone(&store),
            audio: audio.to_vec(),
            fail,
        });
        let recorder = Arc::new(Recorder {
            sent: Mutex::new(Vec::new()),
        });
        Harness {
            edge: VoiceEdge::wrap(
                Arc::clone(&recorder) as Arc<dyn ChannelAdapter>,
                Arc::clone(&tools) as Arc<dyn ToolProvider>,
                store,
            ),
            recorder,
            tools,
        }
    }

    fn delivery(content: Value) -> ChannelDelivery {
        ChannelDelivery {
            delivery_key: None,
            channel: "imessage".to_string(),
            target: json!({"handle": "+15550000001"}),
            content,
            attachment: None,
        }
    }

    #[tokio::test]
    async fn a_voice_intent_arrives_as_bytes() {
        let harness = edge_with(b"ID3-audio", false);
        let receipt = harness
            .edge
            .send(delivery(json!({"voice": {"text": "hello"}})))
            .await
            .expect("send");
        assert_eq!(receipt.message_id, "mid-1");
        let sent = harness.recorder.sent.lock().expect("sent");
        assert_eq!(sent.len(), 1);
        let voice = &sent[0].content["voice"];
        assert_eq!(voice["text"], json!("hello"));
        assert_eq!(voice["media_type"], json!("audio/mpeg"));
        assert_eq!(voice["audio"], json!(true));
        assert_eq!(voice["base64"], json!(base64_encode(b"ID3-audio")));
        assert_eq!(sent[0].target, json!({"handle": "+15550000001"}));
        let calls = harness.tools.calls.lock().expect("calls");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].name, "speech_synthesize");
        assert_eq!(calls[0].arguments["text"], json!("hello"));
    }

    #[tokio::test]
    async fn a_text_delivery_passes_through_byte_identically() {
        let harness = edge_with(b"unused", false);
        let content = json!({"text": "plain"});
        harness
            .edge
            .send(delivery(content.clone()))
            .await
            .expect("send");
        assert_eq!(
            harness.recorder.sent.lock().expect("sent")[0].content,
            content
        );
        assert!(
            harness.tools.calls.lock().expect("calls").is_empty(),
            "no voice intent means no synthesis"
        );
    }

    #[tokio::test]
    async fn a_synthesis_failure_is_an_honest_delivery_failure() {
        let harness = edge_with(b"unused", true);
        let error = harness
            .edge
            .send(delivery(json!({"voice": {"text": "hello"}})))
            .await
            .expect_err("synthesis must fail");
        match error {
            ChannelError::DeliveryFailed(message) => {
                assert!(message.contains("voice synthesis failed"), "{message}");
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert!(harness.recorder.sent.lock().expect("sent").is_empty());
    }

    #[tokio::test]
    async fn an_empty_text_is_refused_before_any_synthesis() {
        let harness = edge_with(b"unused", false);
        let error = harness
            .edge
            .send(delivery(json!({"voice": {"text": "   "}})))
            .await
            .expect_err("empty text must fail");
        match error {
            ChannelError::DeliveryFailed(message) => {
                assert!(message.contains("no text to speak"), "{message}");
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert!(harness.recorder.sent.lock().expect("sent").is_empty());
        assert!(harness.tools.calls.lock().expect("calls").is_empty());
    }
}
