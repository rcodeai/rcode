use futures_core::Stream;
use rcode_core::{BoxFuture, CheckpointParticipation, CoreResult, Extension, Scope};
use rcode_protocol::{
    DialogMessage, FinishReason, LlmEventStream, LlmProvider, LlmRequest, LlmResponse,
    LlmStreamEvent, ProviderRegistry, TokenUsage,
};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

pub struct MockProvider {
    id: String,
    response: String,
    pub streamed_reasoning: Option<String>,
}

impl MockProvider {
    pub fn new(id: impl Into<String>, response: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            response: response.into(),
            streamed_reasoning: None,
        }
    }
}
pub struct ProviderPlugin {
    name: String,
    provider_id: String,
    provider: Arc<dyn LlmProvider>,
}

impl ProviderPlugin {
    pub fn new(provider: Arc<dyn LlmProvider>) -> Self {
        let provider_id = provider.id().to_string();
        Self {
            name: format!("chatbot_test_provider_{provider_id}"),
            provider_id,
            provider,
        }
    }
}

impl Extension for ProviderPlugin {
    fn name(&self) -> &str {
        &self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    fn init<'life0, 'life1, 'async_trait>(
        &'life0 self,
        scope: &'life1 Scope,
    ) -> BoxFuture<'async_trait, CoreResult<()>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let registry =
                scope.get_or_init_service(|| Arc::new(ProviderRegistry::new(scope)));
            registry
                .declare_plugin(&self.provider_id)?
                .enable(Arc::clone(&self.provider))?;
            Ok(())
        })
    }
}

type ProviderFuture<'a, T> = Pin<Box<dyn Future<Output = CoreResult<T>> + Send + 'a>>;

struct MockStream(VecDeque<CoreResult<LlmStreamEvent>>);

impl Stream for MockStream {
    type Item = CoreResult<LlmStreamEvent>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.pop_front())
    }
}

fn push_text_chunks(events: &mut VecDeque<CoreResult<LlmStreamEvent>>, text: &str) {
    let mut split_at = text.len() / 2;
    while split_at > 0 && !text.is_char_boundary(split_at) {
        split_at -= 1;
    }
    if split_at == 0 {
        split_at = text.chars().next().map_or(0, char::len_utf8);
    }
    let (first, second) = text.split_at(split_at);
    for chunk in [first, second] {
        if !chunk.is_empty() {
            events.push_back(Ok(LlmStreamEvent::TextDelta(chunk.to_string())));
        }
    }
}

impl LlmProvider for MockProvider {
    fn id(&self) -> &str {
        &self.id
    }

    fn complete<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        _request: &'life2 LlmRequest,
    ) -> ProviderFuture<'async_trait, LlmResponse>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        let content = self.response.clone();
        Box::pin(async move {
            Ok(LlmResponse {
                message: DialogMessage::assistant(content, Vec::new(), 1),
                finish_reason: FinishReason::Stop,
                usage: TokenUsage::default(),
                request_output_duration_ns: None,
                extra: serde_json::Map::new(),
            })
        })
    }

    fn stream<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _scope: &'life1 Scope,
        _request: &'life2 LlmRequest,
    ) -> ProviderFuture<'async_trait, LlmEventStream>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        let mut events = VecDeque::with_capacity(5);
        if let Some(reasoning) = &self.streamed_reasoning {
            push_text_chunks(&mut events, reasoning);
        }
        push_text_chunks(&mut events, &self.response);
        events.push_back(Ok(LlmStreamEvent::Completed(LlmResponse {
            message: DialogMessage::assistant(self.response.clone(), Vec::new(), 1),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
            request_output_duration_ns: None,
            extra: serde_json::Map::new(),
        })));
        Box::pin(async move { Ok(Box::pin(MockStream(events)) as LlmEventStream) })
    }
}
