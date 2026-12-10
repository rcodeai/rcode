//! Per-execution prompt-cache state, kept private to the runtime.
//!
//! Spec: AGT-API-04, AGT-API-05, AGT-API-07, PROTO-API-05, PROTO-API-06

use rcode_protocol::prompt_cache::{
    PromptCacheBinding, PromptCacheCandidate, PromptCacheContext, PromptCacheStrategy,
    SessionPromptCache,
};
use rcode_protocol::{AgentId, SessionLease, TokenMeasurements};
use uuid::Uuid;

const PROMPT_CACHE_VERSION: u32 = 1;
const MAX_PROMPT_CACHE_RECORDS_PER_AGENT: usize = 8;
const SHA256_HEX_LENGTH: usize = 64;

/// One agent execution's private, lease-bound prompt-cache state.
pub(crate) struct PromptCacheExecution {
    agent_id: AgentId,
    seed: [u8; 32],
    context: PromptCacheContext,
    dirty: Vec<bool>,
}

impl PromptCacheExecution {
    pub(crate) fn new(agent_id: AgentId) -> Self {
        let seed = fresh_seed();
        Self {
            agent_id,
            seed,
            context: PromptCacheContext::new(Vec::new(), seed),
            dirty: Vec::new(),
        }
    }

    pub(crate) async fn load(&mut self, lease: &dyn SessionLease) {
        let records = match lease.load_prompt_cache(&self.agent_id).await {
            Ok(records) if supported_records(&records) => records,
            Ok(_) => {
                tracing::warn!("invalid prompt cache state; continuing without cached state");
                Vec::new()
            }
            Err(_) => {
                tracing::warn!("failed to load prompt cache; continuing without cached state");
                Vec::new()
            }
        };
        self.dirty = vec![false; records.len()];
        self.context = PromptCacheContext::new(records, self.seed);
    }


    pub(crate) fn context(&self) -> &PromptCacheContext {
        &self.context
    }

    pub(crate) fn accept(
        &mut self,
        candidate: PromptCacheCandidate,
        usage: TokenMeasurements,
    ) {
        if !supported_candidate(&candidate) {
            tracing::warn!("invalid prompt cache candidate; ignoring cache update");
            return;
        }
        if matches!(&candidate.strategy, PromptCacheStrategy::Implicit)
            && usage.cache_read_input_tokens.is_none()
            && usage.cache_write_input_tokens.is_none()
        {
            return;
        }

        let record = SessionPromptCache {
            version: PROMPT_CACHE_VERSION,
            binding: candidate.binding,
            strategy: candidate.strategy,
            usage: (!usage.is_empty()).then_some(usage),
        };
        let context = std::mem::replace(
            &mut self.context,
            PromptCacheContext::new(Vec::new(), self.seed),
        );
        let mut records = context.into_records();
        let mut dirty = std::mem::take(&mut self.dirty);

        if let Some(index) = records
            .iter()
            .position(|existing| existing.binding == record.binding)
        {
            records.remove(index);
            dirty.remove(index);
        }
        if records.len() == MAX_PROMPT_CACHE_RECORDS_PER_AGENT {
            records.remove(0);
            dirty.remove(0);
        }
        records.push(record);
        dirty.push(true);

        self.context = PromptCacheContext::new(records, self.seed);
        self.dirty = dirty;
    }

    pub(crate) async fn store(self, lease: &dyn SessionLease) {
        if !self.dirty.iter().any(|dirty| *dirty) {
            return;
        }
        let Self {
            agent_id,
            context,
            dirty,
            ..
        } = self;
        let records = context.into_records();
        let dirty_records: Vec<_> = records
            .into_iter()
            .zip(dirty)
            .filter_map(|(record, dirty)| dirty.then_some(record))
            .collect();
        match lease.store_prompt_cache(&agent_id, &dirty_records).await {
            Ok(_) => {}
            Err(_) => tracing::warn!("failed to store prompt cache"),
        }
    }
}

fn fresh_seed() -> [u8; 32] {
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let mut seed = [0; 32];
    seed[..16].copy_from_slice(first.as_bytes());
    seed[16..].copy_from_slice(second.as_bytes());
    seed
}

fn supported_records(records: &[SessionPromptCache]) -> bool {
    records.len() <= MAX_PROMPT_CACHE_RECORDS_PER_AGENT
        && records.iter().enumerate().all(|(index, record)| {
            supported_record(record)
                && !records[..index]
                    .iter()
                    .any(|previous| previous.binding == record.binding)
        })
}

fn supported_record(record: &SessionPromptCache) -> bool {
    record.version == PROMPT_CACHE_VERSION
        && supported_binding(&record.binding)
        && supported_strategy(&record.strategy)
}

fn supported_candidate(candidate: &PromptCacheCandidate) -> bool {
    candidate.version == PROMPT_CACHE_VERSION
        && supported_binding(&candidate.binding)
        && supported_strategy(&candidate.strategy)
}

fn supported_binding(binding: &PromptCacheBinding) -> bool {
    binding.version == PROMPT_CACHE_VERSION && is_sha256_hex(&binding.digest)
}

fn supported_strategy(strategy: &PromptCacheStrategy) -> bool {
    match strategy {
        PromptCacheStrategy::OpenaiResponses { affinity } => is_sha256_hex(affinity),
        PromptCacheStrategy::AnthropicMessagesAuto | PromptCacheStrategy::Implicit => true,
    }
}

fn is_sha256_hex(value: &str) -> bool {
    value.len() == SHA256_HEX_LENGTH
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}
