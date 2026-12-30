//! Bounded `SkillUsage` system prompt provider (`SKL-API-05`, `SPM-API-02`).

use crate::render::render_skill_usage;
use crate::state::SkillsShared;
use rcode_core::CoreResult;
use rcode_system_prompt_contract::{
    PromptContext, PromptPlacement, PromptSectionKind, SystemPromptProvider,
};
use std::sync::Arc;

pub(crate) struct SkillUsageProvider {
    shared: Arc<SkillsShared>,
}

impl SkillUsageProvider {
    pub(crate) fn new(shared: Arc<SkillsShared>) -> Self {
        Self { shared }
    }
}

impl SystemPromptProvider for SkillUsageProvider {
    fn id(&self) -> &'static str {
        "skills.usage"
    }

    fn kind(&self) -> PromptSectionKind {
        PromptSectionKind::SkillUsage
    }

    fn order(&self) -> i32 {
        0
    }

    fn placement(&self) -> PromptPlacement {
        PromptPlacement::StaticPrefix
    }

    fn render(&self, ctx: &PromptContext<'_>) -> CoreResult<Option<String>> {
        match self.shared.registry.catalog(ctx.scope, None) {
            Ok(snapshot) => Ok(render_skill_usage(&snapshot)),
            Err(rcode_core::CoreError::LimitExceeded { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }
}
