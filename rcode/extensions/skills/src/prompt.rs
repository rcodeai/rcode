//! Fixed index-first `SkillUsage` system prompt provider (`SKL-API-05`, `SPM-API-02`).

use crate::state::SkillsShared;
use rcode_core::CoreResult;
use rcode_system_prompt_contract::{
    PromptContext, PromptPlacement, PromptSectionKind, SystemPromptProvider,
};
use std::sync::Arc;

pub(crate) const SKILL_USAGE_HINT: &str = "Read skill://index to find skills. Before use, read the entire skill://skills/<id>/SKILL.md, continuing if truncated. Resolve resources under skill://skills/<id>/files/<rel>. Reads do not activate skills or grant permissions.";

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

    fn render(&self, _ctx: &PromptContext<'_>) -> CoreResult<Option<String>> {
        let enabled = self
            .shared
            .current()
            .is_some_and(|state| state.config.enabled);
        Ok(enabled.then(|| SKILL_USAGE_HINT.to_owned()))
    }
}
