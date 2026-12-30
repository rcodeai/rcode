//! Registered context status keys (CTX-API-02, PROTO-API-09, PROTO-API-11).

use std::sync::Arc;
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    ContextStatus, StatusBarItemProvider, StatusBarRegistry, StatusDisplayInput,
    StatusValueDemand, StatusValueKind, StatusVariableDeclaration,
};

#[derive(Clone, Copy)]
enum ContextStatusKey {
    InputBudget,
    Input,
    Output,
    Used,
    Window,
}

impl ContextStatusKey {
    const ALL: [Self; 5] = [
        Self::InputBudget,
        Self::Input,
        Self::Output,
        Self::Used,
        Self::Window,
    ];

    const fn key(self) -> &'static str {
        match self {
            Self::InputBudget => "context_input_budget_tokens",
            Self::Input => "context_input_tokens",
            Self::Output => "context_output_tokens",
            Self::Used => "context_used_tokens",
            Self::Window => "context_window_tokens",
        }
    }

    const fn description(self) -> &'static str {
        match self {
            Self::InputBudget => "effective context input budget after the configured output reserve",
            Self::Input => "measured input tokens of the latest accepted request",
            Self::Output => "measured output tokens of the latest accepted request",
            Self::Used => "measured context input plus output tokens of the latest accepted request",
            Self::Window => "effective routed context window of the latest accepted request",
        }
    }

    fn value(self, status: &ContextStatus) -> Option<String> {
        let observation = status.observation.as_ref();
        let count = match self {
            Self::InputBudget => status.input_budget,
            Self::Input => observation?.input_tokens,
            Self::Output => observation?.output_tokens,
            Self::Used => status.used_tokens,
            Self::Window => observation?.context_window,
        };
        count.map(|tokens| tokens.to_string())
    }
}

struct ContextStatusProvider(ContextStatusKey);

impl StatusBarItemProvider for ContextStatusProvider {
    fn declaration(&self) -> StatusVariableDeclaration {
        StatusVariableDeclaration {
            key: self.0.key(),
            description: self.0.description(),
            kind: StatusValueKind::Count,
            demand: StatusValueDemand {
                context: true,
                ..StatusValueDemand::default()
            },
        }
    }

    fn value(&self, input: &StatusDisplayInput<'_>) -> Option<String> {
        self.0.value(input.context?)
    }
}

pub(crate) fn register(scope: &Scope) -> CoreResult<()> {
    let registry = scope.get_or_init_service(|| Arc::new(StatusBarRegistry::default()));
    register_providers(&registry)
}

fn register_providers(registry: &StatusBarRegistry) -> CoreResult<()> {
    for key in ContextStatusKey::ALL {
        registry.register(Arc::new(ContextStatusProvider(key)))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{ContextObservation, ModelSpec};
    use std::collections::BTreeMap;

    const KEYS: [&str; 5] = [
        "context_input_budget_tokens",
        "context_input_tokens",
        "context_output_tokens",
        "context_used_tokens",
        "context_window_tokens",
    ];
    const TEMPLATES: [&str; 5] = [
        "{context_input_budget_tokens}",
        "{context_input_tokens}",
        "{context_output_tokens}",
        "{context_used_tokens}",
        "{context_window_tokens}",
    ];

    fn registry() -> StatusBarRegistry {
        let registry = StatusBarRegistry::default();
        register_providers(&registry).expect("register context status providers");
        registry
    }

    fn observation(input: Option<u64>, output: Option<u64>, window: Option<u64>) -> ContextObservation {
        ContextObservation {
            model: ModelSpec::parse("provider/model:default").expect("model spec"),
            input_tokens: input,
            output_tokens: output,
            context_window: window,
        }
    }

    fn values(registry: &StatusBarRegistry, status: Option<&ContextStatus>) -> BTreeMap<String, String> {
        let input = StatusDisplayInput {
            context: status,
            ..StatusDisplayInput::default()
        };
        registry.select(TEMPLATES).values(&input)
    }

    #[test]
    fn declares_five_count_keys_with_unchanged_context_demand() {
        let registry = registry();
        let declarations = registry.declarations();
        let keys: Vec<&str> = declarations.iter().map(|declaration| declaration.key).collect();
        assert_eq!(keys, KEYS);
        for declaration in declarations {
            assert_eq!(declaration.kind, StatusValueKind::Count);
            assert!(declaration.demand.context);
            assert_eq!(
                StatusValueDemand {
                    context: false,
                    ..declaration.demand
                },
                StatusValueDemand::default()
            );
            assert!(!declaration.description.is_empty());
        }
    }

    #[test]
    fn projects_zero_missing_overflow_and_independent_fields() {
        let registry = registry();

        let zero = ContextStatus {
            observation: Some(observation(Some(0), Some(0), Some(0))),
            used_tokens: Some(0),
            input_budget: Some(0),
        };
        let projected = values(&registry, Some(&zero));
        for key in KEYS {
            assert_eq!(projected.get(key).map(String::as_str), Some("0"), "{key}");
        }

        assert!(values(&registry, None).is_empty());
        assert!(values(&registry, Some(&ContextStatus::default())).is_empty());

        let overflowed_sum = ContextStatus {
            observation: Some(observation(Some(7), Some(5), Some(100))),
            used_tokens: None,
            input_budget: Some(85),
        };
        let projected = values(&registry, Some(&overflowed_sum));
        assert!(!projected.contains_key("context_used_tokens"));
        assert_eq!(projected.get("context_input_tokens").map(String::as_str), Some("7"));
        assert_eq!(projected.get("context_output_tokens").map(String::as_str), Some("5"));
        assert_eq!(projected.get("context_window_tokens").map(String::as_str), Some("100"));
        assert_eq!(projected.get("context_input_budget_tokens").map(String::as_str), Some("85"));

        let missing_fields = ContextStatus {
            observation: Some(observation(Some(9), None, None)),
            used_tokens: None,
            input_budget: None,
        };
        let projected = values(&registry, Some(&missing_fields));
        assert_eq!(projected.len(), 1);
        assert_eq!(projected.get("context_input_tokens").map(String::as_str), Some("9"));

        let without_observation = ContextStatus {
            observation: None,
            used_tokens: Some(3),
            input_budget: Some(85),
        };
        let projected = values(&registry, Some(&without_observation));
        assert_eq!(projected.len(), 2);
        assert_eq!(projected.get("context_used_tokens").map(String::as_str), Some("3"));
        assert_eq!(projected.get("context_input_budget_tokens").map(String::as_str), Some("85"));
    }

    #[test]
    fn removed_composite_and_unregistered_names_are_absent() {
        let registry = registry();
        let removed = registry.select(["{context}", "{background_busy}", "{context|compact}"]);
        assert!(removed.declarations().is_empty());
        assert!(removed.values(&StatusDisplayInput::default()).is_empty());

        let selected = registry.select(["{context_used_tokens|compact}"]);
        assert_eq!(selected.declarations().len(), 1);
        assert_eq!(selected.declarations()[0].key, "context_used_tokens");
    }
}
