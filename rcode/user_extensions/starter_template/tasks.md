# Starter Template Checklist

## Implementation

- [x] Export the metadata-discovered factory and a stateless `StarterTemplateExtension` with soft ordering after `config_loader` and `tool_runtime`.
- [x] Add strict, defaulted `starter_template` configuration and a value-free `HOOK_CONFIG_VALIDATE` validator.
- [x] Register the `session.before_turn` guard and `echo_note` through the shared `ToolRegistry` in `post_init`.
- [x] Implement tool argument validation, configurable note limits, uppercase output, and UTF-8-safe `WorkspacePolicy::max_output_bytes` truncation without I/O.
- [x] Add isolated scope tests for factory/registration, hook outcomes, invalid and committed reloads, and tool behavior.
- [x] Add an isolated engine initialization/shutdown test with one `InMemoryCheckpointBackend` and explicit `Stateless` root participation.
- [x] Document copying, renaming, and adding the template as a dependency of the `minimal` or `chatbot` preset.

## Verification (Main)

- [x] Run the starter template tests after the implementation lands.
- [x] Confirm the crate compiles without warnings.
- [x] Confirm the hot-reload, UTF-8 output-budget, hook-control-flow, and in-memory engine lifecycle acceptance criteria.
