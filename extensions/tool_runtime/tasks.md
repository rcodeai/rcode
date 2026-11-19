# Tool Runtime Tasks (`rcode-tool-runtime`)

- [ ] Crate scaffolding at `extensions/tool_runtime/Cargo.toml` (with `[package.metadata.rcode]`) and `src/lib.rs` (`TOOL-API-01`, `TOOL-EXC-01..05`)
- [ ] `ToolRuntimeConfig`, `HOOK_CONFIG_VALIDATE`, and hot-reload update of root `keys::WORKSPACE_POLICY` (`TOOL-API-02`)
- [ ] Structured JSON `ToolCallRequest` validator (`ParamType`, required checks, defaults, unknown keys) (`TOOL-API-03`, `TOOL-ACC-02`)
- [ ] `dyn ToolExecutor` concurrent ordered batch executor using caller's `&Scope`, firing `tool.before_execute`/`after_execute`/`on_error`, and publishing observational `tool.batch.*` / `tool.call.*` events (`TOOL-API-03`, `TOOL-ACC-05`)
- [ ] Built-in `read_file` and `write_file` tools with canonical ancestor symlink-safe path containment and same-directory temp-file atomic rename (`TOOL-API-04`, `TOOL-ACC-03`)
- [ ] Built-in `execute_command` (deny-by-default, direct argv, timeout/cancel kill, UTF-8 safe byte cap) and `spawn_subagent` bridge tool (`TOOL-API-04`, `TOOL-ACC-04`)
- [ ] Unit tests covering `TOOL-ACC-01..05`
