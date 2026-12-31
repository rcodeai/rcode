#[path = "common/provider_plugin.rs"]
mod provider_plugin;
#[path = "common/context_wire.rs"]
mod context_wire;
#[path = "common/context_harness.rs"]
mod context_harness;

fn main() {
    rcode_tool_runtime::dispatch_shell_worker();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("create context wire shell test runtime");
    runtime.block_on(
        context_harness::oversized_shell_artifact_hint_persists_across_jsonl_reopen_and_reads_exact_tail(),
    );
}
