//! Managed shell execution and authorization regressions in a dedicated worker-capable executable.

mod common;

#[cfg(unix)]
#[test]
fn shell_status_output_and_utf8() {
    common::run_shell_scenario("output");
}

#[cfg(unix)]
#[test]
fn shell_streaming_cancellation_and_quiesce() {
    common::run_shell_scenario("stream-cancel");
}

#[cfg(unix)]
#[test]
fn timeout_terminates_the_worker_and_its_descendants() {
    common::run_shell_scenario("timeout");
}

#[cfg(unix)]
#[test]
fn split_utf8_is_reassembled_across_real_stream_reads() {
    common::run_shell_scenario("split-utf8");
}

#[cfg(unix)]
#[test]
fn oversized_private_capture_keeps_full_utf8_and_skips_nonzero_exit() {
    common::run_shell_scenario("private-capture");
}

#[test]
fn shell_description_is_required_bounded_and_reaches_approvals() {
    common::run_shell_scenario("description");
}

#[cfg(unix)]
#[test]
fn shell_user_denial_feedback_precedes_output_and_prevents_effects() {
    common::run_shell_scenario("denial");
}

#[cfg(unix)]
#[test]
fn shell_refusal_provenance_is_exact_and_prevents_effects() {
    common::run_shell_scenario("refusal-provenance");
}

#[cfg(unix)]
#[test]
fn denied_redirects_and_sources_have_no_effects() {
    common::run_shell_scenario("denied-effects");
}

#[cfg(unix)]
#[test]
fn redirect_approval_uses_actual_operator_once() {
    common::run_shell_scenario("redirect-operators");
}

#[cfg(unix)]
#[test]
fn startup_loads_isolated_home_and_gates_profile_function() {
    let home = tempfile::TempDir::new().expect("isolated home");
    std::fs::write(home.path().join(".bash_profile"),
        "PROFILE_VALUE=profile\nstartup_fn() { echo profile-function-body; }\n")
        .expect("profile");
    std::fs::write(home.path().join(".bashrc"), "RC_VALUE=rc\n").expect("bashrc");
    common::run_shell_scenario_with_home("startup", Some(home.path()));
}

#[cfg(unix)]
#[test]
fn pipeline_substitution_and_nested_denial() {
    common::run_shell_scenario("nested");
}

#[cfg(unix)]
#[test]
fn managed_shell_jobs() {
    common::run_shell_scenario("managed-jobs");
}

#[cfg(unix)]
#[test]
fn managed_shell_job_denial() {
    common::run_shell_scenario("managed-job-denial");
}

#[cfg(unix)]
#[test]
fn managed_shell_job_cancellation() {
    common::run_shell_scenario("managed-job-cancel");
}

#[cfg(unix)]
#[test]
fn managed_shell_job_transport_security() {
    common::run_shell_scenario("managed-job-transport");
}

#[cfg(unix)]
#[test]
fn managed_shell_job_unwaited_cleanup() {
    common::run_shell_scenario("managed-job-unwaited");
}

#[cfg(unix)]
#[test]
fn pushd_cannot_change_cwd_outside_workspace() {
    common::run_shell_scenario("pushd");
}

#[cfg(unix)]
#[test]
fn refusal_with_child_holding_pipes_preserves_user_advice() {
    common::run_shell_scenario("keep-pipe-refusal");
}

#[cfg(unix)]
#[test]
fn startup_runs_in_trusted_cwd_independent_of_agent_cwd() {
    let home = tempfile::TempDir::new().expect("isolated home");
    let record = home.path().join("startup-cwd.txt");
    let profile = format!(
        "pwd >> '{}'\n",
        record.display().to_string().replace('\'', "'\\''")
    );
    std::fs::write(home.path().join(".bash_profile"), profile).expect("profile");
    std::fs::write(home.path().join(".bashrc"), "true\n").expect("bashrc");
    common::run_shell_scenario_with_home("startup-cwd", Some(home.path()));
}

#[cfg(unix)]
#[test]
fn shell_env_post_hook_extra_and_bounded_segments() {
    common::run_shell_scenario("env-extra");
}

#[cfg(unix)]
#[test]
fn startup_early_exit_cannot_report_command_success() {
    let home = tempfile::TempDir::new().expect("isolated home");
    std::fs::write(home.path().join(".bash_profile"), "exit 0\n").expect("profile");
    std::fs::write(home.path().join(".bashrc"), "true\n").expect("bashrc");
    common::run_shell_scenario_with_home("startup-early-exit", Some(home.path()));
}
