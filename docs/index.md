---
layout: home

hero:
  name: rcode
  text: Spec-driven AI coding agent in Rust
  tagline: A domain-free async microkernel with compile-time extension discovery, local session storage, context compaction, and standalone presets.
  image:
    src: /hero-diagram.svg
    alt: rcode microkernel and extension topology
  actions:
    - theme: brand
      text: Get Started
      link: /guide/getting-started
    - theme: alt
      text: Explore Presets
      link: /presets/
    - theme: alt
      text: Configuration
      link: /configuration/

features:
  - icon: '<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="3"/><path d="M12 2v3M12 19v3M4.93 4.93l2.12 2.12M16.95 16.95l2.12 2.12M2 12h3M19 12h3M4.93 19.07l2.12-2.12M16.95 7.05l2.12-2.12"/></svg>'
    title: Domain-free async microkernel
    details: Hierarchical Scope cancellation, typed services, ordered hooks, reliable and broadcast event buses, atomic hot reload, and ordered graceful drain.
  - icon: '<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><path d="M14 17.5h7M17.5 14v7"/></svg>'
    title: Compile-time static discovery
    details: rcode-build generates deterministic registration code from direct Cargo dependencies declaring package metadata—zero dlopen or scripting runtime overhead.
  - icon: '<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z"/><path d="m9 12 2 2 4-4"/></svg>'
    title: Pure-Rust networking and TLS
    details: HTTP and TLS run on reqwest with rustls, ring, and bundled WebPKI roots, keeping builds free of openssl-sys and native-tls.
  - icon: '<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v6c0 1.66 3.58 3 8 3s8-1.34 8-3V5"/><path d="M4 11v6c0 1.66 3.58 3 8 3s8-1.34 8-3v-6"/></svg>'
    title: Local storage, context, and images
    details: Append-only JSONL sessions, a bootstrap-selected data root with fixed shared/local storage, reversible context compaction, and bounded PNG, JPEG, and WebP inputs. See [session store](/configuration/session-store), [data store](/configuration/data-store), and [context management](/configuration/context-management).
  - icon: '<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="4 17 10 11 4 5"/><line x1="12" y1="19" x2="20" y2="19"/></svg>'
    title: Standalone runnable presets
    details: Pick rcode-chatbot for interactive CLI or opt-in TUI, rcode-daemon for headless JSON-RPC 2.0, or rcode-minimal as a clean composition starter.
  - icon: '<svg xmlns="http://www.w3.org/2000/svg" width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 2v4M12 18v4M4.93 4.93l2.83 2.83M16.24 16.24l2.83 2.83M2 12h4M18 12h4"/><circle cx="12" cy="12" r="4"/></svg>'
    title: Zero-modification extensibility
    details: Register custom tools, hooks, LLM providers, or hot-reloadable config namespaces via user extensions without patching core or official crates.
---

<div class="rcode-home-section">
  <div class="rcode-section-header">
    <span class="rcode-section-kicker">Quick Start</span>
    <h2 class="rcode-section-title">From zero to your first session in two steps</h2>
    <p class="rcode-section-desc">Add a provider to <code>~/.rcode/shared/config.toml</code> (Unix: <code>$HOME/.rcode/shared/config.toml</code>; Windows: <code>%USERPROFILE%\.rcode\shared\config.toml</code>), export your API key, and launch from the repository root using <code>cargo rcode-preset</code>.</p>
    <p class="rcode-section-desc"><code>~/.rcode</code> is the default data root; select another with <code>--data-dir</code> or <code>RCODE_DATA_DIR</code>, and the default config becomes <code>&lt;DataRoot&gt;/shared/config.toml</code>.</p>
    <p class="rcode-section-desc">If the default file is missing and no explicit selector is set, <code>rcode-chatbot</code> or <code>rcode-daemon</code> creates parent directories and a comment-only starter at startup; add a provider to that file before using an LLM. If no data root or home is available, or creation fails, startup warns and continues without a config file using preset/built-in defaults.</p>
    <p class="rcode-section-desc">Set <code>RCODE_CONFIG</code> to override the default path.</p>
  </div>

  <div class="rcode-quickstart-grid">
    <div class="rcode-panel">
      <div class="rcode-panel-title">
        <span>1. Configure provider</span>
        <span class="rcode-panel-badge">~/.rcode/shared/config.toml</span>
      </div>

```toml
[llm_providers.providers.openai]
kind = "openai"
# api_key_env defaults to "OPENAI_API_KEY"
# base_url defaults to "https://api.openai.com/v1"
```

  </div>

  <div class="rcode-panel">
      <div class="rcode-panel-title">
        <span>2. Run interactive assistant</span>
        <span class="rcode-panel-badge">CLI / TUI</span>
      </div>

```sh
export OPENAI_API_KEY="sk-..."

# Run from the repository root (line-oriented CLI by default; release profile)
cargo rcode-preset run chatbot

# Full-screen TUI (activates automatically on a TTY)
cargo rcode-preset run chatbot --features tui

# Direct stock build without local composition
cargo run --release --manifest-path rcode/presets/chatbot/Cargo.toml
```

  </div>
  </div>
</div>

<div class="rcode-home-section">
  <div class="rcode-section-header">
    <span class="rcode-section-kicker">Presets</span>
    <h2 class="rcode-section-title">Choose the binary shape that fits your workflow</h2>
    <p class="rcode-section-desc">Each preset ships with an isolated <code>Cargo.lock</code> and runs the core graceful-drain lifecycle. Global checkpoints and startup restore are not used.</p>
  </div>

  <PresetCards />
</div>
