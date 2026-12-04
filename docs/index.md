---
layout: home

hero:
  name: rcode
  text: Extensible, spec-driven AI coding agent
  tagline: A Rust microkernel with compile-time extension discovery and standalone presets.
  actions:
    - theme: brand
      text: Get Started
      link: /guide/getting-started
    - theme: alt
      text: Architecture
      link: /developer/architecture
    - theme: alt
      text: GitHub
      link: https://github.com/rcodeai/rcode

features:
  - title: Domain-free async microkernel
    details: Hierarchical Scope cancellation, typed services, ordered hooks, reliable and broadcast event buses, versioned config snapshots with atomic hot reload, and cooperative checkpoint/restore orchestration.
  - title: Compile-time static discovery
    details: rcode-build generates deterministic registration code from active direct Cargo dependencies declaring package metadata—without dlopen or a scripting runtime.
  - title: Pure-Rust networking and TLS
    details: HTTP and TLS use reqwest with rustls, ring, and bundled WebPKI roots, avoiding openssl-sys and native-tls.
  - title: Crash-safe persistence and checkpoints
    details: Append-only JSONL session storage with fsync_on_append enabled by default in presets and cross-process leases, paired with generational file-backed graceful checkpoints.
  - title: Standalone presets
    details: Choose rcode-chatbot for an interactive CLI or opt-in TUI, rcode-daemon for headless JSON-RPC 2.0, or rcode-minimal as a custom-composition starter.
  - title: Zero-modification extensibility
    details: Add custom tools, hooks, providers, or hot-reloadable configuration namespaces through user extensions without modifying core, protocol, or official extension code.
---
