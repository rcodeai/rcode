<template>
  <div class="rcode-presets-grid">
    <a class="rcode-preset-card" :href="withBase('/presets/chatbot')">
      <div>
        <div class="rcode-preset-top">
          <span class="rcode-preset-name">rcode-chatbot</span>
          <span class="rcode-preset-tag">Interactive</span>
        </div>
        <p class="rcode-preset-desc">
          Multi-session terminal assistant with slash commands, hot-reloadable config, and an optional ratatui interface.
        </p>
      </div>
      <div>
        <div class="rcode-preset-meta">
          <span class="rcode-preset-chip">CLI / --features tui</span>
          <span class="rcode-preset-chip">JSONL</span>
          <span class="rcode-preset-chip">~/.rcode/shared/config.toml</span>
        </div>
        <div class="rcode-preset-link" style="margin-top: 12px;">Read Chatbot guide →</div>
      </div>
    </a>

    <a class="rcode-preset-card" :href="withBase('/presets/daemon')">
      <div>
        <div class="rcode-preset-top">
          <span class="rcode-preset-name">rcode-daemon</span>
          <span class="rcode-preset-tag">Headless</span>
        </div>
        <p class="rcode-preset-desc">
          Background JSON-RPC 2.0 service over loopback TCP, stdio NDJSON, or Unix sockets with rate limiting and scheduled prompts.
        </p>
      </div>
      <div>
        <div class="rcode-preset-meta">
          <span class="rcode-preset-chip">JSON-RPC 2.0</span>
          <span class="rcode-preset-chip">Schedules</span>
          <span class="rcode-preset-chip">~/.rcode/shared/config.toml</span>
        </div>
        <div class="rcode-preset-link" style="margin-top: 12px;">Read Daemon guide →</div>
      </div>
    </a>

    <a class="rcode-preset-card" :href="withBase('/presets/minimal')">
      <div>
        <div class="rcode-preset-top">
          <span class="rcode-preset-name">rcode-minimal</span>
          <span class="rcode-preset-tag">Starter</span>
        </div>
        <p class="rcode-preset-desc">
          Minimal composition wiring only the microkernel and file-backed checkpoints as a clean base for custom applications.
        </p>
      </div>
      <div>
        <div class="rcode-preset-meta">
          <span class="rcode-preset-chip">Core + Checkpoint</span>
          <span class="rcode-preset-chip">No config loader</span>
        </div>
        <div class="rcode-preset-link" style="margin-top: 12px;">Read Minimal guide →</div>
      </div>
    </a>
  </div>
</template>

<script setup lang="ts">
import { withBase } from 'vitepress'
</script>
