<template>
  <div class="rcode-ref-card">
    <div class="rcode-ref-toolbar">
      <input
        v-model="query"
        class="rcode-ref-search"
        type="search"
        placeholder="Filter shared slash commands…"
        aria-label="Filter shared slash commands"
      />
      <span class="rcode-ref-count">{{ filteredCommands.length }} / {{ reference.commands.length }} commands</span>
    </div>
    <div class="rcode-ref-table-wrap">
      <table class="rcode-ref-table">
        <thead>
          <tr>
            <th>Command</th>
            <th>Usage</th>
            <th>History</th>
            <th>Summary</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="cmd in filteredCommands" :key="cmd.name">
            <td>
              <code>{{ cmd.name }}</code>
              <div v-if="cmd.aliases && cmd.aliases.length > 0" class="rcode-badge-row">
                <code v-for="alias in cmd.aliases" :key="alias" class="rcode-enum-chip">{{ alias }}</code>
              </div>
            </td>
            <td>
              <pre class="rcode-usage-pre"><code>{{ cmd.usage }}</code></pre>
            </td>
            <td>
              <span class="rcode-badge is-neutral">{{ cmd.history }}</span>
              <span v-if="!cmd.echo" class="rcode-badge is-sensitive" style="margin-left: 4px;">no echo</span>
            </td>
            <td>{{ cmd.summary }}</td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { reference } from './reference'

const query = ref('')

const filteredCommands = computed(() => {
  const q = query.value.trim().toLowerCase()
  if (!q) return reference.commands
  return reference.commands.filter((cmd) =>
    [cmd.name, cmd.usage, cmd.summary, ...(cmd.aliases ?? [])]
      .join(' ')
      .toLowerCase()
      .includes(q),
  )
})
</script>
