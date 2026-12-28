<template>
  <div class="rcode-ref-card">
    <div class="rcode-ref-toolbar">
      <input
        v-model="query"
        class="rcode-ref-search"
        type="search"
        placeholder="Filter official extensions…"
        aria-label="Filter official extensions"
      />
      <span class="rcode-ref-count">{{ filteredExtensions.length }} / {{ reference.extensions.length }} crates</span>
    </div>
    <div class="rcode-ref-table-wrap">
      <table class="rcode-ref-table">
        <thead>
          <tr>
            <th>Package</th>
            <th>Path</th>
            <th>Features</th>
            <th>Description</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="ext in filteredExtensions" :key="ext.package">
            <td>
              <code>{{ ext.package }}</code>
              <div v-if="ext.auto_discoverable" class="rcode-badge-row">
                <span class="rcode-badge is-live">auto-discovered</span>
              </div>
            </td>
            <td>
              <a
                :href="`https://github.com/rcodeai/rcode/tree/main/rcode/extensions/${ext.dir}/`"
                target="_blank"
                rel="noreferrer"
              >
                <code>rcode/extensions/{{ ext.dir }}/</code>
              </a>
            </td>
            <td>
              <div v-if="ext.features && ext.features.length > 0" class="rcode-enum-chips">
                <code v-for="feat in ext.features" :key="feat" class="rcode-enum-chip">{{ feat }}</code>
              </div>
              <span v-else class="rcode-muted">—</span>
            </td>
            <td>{{ ext.description }}</td>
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

const filteredExtensions = computed(() => {
  const q = query.value.trim().toLowerCase()
  if (!q) return reference.extensions
  return reference.extensions.filter((ext) =>
    [ext.package, ext.dir, ext.description, ...(ext.features ?? [])]
      .join(' ')
      .toLowerCase()
      .includes(q),
  )
})
</script>
