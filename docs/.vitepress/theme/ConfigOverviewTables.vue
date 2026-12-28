<template>
  <div v-if="kind === 'sections'" class="rcode-ref-card">
    <div class="rcode-ref-table-wrap">
      <table class="rcode-ref-table">
        <thead>
          <tr>
            <th>Section</th>
            <th>Fields</th>
            <th>Restart</th>
            <th>Omitted / partial</th>
            <th>Page</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="sec in reference.sections" :key="sec.name">
            <td><code>[{{ sec.name }}]</code></td>
            <td>{{ sec.fields.length }}</td>
            <td>{{ restartCount(sec.name) }}</td>
            <td>
              <span v-if="sec.section_absent" class="rcode-muted">
                absent: <code>{{ sec.section_absent }}</code>
              </span>
              <span v-if="sec.partial_section" class="rcode-muted">
                · partial: <code>{{ sec.partial_section }}</code>
              </span>
              <span v-if="!sec.section_absent && !sec.partial_section" class="rcode-muted">—</span>
            </td>
            <td>
              <a v-if="sectionLink(sec.name)" :href="withBase(sectionLink(sec.name)!.link)">
                {{ sectionLink(sec.name)!.label }}
              </a>
              <span v-else class="rcode-muted">—</span>
            </td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>

  <div v-else-if="kind === 'restart'" class="rcode-ref-card">
    <div class="rcode-ref-table-wrap">
      <table class="rcode-ref-table">
        <thead>
          <tr>
            <th>Setting</th>
            <th>Section</th>
            <th>Comparator</th>
            <th>Description</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="item in reference.restart_fields" :key="item.path">
            <td><code>{{ item.path }}</code></td>
            <td>
              <a v-if="sectionLink(item.section)" :href="withBase(sectionLink(item.section)!.link)">
                <code>[{{ item.section }}]</code>
              </a>
              <code v-else>[{{ item.section }}]</code>
            </td>
            <td><code>{{ item.comparator_id }}</code></td>
            <td>{{ item.description || '—' }}</td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>

  <div v-else-if="kind === 'preset-defaults'" class="rcode-ref-card">
    <div class="rcode-ref-table-wrap">
      <table class="rcode-ref-table">
        <thead>
          <tr>
            <th>Preset</th>
            <th>Setting</th>
            <th>Preset default</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="item in reference.preset_defaults" :key="`${item.preset}:${item.section}.${item.key}`">
            <td><code>rcode-{{ item.preset }}</code></td>
            <td><code>{{ item.section }}.{{ item.key }}</code></td>
            <td><code>{{ item.value }}</code></td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>
</template>

<script setup lang="ts">
import { withBase } from 'vitepress'
import { reference, SECTION_LINKS } from './reference'

defineProps<{
  kind: 'sections' | 'restart' | 'preset-defaults'
}>()

function sectionLink(name: string) {
  return SECTION_LINKS[name]
}

function restartCount(sectionName: string): number {
  return reference.restart_fields.filter((f) => f.section === sectionName).length
}
</script>
