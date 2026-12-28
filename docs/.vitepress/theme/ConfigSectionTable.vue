<template>
  <div v-if="sectionDoc" class="rcode-ref-card">
    <div v-if="showPolicy && hasPolicy" class="rcode-policy-strip">
      <span class="rcode-policy-item">
        <span class="rcode-policy-key">owner</span>
        <code>{{ sectionDoc.owner }}</code>
      </span>
      <span v-if="sectionDoc.section_absent" class="rcode-policy-item">
        <span class="rcode-policy-key">absent</span>
        <code>{{ sectionDoc.section_absent }}</code>
      </span>
      <span v-if="sectionDoc.section_null" class="rcode-policy-item">
        <span class="rcode-policy-key">null</span>
        <code>{{ sectionDoc.section_null }}</code>
      </span>
      <span v-if="sectionDoc.partial_section" class="rcode-policy-item">
        <span class="rcode-policy-key">partial</span>
        <code>{{ sectionDoc.partial_section }}</code>
      </span>
      <span v-if="sectionDoc.unknown_fields" class="rcode-policy-item">
        <span class="rcode-policy-key">unknown</span>
        <code>{{ sectionDoc.unknown_fields }}</code>
      </span>
    </div>

    <div class="rcode-ref-toolbar">
      <input
        v-model="query"
        class="rcode-ref-search"
        type="search"
        :placeholder="`Filter [${sectionDoc.name}] fields…`"
        :aria-label="`Filter ${sectionDoc.name} configuration fields`"
      />
      <div v-if="availableTimings.length > 1" class="rcode-ref-pills" role="group" aria-label="Filter by apply timing">
        <button
          type="button"
          class="rcode-ref-pill"
          :class="{ active: activeTiming === 'all' }"
          @click="activeTiming = 'all'"
        >
          All ({{ sectionDoc.fields.length }})
        </button>
        <button
          v-for="timing in availableTimings"
          :key="timing"
          type="button"
          class="rcode-ref-pill"
          :class="{ active: activeTiming === timing }"
          @click="activeTiming = timing"
        >
          {{ formatTimingLabel(timing) }}
        </button>
      </div>
      <button
        v-if="hasExpandable"
        type="button"
        class="rcode-ref-toggle-all"
        @click="toggleExpandAll"
      >
        {{ allExpanded ? 'Collapse nested' : 'Expand nested' }}
      </button>
    </div>

    <div class="rcode-ref-table-wrap">
      <table class="rcode-ref-table">
        <thead>
          <tr>
            <th>Field</th>
            <th>Type</th>
            <th>Default</th>
            <th>Apply</th>
            <th>Description</th>
          </tr>
        </thead>
        <tbody>
          <tr
            v-for="row in flattenedRows"
            :key="row.field.path"
            :class="{ 'is-nested': row.depth > 0, 'is-hidden-field': row.field.hidden }"
          >
            <td class="rcode-col-field">
              <div class="rcode-field-name-row" :style="{ paddingLeft: `${row.depth * 18}px` }">
                <button
                  v-if="row.hasChildren"
                  type="button"
                  class="rcode-expand-btn"
                  :aria-expanded="row.expanded"
                  :aria-label="`Toggle ${row.field.name} nested fields`"
                  @click="toggleRow(row.field.path)"
                >
                  {{ row.expanded ? '▾' : '▸' }}
                </button>
                <span v-else-if="row.depth > 0" class="rcode-tree-dot" aria-hidden="true">└</span>
                <code class="rcode-field-name">{{ row.displayName }}</code>
              </div>
              <div v-if="row.badges.length > 0" class="rcode-badge-row" :style="{ paddingLeft: `${row.depth * 18}px` }">
                <span
                  v-for="badge in row.badges"
                  :key="badge.label"
                  class="rcode-badge"
                  :class="badge.cls"
                >
                  {{ badge.label }}
                </span>
              </div>
            </td>
            <td class="rcode-col-type">
              <code v-if="row.typeLabel" class="rcode-type-code">{{ row.typeLabel }}</code>
              <span v-else class="rcode-muted">—</span>
              <div v-if="row.field.enum_values && row.field.enum_values.length > 0" class="rcode-enum-chips">
                <code v-for="val in row.field.enum_values" :key="val" class="rcode-enum-chip">{{ val }}</code>
              </div>
            </td>
            <td class="rcode-col-default">
              <span v-if="row.field.hidden" class="rcode-muted">&lt;hidden&gt;</span>
              <code v-else-if="row.field.default !== undefined && row.field.default !== null">{{ row.field.default }}</code>
              <span v-else class="rcode-muted">—</span>
            </td>
            <td class="rcode-col-apply">
              <span
                v-if="row.field.apply"
                class="rcode-timing-badge"
                :class="timingClass(row.field.apply)"
              >
                {{ formatTimingLabel(row.field.apply) }}
              </span>
              <span v-else class="rcode-muted">—</span>
              <div v-if="row.field.restart_comparator" class="rcode-comparator-note">
                <code>{{ row.field.restart_comparator }}</code>
              </div>
            </td>
            <td class="rcode-col-desc">
              <span v-if="row.description">{{ row.description }}</span>
              <span v-else class="rcode-muted">—</span>
            </td>
          </tr>
          <tr v-if="flattenedRows.length === 0">
            <td colspan="5" class="rcode-empty-row">No fields match the current filter.</td>
          </tr>
        </tbody>
      </table>
    </div>

    <div
      v-if="showProtected && sectionDoc.protected_paths.length > 0"
      class="rcode-protected-strip"
    >
      <span class="rcode-policy-key">Protected names:</span>
      <code v-for="entry in sectionDoc.protected_paths" :key="entry.path" class="rcode-protected-chip">
        {{ entry.path }}{{ entry.subtree ? '.*' : '' }}
      </code>
    </div>
  </div>
  <div v-else class="rcode-ref-card rcode-empty-row">
    Unknown configuration section: <code>{{ section }}</code>
  </div>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { reference, type ConfigFieldDoc } from './reference'

const props = withDefaults(
  defineProps<{
    section: string
    showPolicy?: boolean
    showProtected?: boolean
  }>(),
  {
    showPolicy: true,
    showProtected: true,
  },
)

const query = ref('')
const activeTiming = ref('all')
const expandedPaths = ref<Set<string>>(new Set())

const sectionDoc = computed(() => reference.sections.find((s) => s.name === props.section))

const hasPolicy = computed(() => {
  const s = sectionDoc.value
  return Boolean(
    s && (s.section_absent || s.section_null || s.partial_section || s.unknown_fields),
  )
})

const availableTimings = computed(() => {
  const s = sectionDoc.value
  if (!s) return []
  const set = new Set<string>()
  for (const field of s.fields) {
    if (field.apply) set.add(field.apply)
  }
  return Array.from(set).sort()
})

const expandablePaths = computed(() => {
  const out: string[] = []
  const walk = (fields: ConfigFieldDoc[]) => {
    for (const field of fields) {
      if (field.children && field.children.length > 0) {
        out.push(field.path)
        walk(field.children)
      }
    }
  }
  if (sectionDoc.value) walk(sectionDoc.value.fields)
  return out
})

const hasExpandable = computed(() => expandablePaths.value.length > 0)

const allExpanded = computed(
  () =>
    expandablePaths.value.length > 0 &&
    expandablePaths.value.every((p) => expandedPaths.value.has(p)),
)

function toggleExpandAll() {
  if (allExpanded.value) {
    expandedPaths.value = new Set()
  } else {
    expandedPaths.value = new Set(expandablePaths.value)
  }
}

function toggleRow(path: string) {
  const next = new Set(expandedPaths.value)
  if (next.has(path)) {
    next.delete(path)
  } else {
    next.add(path)
  }
  expandedPaths.value = next
}

function formatTimingLabel(timing: string): string {
  switch (timing) {
    case 'immediate':
      return 'immediate'
    case 'next_use':
      return 'next use'
    case 'next_turn':
      return 'next turn'
    case 'new_session':
      return 'new session'
    case 'restart':
      return 'restart'
    default:
      return timing
  }
}

function timingClass(timing: string): string {
  switch (timing) {
    case 'immediate':
    case 'next_use':
      return 'is-live'
    case 'next_turn':
    case 'new_session':
      return 'is-scoped'
    case 'restart':
      return 'is-restart'
    default:
      return 'is-neutral'
  }
}

function fieldMatchesQuery(field: ConfigFieldDoc, q: string): boolean {
  if (!q) return true
  const haystack = [
    field.path,
    field.name,
    field.rust_type ?? '',
    field.syntax ?? '',
    field.doc ?? '',
    field.presentation_description ?? '',
    ...(field.enum_values ?? []),
  ]
    .join(' ')
    .toLowerCase()
  if (haystack.includes(q)) return true
  return (field.children ?? []).some((child) => fieldMatchesQuery(child, q))
}

interface BadgeItem {
  label: string
  cls: string
}

interface FlattenedRow {
  field: ConfigFieldDoc
  displayName: string
  depth: number
  hasChildren: boolean
  expanded: boolean
  typeLabel: string
  description: string
  badges: BadgeItem[]
}

const flattenedRows = computed<FlattenedRow[]>(() => {
  const s = sectionDoc.value
  if (!s) return []
  const q = query.value.trim().toLowerCase()
  const rows: FlattenedRow[] = []

  const buildBadges = (field: ConfigFieldDoc): BadgeItem[] => {
    const badges: BadgeItem[] = []
    if (field.hidden) badges.push({ label: 'Hidden', cls: 'is-hidden' })
    if (field.protected) badges.push({ label: 'Protected', cls: 'is-protected' })
    if (field.sensitivity === 'credential') badges.push({ label: 'Credential', cls: 'is-credential' })
    else if (field.sensitivity === 'sensitive') badges.push({ label: 'Sensitive', cls: 'is-sensitive' })
    return badges
  }

  const walk = (fields: ConfigFieldDoc[], depth: number, parentPath: string) => {
    for (const field of fields) {
      if (depth === 0 && activeTiming.value !== 'all' && field.apply !== activeTiming.value) {
        continue
      }
      if (!fieldMatchesQuery(field, q)) continue

      const hasChildren = Boolean(field.children && field.children.length > 0)
      const expanded = Boolean(q) || expandedPaths.value.has(field.path)
      const displayName =
        depth > 0 && field.path.startsWith(`${parentPath}.`)
          ? field.path.slice(parentPath.length + 1)
          : field.name
      const typeLabel = field.rust_type ?? field.syntax ?? ''
      const description = field.doc ?? field.presentation_description ?? ''

      rows.push({
        field,
        displayName,
        depth,
        hasChildren,
        expanded,
        typeLabel,
        description,
        badges: buildBadges(field),
      })

      if (hasChildren && expanded && field.children) {
        walk(field.children, depth + 1, field.path)
      }
    }
  }

  walk(s.fields, 0, '')
  return rows
})
</script>
