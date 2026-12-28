import type { Theme } from 'vitepress'
import DefaultTheme from 'vitepress/theme'
import CommandReferenceTable from './CommandReferenceTable.vue'
import ConfigOverviewTables from './ConfigOverviewTables.vue'
import ConfigSectionTable from './ConfigSectionTable.vue'
import ExtensionInventoryTable from './ExtensionInventoryTable.vue'
import PresetCards from './PresetCards.vue'
import './style.css'

export default {
  extends: DefaultTheme,
  enhanceApp({ app }) {
    app.component('PresetCards', PresetCards)
    app.component('ConfigSectionTable', ConfigSectionTable)
    app.component('ConfigOverviewTables', ConfigOverviewTables)
    app.component('ExtensionInventoryTable', ExtensionInventoryTable)
    app.component('CommandReferenceTable', CommandReferenceTable)
  },
} satisfies Theme
