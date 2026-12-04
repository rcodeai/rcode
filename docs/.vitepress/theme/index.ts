import type { Theme } from 'vitepress'
import DefaultTheme from 'vitepress/theme'
import PresetCards from './PresetCards.vue'
import './style.css'

export default {
  extends: DefaultTheme,
  enhanceApp({ app }) {
    app.component('PresetCards', PresetCards)
  },
} satisfies Theme
