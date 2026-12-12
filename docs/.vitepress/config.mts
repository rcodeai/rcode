import { defineConfig } from 'vitepress'

export default defineConfig({
  title: 'rcode',
  description: 'Extensible, spec-driven AI coding agent in Rust',
  base: '/rcode/',
  head: [['link', { rel: 'icon', type: 'image/svg+xml', href: '/rcode/logo.svg' }]],
  lastUpdated: true,
  themeConfig: {
    logo: '/logo.svg',
    nav: [
      { text: 'Guide', link: '/guide/getting-started', activeMatch: '/guide/' },
      { text: 'Presets', link: '/presets/', activeMatch: '/presets/' },
      { text: 'Configuration', link: '/configuration/', activeMatch: '/configuration/' },
      { text: 'Developer', link: '/developer/architecture', activeMatch: '/developer/' },
    ],
    sidebar: {
      '/guide/': [
        { text: 'Getting Started', link: '/guide/getting-started' },
        { text: 'Lifecycle & Signals', link: '/guide/lifecycle' },
      ],
      '/presets/': [
        { text: 'Overview', link: '/presets/' },
        { text: 'Chatbot', link: '/presets/chatbot' },
        { text: 'Daemon', link: '/presets/daemon' },
        { text: 'Minimal', link: '/presets/minimal' },
      ],
      '/configuration/': [
        { text: 'Overview & Precedence', link: '/configuration/' },
        { text: '[llm_providers]', link: '/configuration/llm-providers' },
        { text: '[agent_runtime]', link: '/configuration/agent-runtime' },
        { text: '[session_store]', link: '/configuration/session-store' },
        { text: '[tool_runtime]', link: '/configuration/tool-runtime' },
        { text: '[checkpoint]', link: '/configuration/checkpoint' },
        { text: '[config_loader]', link: '/configuration/config-loader' },
        { text: '[frontend]', link: '/configuration/frontend' },
        { text: '[frontend.cli]', link: '/configuration/frontend-cli' },
        { text: '[frontend.daemon]', link: '/configuration/frontend-daemon' },
        { text: '[observability]', link: '/configuration/observability' },
      ],
      '/developer/': [
        { text: 'Architecture', link: '/developer/architecture' },
        { text: 'Extensions', link: '/developer/extensions' },
        { text: 'Development & Testing', link: '/developer/development' },
      ],
    },
    search: { provider: 'local' },
    socialLinks: [{ icon: 'github', link: 'https://github.com/rcodeai/rcode' }],
  },
})
