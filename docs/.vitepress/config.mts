import { defineConfig } from 'vitepress'

export default defineConfig({
  title: 'rcode',
  description: 'Extensible, spec-driven AI coding agent in Rust',
  base: '/rcode/',
  head: [['link', { rel: 'icon', type: 'image/svg+xml', href: '/rcode/logo.svg' }]],
  lastUpdated: true,
  themeConfig: {
    logo: '/logo.svg',
    outline: { level: [2, 3], label: 'On this page' },
    nav: [
      { text: 'Guide', link: '/guide/getting-started', activeMatch: '/guide/' },
      { text: 'Presets', link: '/presets/', activeMatch: '/presets/' },
      { text: 'Configuration', link: '/configuration/', activeMatch: '/configuration/' },
      { text: 'Developer', link: '/developer/architecture', activeMatch: '/developer/' },
    ],
    sidebar: {
      '/guide/': [
        {
          text: 'Guide',
          items: [
            { text: 'Getting Started', link: '/guide/getting-started' },
            { text: 'Lifecycle & Signals', link: '/guide/lifecycle' },
          ],
        },
      ],
      '/presets/': [
        {
          text: 'Presets',
          items: [
            { text: 'Overview', link: '/presets/' },
            { text: 'Chatbot', link: '/presets/chatbot' },
            { text: 'Daemon', link: '/presets/daemon' },
            { text: 'Minimal', link: '/presets/minimal' },
          ],
        },
      ],
      '/configuration/': [
        {
          text: 'Overview',
          collapsed: false,
          items: [{ text: 'Overview & Precedence', link: '/configuration/' }],
        },
        {
          text: 'Providers & Security',
          collapsed: false,
          items: [
            { text: '[llm_providers]', link: '/configuration/llm-providers' },
            {
              text: '[llm_balancer]',
              link: '/configuration/llm-providers#usage-limits-and-virtual-providers',
            },
            { text: '[vault]', link: '/configuration/vault' },
          ],
        },
        {
          text: 'Agent & Execution',
          collapsed: false,
          items: [
            { text: '[agent_runtime]', link: '/configuration/agent-runtime' },
            { text: '[tool_runtime]', link: '/configuration/tool-runtime' },
            { text: '[shell]', link: '/configuration/tool-runtime#shell-configuration' },
            { text: '[session_store]', link: '/configuration/session-store' },
            { text: '[checkpoint]', link: '/configuration/checkpoint' },
          ],
        },
        {
          text: 'Frontends & Operations',
          collapsed: false,
          items: [
            { text: '[frontend]', link: '/configuration/frontend' },
            { text: '[frontend.cli]', link: '/configuration/frontend-cli' },
            { text: '[frontend.daemon]', link: '/configuration/frontend-daemon' },
            { text: '[config_loader]', link: '/configuration/config-loader' },
            { text: '[observability]', link: '/configuration/observability' },
          ],
        },
      ],
      '/developer/': [
        {
          text: 'Developer',
          items: [
            { text: 'Architecture', link: '/developer/architecture' },
            { text: 'Extensions', link: '/developer/extensions' },
            { text: 'Development & Testing', link: '/developer/development' },
          ],
        },
      ],
    },
    search: { provider: 'local' },
    socialLinks: [{ icon: 'github', link: 'https://github.com/rcodeai/rcode' }],
  },
})
