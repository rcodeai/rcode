import rawReference from '../data/reference.json'

export interface ConfigFieldDoc {
  path: string
  name: string
  rust_type?: string
  syntax?: string
  enum_values?: string[]
  default?: string
  effective?: string
  apply?: string
  restart_comparator?: string
  absent_policy?: string
  null_policy?: string
  disclosure?: string
  sensitivity?: string
  protected?: boolean
  hidden?: boolean
  doc?: string
  presentation_description?: string
  children?: ConfigFieldDoc[]
}

export interface ProtectedPathDoc {
  path: string
  subtree: boolean
}

export interface ConfigSectionDoc {
  name: string
  owner: string
  extension_dir: string | null
  validator_id: string | null
  section_absent: string | null
  section_null: string | null
  partial_section: string | null
  unknown_fields: string | null
  fields: ConfigFieldDoc[]
  protected_paths: ProtectedPathDoc[]
}

export interface RestartFieldDoc {
  path: string
  section: string
  comparator_id: string
  description?: string
}

export interface PresetDefaultDoc {
  preset: string
  section: string
  key: string
  value: string
}

export interface ExtensionDoc {
  dir: string
  package: string
  description: string
  auto_discoverable: boolean
  features?: string[]
}

export interface CommandDoc {
  name: string
  aliases?: string[]
  summary: string
  usage: string
  history: string
  echo: boolean
}

export interface StatusPlaceholderDoc {
  key: string
  description: string
  kind: string
  demands?: string[]
}

export interface GuideSourceDoc {
  path: string
  sources: string[]
}

export interface OperationMessageKindDoc {
  constant: string
  kind: string
}

export interface ReferenceDoc {
  schema_version: number
  sections: ConfigSectionDoc[]
  restart_fields: RestartFieldDoc[]
  preset_defaults: PresetDefaultDoc[]
  extensions: ExtensionDoc[]
  commands: CommandDoc[]
  status_placeholders: StatusPlaceholderDoc[]
  guide_sources: GuideSourceDoc[]
  public_tools: string[]
  public_virtual_prefixes: string[]
  operation_message_kinds: OperationMessageKindDoc[]
}

export const reference = rawReference as ReferenceDoc

export const SECTION_LINKS: Record<string, { label: string; link: string }> = {
  llm_providers: { label: 'LLM providers', link: '/configuration/llm-providers' },
  llm_balancer: { label: 'LLM balancer', link: '/configuration/llm-balancer' },
  vault: { label: 'Vault', link: '/configuration/vault' },
  agent_runtime: { label: 'Agent runtime', link: '/configuration/agent-runtime' },
  tool_runtime: { label: 'Tool runtime', link: '/configuration/tool-runtime' },
  shell: { label: 'Shell', link: '/configuration/shell' },
  session_store: { label: 'Session store', link: '/configuration/session-store' },
  data_store: { label: 'Data store', link: '/configuration/data-store' },
  context_management: { label: 'Context management', link: '/configuration/context-management' },
  config_loader: { label: 'Config loader', link: '/configuration/config-loader' },
  frontend: { label: 'Frontend', link: '/configuration/frontend' },
  'frontend.cli': { label: 'CLI frontend', link: '/configuration/frontend-cli' },
  'frontend.daemon': { label: 'Daemon frontend', link: '/configuration/frontend-daemon' },
  observability: { label: 'Observability', link: '/configuration/observability' },
}
