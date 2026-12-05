//! Local slash-command parsing (`CLI-ACC-01`).

use rcode_protocol::CommandArgKind;

/// Built-in frontend command or a normal prompt destined for the focused session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Command {
    Help,
    Config,
    Reload,
    New(Option<String>),
    Sessions,
    Switch(Option<String>),
    Model(Option<String>),
    Close(Option<String>),
    Exit,
    Prompt(String),
    Empty,
    Unknown(String),
}

#[cfg_attr(not(any(feature = "tui", test)), allow(dead_code))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommandSpec {
    pub name: &'static str,
    pub aliases: &'static [&'static str],
    pub usage: &'static str,
    pub summary: &'static str,
    pub takes_argument: bool,
    pub arg_kind: CommandArgKind,
}

macro_rules! define_help_text {
    ($(($usage:literal, $summary:literal, $padding:literal)),+ $(,)?) => {
        pub(crate) const HELP_TEXT: &str = concat!(
            "commands:\n",
            $("  ", $usage, $padding, $summary, "\n",)+
            "other input is submitted to the focused session"
        );
    };
}

define_help_text! {
    ("/help", "show this help", "              "),
    ("/config", "show the active frontend_cli configuration", "            "),
    ("/model [spec|fallbacks|reset]", "show or update session model and fallbacks", "        "),
    ("/new [title]", "create and focus a new session", "       "),
    ("/sessions", "list known sessions", "          "),
    ("/switch <id>", "focus another session", "       "),
    ("/close [id]", "close the focused or given session", "        "),
    ("/reload", "reload configuration from disk/environment", "            "),
    ("/exit, /q", "exit the CLI", "          "),
}

#[cfg_attr(not(any(feature = "tui", test)), allow(dead_code))]
pub(crate) const LOCAL_COMMAND_SPECS: &[CommandSpec] = &[
    CommandSpec {
        name: "/config",
        aliases: &[],
        usage: "/config",
        summary: "show the active frontend_cli configuration",
        takes_argument: false,
        arg_kind: CommandArgKind::None,
    },
    CommandSpec {
        name: "/switch",
        aliases: &[],
        usage: "/switch <id>",
        summary: "focus another session",
        takes_argument: true,
        arg_kind: CommandArgKind::SessionId,
    },
    CommandSpec {
        name: "/exit",
        aliases: &["/q"],
        usage: "/exit, /q",
        summary: "exit the CLI",
        takes_argument: false,
        arg_kind: CommandArgKind::None,
    },
];

/// Parses one input line without performing any I/O.
pub(crate) fn parse(input: &str) -> Command {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Command::Empty;
    }
    if !trimmed.starts_with('/') {
        return Command::Prompt(trimmed.to_string());
    }
    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let name = parts.next().unwrap_or_default();
    let argument = parts
        .next()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    match name {
        "/help" => Command::Help,
        "/config" => Command::Config,
        "/reload" => Command::Reload,
        "/new" => Command::New(argument),
        "/sessions" => Command::Sessions,
        "/switch" => Command::Switch(argument),
        // Spec: CLI-API-06
        "/model" => Command::Model(argument),
        "/close" => Command::Close(argument),
        "/exit" | "/q" => Command::Exit,
        other => Command::Unknown(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_builtins_arguments_and_prompts() {
        assert_eq!(parse("/exit"), Command::Exit);
        assert_eq!(parse("/q"), Command::Exit);
        assert_eq!(parse("  /q extra "), Command::Exit);
        assert!(HELP_TEXT.contains("/exit, /q"));
        assert_eq!(parse("  /help extra "), Command::Help);
        assert_eq!(parse("/new my chat"), Command::New(Some("my chat".to_string())));
        assert_eq!(parse("/switch"), Command::Switch(None));
        assert_eq!(parse("/switch session-2"), Command::Switch(Some("session-2".to_string())));
        assert_eq!(parse("/close"), Command::Close(None));
        assert_eq!(parse("  hello world  "), Command::Prompt("hello world".to_string()));
        assert_eq!(parse(""), Command::Empty);
        assert_eq!(parse("/nope"), Command::Unknown("/nope".to_string()));
    }

    #[test]
    fn parses_model_command_arguments() {
        assert_eq!(parse("/model"), Command::Model(None));
        assert_eq!(
            parse("/model openai/gpt-4.1:high openai/o3"),
            Command::Model(Some("openai/gpt-4.1:high openai/o3".to_string()))
        );
        let switch = LOCAL_COMMAND_SPECS
            .iter()
            .find(|spec| spec.name == "/switch")
            .expect("switch is a local command");
        assert!(switch.takes_argument);
        assert_eq!(switch.arg_kind, CommandArgKind::SessionId);
        assert!(!LOCAL_COMMAND_SPECS
            .iter()
            .any(|spec| spec.name == "/model"));
        assert!(HELP_TEXT.contains("/model [spec|fallbacks|reset]"));
    }
}
