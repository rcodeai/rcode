//! Single-dollar inline math projection (`CLI-API-07`, `CLI-ACC-19`).
//!
//! Projects a bounded subset of LaTeX symbols, fractions and powers into readable
//! terminal text. Unknown commands, malformed groups, currency-like literals and
//! ordinary prose yield `None`, so the caller keeps the original `$...$` source.

const MAX_LEN: usize = 4096;
const MAX_DEPTH: usize = 32;

/// Projects the literal content between single-dollar delimiters.
pub(super) fn project(literal: &str) -> Option<String> {
    if literal.is_empty() || literal.len() > MAX_LEN {
        return None;
    }
    if is_bare_number(literal) {
        return None;
    }
    let mut parser = Parser {
        source: literal,
        pos: 0,
    };
    let expr = parser.parse_sequence(None, 0)?;
    if parser.pos != literal.len() || !expr.has_content {
        return None;
    }
    Some(expr.text)
}

struct Parser<'a> {
    source: &'a str,
    pos: usize,
}

struct Expr {
    text: String,
    atomic: bool,
    has_content: bool,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<char> {
        self.source[self.pos..].chars().next()
    }

    fn bump(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.pos += ch.len_utf8();
        Some(ch)
    }

    fn skip_inline_spaces(&mut self) {
        while matches!(self.peek(), Some(' ' | '\t')) {
            self.pos += 1;
        }
    }

    fn parse_sequence(&mut self, stop: Option<char>, depth: usize) -> Option<Expr> {
        let mut text = String::new();
        let mut elements = 0usize;
        let mut operands = 0usize;
        let mut single_atomic = true;
        let mut last_operator = None;
        loop {
            let ch = match self.peek() {
                Some(ch) => ch,
                None => break,
            };
            if Some(ch) == stop {
                break;
            }
            if matches!(ch, '}' | ')' | ']') {
                return None;
            }
            if matches!(ch, ' ' | '\t') {
                self.bump();
                text.push(ch);
                continue;
            }
            if is_operator(ch) {
                if elements == 0 && !matches!(ch, '+' | '-' | '|') {
                    return None;
                }
                self.bump();
                text.push(ch);
                elements += 1;
                single_atomic = false;
                last_operator = Some(ch);
                continue;
            }
            if ch == '^' {
                return None;
            }
            let element = self.parse_element(depth)?;
            text.push_str(&element.text);
            elements += 1;
            operands += 1;
            last_operator = None;
            if !element.atomic {
                single_atomic = false;
            }
        }
        if last_operator.is_some_and(|op| !matches!(op, '!' | '|')) {
            return None;
        }
        let has_content = operands > 0;
        Some(Expr {
            text,
            atomic: has_content && elements == 1 && single_atomic,
            has_content,
        })
    }

    fn parse_element(&mut self, depth: usize) -> Option<Expr> {
        let base = self.parse_base(depth)?;
        if self.peek() != Some('^') {
            return Some(base);
        }
        self.bump();
        self.skip_inline_spaces();
        let exponent = self.parse_exponent(depth)?;
        let base_text = if base.atomic {
            base.text.trim().to_string()
        } else {
            format!("({})", base.text.trim())
        };
        Some(Expr {
            text: format!("{base_text}^{exponent}"),
            atomic: true,
            has_content: true,
        })
    }

    fn parse_exponent(&mut self, depth: usize) -> Option<String> {
        if self.peek() == Some('{') {
            if depth >= MAX_DEPTH {
                return None;
            }
            let group = self.parse_delimited('{', '}', depth + 1)?;
            if !group.has_content {
                return None;
            }
            return Some(operand_text(&group));
        }
        let atom = self.parse_base(depth)?;
        if !atom.has_content {
            return None;
        }
        if atom.atomic {
            Some(atom.text)
        } else {
            Some(format!("({})", atom.text.trim()))
        }
    }

    fn parse_base(&mut self, depth: usize) -> Option<Expr> {
        let ch = self.peek()?;
        match ch {
            '0'..='9' => self.parse_number().map(atom),
            '.' => {
                if !self.source[self.pos + 1..]
                    .chars()
                    .next()
                    .is_some_and(|next| next.is_ascii_digit())
                {
                    return None;
                }
                self.parse_number().map(atom)
            }
            '(' => {
                if depth >= MAX_DEPTH {
                    return None;
                }
                let inner = self.parse_delimited('(', ')', depth + 1)?;
                if !inner.has_content {
                    return None;
                }
                Some(atom(format!("({})", inner.text)))
            }
            '[' => {
                if depth >= MAX_DEPTH {
                    return None;
                }
                let inner = self.parse_delimited('[', ']', depth + 1)?;
                if !inner.has_content {
                    return None;
                }
                Some(atom(format!("[{}]", inner.text)))
            }
            '{' => {
                if depth >= MAX_DEPTH {
                    return None;
                }
                let inner = self.parse_delimited('{', '}', depth + 1)?;
                if !inner.has_content {
                    return None;
                }
                Some(Expr {
                    atomic: inner.atomic,
                    text: inner.text,
                    has_content: true,
                })
            }
            '\\' => self.parse_command(depth),
            'a'..='z' | 'A'..='Z' => self.parse_letter_word(),
            other if is_unicode_math_symbol(other) => {
                self.bump();
                Some(atom(other.to_string()))
            }
            _ => None,
        }
    }

    fn parse_number(&mut self) -> Option<String> {
        let start = self.pos;
        let mut has_digit = false;
        while let Some(ch) = self.peek() {
            if ch.is_ascii_digit() {
                has_digit = true;
                self.pos += 1;
            } else {
                break;
            }
        }
        if self.peek() == Some('.') {
            let next = self.source[self.pos + 1..].chars().next();
            if next.is_some_and(|ch| ch.is_ascii_digit()) {
                self.pos += 1;
                while let Some(ch) = self.peek() {
                    if ch.is_ascii_digit() {
                        has_digit = true;
                        self.pos += 1;
                    } else {
                        break;
                    }
                }
            } else {
                return None;
            }
        }
        if !has_digit || self.peek() == Some('.') {
            return None;
        }
        Some(self.source[start..self.pos].to_string())
    }

    fn parse_letter_word(&mut self) -> Option<Expr> {
        let start = self.pos;
        while let Some(ch) = self.peek() {
            if ch.is_ascii_alphabetic() {
                self.pos += 1;
            } else {
                break;
            }
        }
        let word = &self.source[start..self.pos];
        if word.len() == 1 {
            return Some(atom(word.to_string()));
        }
        if is_plain_function(word) {
            return Some(atom(word.to_string()));
        }
        None
    }

    fn parse_command(&mut self, depth: usize) -> Option<Expr> {
        self.bump(); // backslash
        let start = self.pos;
        while let Some(ch) = self.peek() {
            if ch.is_ascii_alphabetic() {
                self.pos += 1;
            } else {
                break;
            }
        }
        let name = &self.source[start..self.pos];
        if name.is_empty() {
            return None;
        }
        if name == "frac" {
            return self.parse_fraction(depth);
        }
        command_text(name).map(|text| atom(text.to_string()))
    }

    fn parse_fraction(&mut self, depth: usize) -> Option<Expr> {
        self.skip_inline_spaces();
        if self.peek() != Some('{') {
            return None;
        }
        if depth >= MAX_DEPTH {
            return None;
        }
        let numerator = self.parse_delimited('{', '}', depth + 1)?;
        self.skip_inline_spaces();
        if self.peek() != Some('{') {
            return None;
        }
        let denominator = self.parse_delimited('{', '}', depth + 1)?;
        if !numerator.has_content || !denominator.has_content {
            return None;
        }
        Some(Expr {
            text: format!(
                "{}/{}",
                operand_text(&numerator),
                operand_text(&denominator)
            ),
            atomic: false,
            has_content: true,
        })
    }

    fn parse_delimited(
        &mut self,
        open: char,
        close: char,
        depth: usize,
    ) -> Option<Expr> {
        if self.peek() != Some(open) || depth > MAX_DEPTH {
            return None;
        }
        self.bump();
        let inner = self.parse_sequence(Some(close), depth)?;
        if self.peek() != Some(close) {
            return None;
        }
        self.bump();
        Some(inner)
    }
}

fn atom(text: String) -> Expr {
    Expr {
        atomic: true,
        has_content: true,
        text,
    }
}

fn operand_text(expr: &Expr) -> String {
    let trimmed = expr.text.trim();
    if expr.atomic {
        trimmed.to_string()
    } else {
        format!("({trimmed})")
    }
}

fn is_operator(ch: char) -> bool {
    matches!(
        ch,
        '+' | '-' | '*' | '/' | '=' | '<' | '>' | ',' | ':' | ';' | '!' | '|'
    )
}

fn is_bare_number(literal: &str) -> bool {
    let chars: Vec<char> = literal.trim().chars().collect();
    if chars.is_empty() {
        return true;
    }
    let mut start = 0usize;
    if matches!(chars.first().copied(), Some('+' | '-')) {
        start = 1;
    }
    let mut end = chars.len();
    if chars.last() == Some(&'%') {
        end -= 1;
    }
    if end <= start {
        return false;
    }
    let mut digits = 0usize;
    let mut dots = 0usize;
    let mut index = start;
    while index < end {
        match chars[index] {
            '0'..='9' => {
                digits += 1;
                index += 1;
            }
            '.' => {
                dots += 1;
                if dots > 1 {
                    return false;
                }
                index += 1;
            }
            ',' | ' ' | '\t' => {
                if index == start
                    || !chars[index - 1].is_ascii_digit()
                    || index + 1 >= end
                    || !chars[index + 1].is_ascii_digit()
                {
                    return false;
                }
                index += 1;
            }
            _ => return false,
        }
    }
    digits > 0
}

fn is_unicode_math_symbol(ch: char) -> bool {
    matches!(
        ch,
        '\u{0391}'..='\u{03C9}'
            | 'ϑ'
            | 'ϖ'
            | 'ϱ'
            | 'ϕ'
            | '±'
            | '∓'
            | '×'
            | '÷'
            | '·'
            | '⋅'
            | '≈'
            | '≠'
            | '≤'
            | '≥'
            | '≡'
            | '∼'
            | '≃'
            | '≅'
            | '∝'
            | '≪'
            | '≫'
            | '∞'
            | '∂'
            | '∇'
            | '∑'
            | '∏'
            | '∫'
            | '√'
            | '∈'
            | '∉'
            | '⊂'
            | '⊆'
            | '⊃'
            | '⊇'
            | '∪'
            | '∩'
            | '∅'
            | '∀'
            | '∃'
            | '¬'
            | '∧'
            | '∨'
            | '→'
            | '←'
            | '↔'
            | '⇒'
            | '⇐'
            | '⇔'
            | '↦'
            | '…'
            | '⋯'
            | '°'
            | '′'
            | '″'
    )
}

fn is_plain_function(word: &str) -> bool {
    matches!(
        word,
        "sin"
            | "cos"
            | "tan"
            | "cot"
            | "sec"
            | "csc"
            | "arcsin"
            | "arccos"
            | "arctan"
            | "sinh"
            | "cosh"
            | "tanh"
            | "log"
            | "ln"
            | "exp"
            | "lim"
            | "max"
            | "min"
            | "det"
            | "gcd"
            | "lcm"
            | "mod"
            | "bmod"
            | "deg"
            | "dim"
            | "ker"
            | "arg"
    )
}

fn command_text(name: &str) -> Option<&'static str> {
    let text = match name {
        "alpha" => "α",
        "beta" => "β",
        "gamma" => "γ",
        "delta" => "δ",
        "epsilon" | "varepsilon" => "ε",
        "zeta" => "ζ",
        "eta" => "η",
        "theta" => "θ",
        "vartheta" => "ϑ",
        "iota" => "ι",
        "kappa" => "κ",
        "lambda" => "λ",
        "mu" => "μ",
        "nu" => "ν",
        "xi" => "ξ",
        "omicron" => "ο",
        "pi" => "π",
        "varpi" => "ϖ",
        "rho" => "ρ",
        "varrho" => "ϱ",
        "sigma" => "σ",
        "varsigma" => "ς",
        "tau" => "τ",
        "upsilon" => "υ",
        "phi" | "varphi" => "φ",
        "chi" => "χ",
        "psi" => "ψ",
        "omega" => "ω",
        "Gamma" => "Γ",
        "Delta" => "Δ",
        "Theta" => "Θ",
        "Lambda" => "Λ",
        "Xi" => "Ξ",
        "Pi" => "Π",
        "Sigma" => "Σ",
        "Upsilon" => "Υ",
        "Phi" => "Φ",
        "Psi" => "Ψ",
        "Omega" => "Ω",
        "pm" => "±",
        "mp" => "∓",
        "times" => "×",
        "div" => "÷",
        "cdot" => "·",
        "ast" => "∗",
        "star" => "⋆",
        "circ" => "∘",
        "bullet" => "•",
        "approx" => "≈",
        "sim" => "∼",
        "simeq" => "≃",
        "cong" => "≅",
        "equiv" => "≡",
        "propto" => "∝",
        "le" | "leq" => "≤",
        "ge" | "geq" => "≥",
        "ne" | "neq" => "≠",
        "ll" => "≪",
        "gg" => "≫",
        "lt" => "<",
        "gt" => ">",
        "to" | "rightarrow" => "→",
        "leftarrow" | "gets" => "←",
        "leftrightarrow" => "↔",
        "Rightarrow" => "⇒",
        "Leftarrow" => "⇐",
        "Leftrightarrow" => "⇔",
        "mapsto" => "↦",
        "infty" => "∞",
        "partial" => "∂",
        "nabla" => "∇",
        "sum" => "∑",
        "prod" => "∏",
        "int" => "∫",
        "in" => "∈",
        "notin" => "∉",
        "subset" => "⊂",
        "subseteq" => "⊆",
        "supset" => "⊃",
        "supseteq" => "⊇",
        "cup" => "∪",
        "cap" => "∩",
        "emptyset" | "varnothing" => "∅",
        "forall" => "∀",
        "exists" => "∃",
        "neg" | "lnot" => "¬",
        "land" | "wedge" => "∧",
        "lor" | "vee" => "∨",
        "ldots" | "dots" => "…",
        "cdots" => "⋯",
        "sin" => "sin",
        "cos" => "cos",
        "tan" => "tan",
        "cot" => "cot",
        "sec" => "sec",
        "csc" => "csc",
        "arcsin" => "arcsin",
        "arccos" => "arccos",
        "arctan" => "arctan",
        "sinh" => "sinh",
        "cosh" => "cosh",
        "tanh" => "tanh",
        "log" => "log",
        "ln" => "ln",
        "exp" => "exp",
        "lim" => "lim",
        "max" => "max",
        "min" => "min",
        "det" => "det",
        "gcd" => "gcd",
        "lcm" => "lcm",
        "mod" | "bmod" => "mod",
        "deg" => "deg",
        "dim" => "dim",
        "ker" => "ker",
        "arg" => "arg",
        _ => return None,
    };
    Some(text)
}

#[cfg(test)]
mod tests {
    use super::project;

    #[test]
    fn projects_spec_examples() {
        assert_eq!(project("C = 2\\pi r").as_deref(), Some("C = 2π r"));
        assert_eq!(
            project("\\Delta r = \\frac{1}{2\\pi} \\approx 0.16").as_deref(),
            Some("Δ r = 1/(2π) ≈ 0.16")
        );
        assert_eq!(project("R^{1/3}").as_deref(), Some("R^(1/3)"));
    }

    #[test]
    fn projects_common_symbols_and_functions() {
        assert_eq!(
            project("\\alpha \\le \\beta \\times \\infty").as_deref(),
            Some("α ≤ β × ∞")
        );
        assert_eq!(project("\\sin x + \\cos y").as_deref(), Some("sin x + cos y"));
        assert_eq!(project("π r").as_deref(), Some("π r"));
    }

    #[test]
    fn groups_fractions_and_powers() {
        assert_eq!(project("\\frac{1}{2}").as_deref(), Some("1/2"));
        assert_eq!(project("\\frac{a+b}{c}").as_deref(), Some("(a+b)/c"));
        assert_eq!(project("\\frac{1}{2\\pi}").as_deref(), Some("1/(2π)"));
        assert_eq!(project("\\frac{2\\pi}{3}").as_deref(), Some("(2π)/3"));
        assert_eq!(
            project("\\frac{\\frac{1}{2}}{3}").as_deref(),
            Some("(1/2)/3")
        );
        assert_eq!(project("\\frac{1}{\\frac{2}{3}}").as_deref(), Some("1/(2/3)"));
        assert_eq!(project("\\frac{(a+b)}{c}").as_deref(), Some("(a+b)/c"));
        assert_eq!(project("\\frac{x^2}{y}").as_deref(), Some("x^2/y"));
        assert_eq!(project("x^{a+b}").as_deref(), Some("x^(a+b)"));
        assert_eq!(project("x^{2}").as_deref(), Some("x^2"));
        assert_eq!(project("x^{-1}").as_deref(), Some("x^(-1)"));
        assert_eq!(project("x^2").as_deref(), Some("x^2"));
        assert_eq!(project("(a+b)^2").as_deref(), Some("(a+b)^2"));
        assert_eq!(project("\\frac{1}{2}^2").as_deref(), Some("(1/2)^2"));
        assert_eq!(project(".5 + x").as_deref(), Some(".5 + x"));
    }

    #[test]
    fn rejects_unknown_commands_and_prose() {
        for literal in [
            "\\unknown{x}",
            "\\sqrt{2}",
            "\\text{hello}",
            "hello world",
            "what is this",
            "price = 5",
            "x is y",
            "abc",
            "\\$5",
            "escaped \\$5",
        ] {
            assert_eq!(project(literal), None, "literal: {literal}");
        }
    }

    #[test]
    fn rejects_currency_like_and_bare_numbers() {
        for literal in [
            "5",
            "5.00",
            "1,000.00",
            "1 000",
            "-5",
            "5%",
            "5 USD",
            "5 dollars",
            "$5",
            "$5.00",
        ] {
            assert_eq!(project(literal), None, "literal: {literal}");
        }
        assert!(project("1 - 2").is_some());
    }

    #[test]
    fn rejects_malformed_expressions() {
        for literal in [
            "",
            "   ",
            "\\",
            "\\frac{1}",
            "\\frac12",
            "\\frac{}{2}",
            "\\frac{1}{}",
            "\\frac{1}{2",
            "\\frac{1}{2}}",
            "x^",
            "x^{}",
            "x^{1/3",
            "x^^2",
            "x^2^3",
            "{x",
            "x}",
            "(a+b",
            "a)",
            "[a,b",
            "1..2",
            "1.",
            "+",
            "a +",
            "= 2",
            "|",
        ] {
            assert_eq!(project(literal), None, "literal: {literal}");
        }
    }

    #[test]
    fn bounds_input_length_and_nesting() {
        let long = "a".repeat(super::MAX_LEN + 1);
        assert_eq!(project(&long), None);
        let deep = format!(
            "{}a{}",
            "(".repeat(super::MAX_DEPTH + 1),
            ")".repeat(super::MAX_DEPTH + 1)
        );
        assert_eq!(project(&deep), None);
    }
}
