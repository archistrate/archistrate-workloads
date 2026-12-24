//! What an agent may ask for: one short notice. The same request always has the same id,
//! and the id is the workflow's and the notice's name.

use sha2::{Digest, Sha256};

pub const MAX_TITLE_CHARS: usize = 80;
pub const MAX_TEXT_CHARS: usize = 500;

/// A checked request. `new` is the only way to make one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notice {
    title: String,
    text: String,
}

impl Notice {
    /// Trims both values, so a stray space doesn't make a second request.
    pub fn new(title: &str, text: &str) -> Result<Self, String> {
        Ok(Self {
            title: checked("title", title, MAX_TITLE_CHARS)?,
            text: checked("text", text, MAX_TEXT_CHARS)?,
        })
    }

    pub fn title(&self) -> &str {
        &self.title
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    /// `notice-` and 80 bits of a hash over both values. The length keeps
    /// ("ab", "c") and ("a", "bc") apart.
    pub fn id(&self) -> String {
        let mut hash = Sha256::new();
        hash.update((self.title.len() as u64).to_be_bytes());
        hash.update(&self.title);
        hash.update(&self.text);
        let hex: String = hash.finalize()[..10]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        format!("notice-{hex}")
    }
}

/// The platform's admission policy repeats the length and brace rules for callers that
/// don't go through this server.
fn checked(name: &str, value: &str, max: usize) -> Result<String, String> {
    let value = value.trim();
    if value.is_empty() || value.chars().count() > max {
        return Err(format!("{name} must have 1 to {max} characters"));
    }
    // One line, and nothing that makes the approver see another text than the one published
    // (bidirectional overrides, zero-width characters).
    if value.chars().any(|c| c.is_control() || invisible(c)) {
        return Err(format!(
            "{name} must be one line without control or invisible characters"
        ));
    }
    // Argo expands {{...}} in workflow parameters.
    if value.contains("{{") || value.contains("}}") {
        return Err(format!("{name} must not contain {{{{ or }}}}"));
    }
    Ok(value.to_owned())
}

fn invisible(c: char) -> bool {
    matches!(c, '\u{00AD}' | '\u{061C}' | '\u{180E}' | '\u{200B}'..='\u{200F}'
        | '\u{2028}'..='\u{202E}' | '\u{2060}'..='\u{206F}' | '\u{FEFF}'
        | '\u{FFF9}'..='\u{FFFB}' | '\u{E0000}'..='\u{E007F}')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_id_depends_on_the_content_and_nothing_else() {
        let id = |title, text| Notice::new(title, text).unwrap().id();
        assert_eq!(
            id("Maintenance", "Tonight"),
            id(" Maintenance ", "Tonight\n")
        );
        assert_ne!(id("ab", "c"), id("a", "bc"));
        let id = id("Maintenance", "Tonight");
        // The admission policy requires this form.
        assert_eq!(id.len(), "notice-".len() + 20);
        assert!(
            id["notice-".len()..]
                .chars()
                .all(|c| matches!(c, '0'..='9' | 'a'..='f'))
        );
    }

    #[test]
    fn refuses_what_argo_would_expand_or_an_approver_would_misread() {
        for bad in [
            "",
            "  ",
            "{{workflow.name}}",
            "{{=sprig.env('X')}}",
            "a }} b",
            "two\nlines",
            "\u{1b}[2J",
            "safe\u{202e}txt",
            "zero\u{200b}width",
        ] {
            assert!(Notice::new(bad, "text").is_err(), "{bad:?}");
            assert!(Notice::new("title", bad).is_err(), "{bad:?}");
        }
        assert!(Notice::new(&"ä".repeat(MAX_TITLE_CHARS), "text").is_ok());
        assert!(Notice::new(&"ä".repeat(MAX_TITLE_CHARS + 1), "text").is_err());
        assert!(Notice::new("title", &"x".repeat(MAX_TEXT_CHARS + 1)).is_err());
    }
}
