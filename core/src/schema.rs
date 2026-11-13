use crate::{Error, Result};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

/// Kinds that need no template file or schema declaration to exist.
pub const BUILTIN_KINDS: [&str; 5] = ["task", "bug", "milestone", "doc", "decision"];

// Built-in kind templates (content after "# {title}\n\n").
const WORK_TEMPLATE: &str = "## Description\n\n\n\n## Acceptance\n\n- [ ] ...\n";
const DOC_TEMPLATE: &str = "## Summary\n\n\n\n## Details\n\n\n";
const DECISION_TEMPLATE: &str = "## Context\n\n\n\n## Decision\n\n\n\n## Consequences\n\n\n";

/// A field definition from the schema: either status or a custom property.
#[derive(Clone, Debug)]
pub struct FieldDef {
    pub name: String,
    /// Allowed values. Empty means any string value is accepted.
    pub values: Vec<String>,
    /// Whether this field is optional. Default is false (i.e. required).
    pub optional: bool,
}

/// Per-kind overrides declared in the schema.
#[derive(Clone, Debug, Default)]
pub struct KindDef {
    /// Field overrides for this kind (keyed by field name).
    pub fields: HashMap<String, FieldDef>,
}

/// The store/project schema loaded from `.kinds/schema.kdl`.
#[derive(Clone, Debug)]
pub struct StoreSchema {
    /// Global custom field definitions (keyed by field name).
    pub fields: HashMap<String, FieldDef>,
    /// Per-kind overrides.
    pub kinds: HashMap<String, KindDef>,
    /// The directory from which the schema was loaded (for resolving templates).
    pub kinds_dir: PathBuf,
}

const DEFAULT_SCHEMA: &str = include_str!("default_schema.kdl");

impl Default for StoreSchema {
    fn default() -> Self {
        parse_schema_text(DEFAULT_SCHEMA, PathBuf::new())
            .expect("built-in default schema must be valid")
    }
}

impl StoreSchema {
    /// Validate a kind value against known kinds.
    /// Kinds are known if they appear in the schema or have template files.
    pub fn validate_kind(&self, kind: &str) -> Result<()> {
        let known = self.available_kinds();
        if known.is_empty() {
            return Ok(());
        }
        if known.iter().any(|k| k == kind) {
            Ok(())
        } else {
            Err(Error::new(format!(
                "Invalid kind '{}'. Allowed: {} (a store or project declares another with `kind \"{}\"` in .kinds/schema.kdl)",
                kind,
                known.join(", "),
                kind
            )))
        }
    }

    /// Validate custom fields (from frontmatter_extra) against the schema.
    /// Returns errors for invalid enum values on required or present fields.
    pub fn validate_custom_fields(&self, kind: &str, extra_lines: &[String]) -> Result<()> {
        let mut errors = Vec::new();

        // Build effective field defs: global merged with kind-specific
        let mut effective_fields = self.fields.clone();
        if let Some(kind_def) = self.kinds.get(kind) {
            for (name, field) in &kind_def.fields {
                if name != "status" {
                    effective_fields.insert(name.clone(), field.clone());
                }
            }
        }

        // Parse present custom fields from extra lines
        let mut present_fields: HashMap<String, String> = HashMap::new();
        for line in extra_lines {
            let trimmed = line.trim();
            if let Some(space_idx) = trimmed.find(' ') {
                let field_name = &trimmed[..space_idx];
                let rest = &trimmed[space_idx..];
                // Extract first quoted value
                if let Some(open) = rest.find('"') {
                    if let Some(close) = rest[open + 1..].find('"') {
                        let value = &rest[open + 1..open + 1 + close];
                        present_fields.insert(field_name.to_string(), value.to_string());
                    }
                }
            } else {
                // Field with no value
                present_fields.insert(trimmed.to_string(), String::new());
            }
        }

        // Check required fields are present
        for (name, field) in &effective_fields {
            if !field.optional && !present_fields.contains_key(name) {
                errors.push(format!("Required field '{}' is missing", name));
            }
        }

        // Validate enum values for present fields
        for (name, value) in &present_fields {
            if let Some(field) = effective_fields.get(name) {
                if !field.values.is_empty() && !field.values.iter().any(|v| v == value) {
                    errors.push(format!(
                        "Invalid value '{}' for field '{}'. Allowed: {}",
                        value,
                        name,
                        field.values.join(", ")
                    ));
                }
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(Error::new(errors.join("\n")))
        }
    }

    /// Get the list of all known kinds (from schema declarations + template files).
    pub fn available_kinds(&self) -> Vec<String> {
        let mut kinds: Vec<String> = Vec::new();

        // Built-in kinds
        for builtin in BUILTIN_KINDS {
            kinds.push(builtin.to_string());
        }

        // Schema-declared kinds
        for name in self.kinds.keys() {
            if !kinds.iter().any(|k| k == name) {
                kinds.push(name.clone());
            }
        }

        // Kinds from template files
        if self.kinds_dir.is_dir() {
            if let Ok(entries) = fs::read_dir(&self.kinds_dir) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.extension().and_then(|s| s.to_str()) == Some("md") {
                        if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
                            if stem != "schema" && !kinds.iter().any(|k| k == stem) {
                                kinds.push(stem.to_string());
                            }
                        }
                    }
                }
            }
        }

        kinds.sort();
        kinds
    }
}

/// The built-in template for a kind, used when no template file exists for it.
pub fn builtin_template(kind: &str) -> &'static str {
    match kind {
        "doc" => DOC_TEMPLATE,
        "decision" => DECISION_TEMPLATE,
        _ => WORK_TEMPLATE,
    }
}

/// Find the path to a custom kind template file, if one exists.
/// Searches project `.kinds/` first, then store `.kinds/`.
/// Returns `None` if only built-in defaults would be used.
pub fn find_kind_template_path(
    store_path: &Path,
    project: Option<&str>,
    kind: &str,
) -> Option<PathBuf> {
    if let Some(proj) = project {
        let project_template = store_path
            .join(proj)
            .join(".kinds")
            .join(format!("{kind}.md"));
        if project_template.exists() {
            return Some(project_template);
        }
    }
    let store_template = store_path.join(".kinds").join(format!("{kind}.md"));
    if store_template.exists() {
        return Some(store_template);
    }
    None
}

/// Load the body template for a given kind.
/// Searches project `.kinds/` first, then store `.kinds/`, then built-in defaults.
/// Returns the body content (after `# {title}\n\n`).
pub fn load_kind_template(store_path: &Path, project: Option<&str>, kind: &str) -> String {
    // Search project-level first
    if let Some(proj) = project {
        let project_template = store_path
            .join(proj)
            .join(".kinds")
            .join(format!("{kind}.md"));
        if let Ok(content) = fs::read_to_string(&project_template) {
            return content;
        }
    }

    // Then store-level
    let store_template = store_path.join(".kinds").join(format!("{kind}.md"));
    if let Ok(content) = fs::read_to_string(&store_template) {
        return content;
    }

    // Fall back to built-in default
    builtin_template(kind).to_string()
}

/// Load the schema from `.kinds/schema.kdl`.
/// Searches project-level first, then store-level.
/// Returns default schema if no schema file is found.
pub fn load_schema(store_path: &Path, project: Option<&str>) -> Result<StoreSchema> {
    // Search project-level first
    if let Some(proj) = project {
        let project_schema = store_path.join(proj).join(".kinds").join("schema.kdl");
        if project_schema.exists() {
            return parse_schema_file(&project_schema);
        }
    }

    // Then store-level
    let store_schema = store_path.join(".kinds").join("schema.kdl");
    if store_schema.exists() {
        return parse_schema_file(&store_schema);
    }

    // Default schema
    Ok(StoreSchema::default())
}

fn parse_schema_file(path: &Path) -> Result<StoreSchema> {
    let text = fs::read_to_string(path)?;
    let kinds_dir = path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    parse_schema_text(&text, kinds_dir)
}

fn parse_schema_text(text: &str, kinds_dir: PathBuf) -> Result<StoreSchema> {
    let mut schema = StoreSchema {
        fields: HashMap::new(),
        kinds: HashMap::new(),
        kinds_dir,
    };

    // Simple line-by-line KDL parsing (we parse a minimal subset)
    let lines: Vec<&str> = text.lines().collect();
    let mut i = 0;
    while i < lines.len() {
        let trimmed = lines[i].trim();

        // Skip comments and empty lines
        if trimmed.is_empty() || trimmed.starts_with("//") {
            i += 1;
            continue;
        }

        if trimmed.starts_with("kind ") {
            let kind_name = extract_first_quoted_value(trimmed);
            if let Some(name) = kind_name {
                if trimmed.contains('{') {
                    // Parse kind block
                    let mut kind_def = KindDef::default();
                    i += 1;
                    while i < lines.len() {
                        let inner = lines[i].trim();
                        if inner == "}" {
                            break;
                        }
                        if !inner.is_empty() && !inner.starts_with("//") {
                            if let Some(field) = parse_field_line(inner) {
                                kind_def.fields.insert(field.name.clone(), field);
                            }
                        }
                        i += 1;
                    }
                    schema.kinds.insert(name, kind_def);
                } else {
                    // Kind with no block - just declares the kind exists
                    schema.kinds.insert(name, KindDef::default());
                }
            }
            i += 1;
            continue;
        }

        // Any other top-level line is a global field definition
        if let Some(field) = parse_field_line(trimmed) {
            schema.fields.insert(field.name.clone(), field);
        }

        i += 1;
    }

    Ok(schema)
}

/// Parse a field definition line. Used for both global fields and kind-block fields.
fn parse_field_line(line: &str) -> Option<FieldDef> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with("//") {
        return None;
    }

    let mut parts = trimmed.split_whitespace();
    let name = parts.next()?;

    // `kind` declares a kind; `status`/`terminal` are leftovers from the days of
    // configurable statuses, ignored now that the core states are fixed.
    if matches!(name, "kind" | "status" | "terminal") {
        return None;
    }

    let values = extract_quoted_values(trimmed);
    let optional = is_optional(trimmed);

    Some(FieldDef {
        name: name.to_string(),
        values,
        optional,
    })
}

/// Check if a line contains `optional` or `optional=#true`
fn is_optional(line: &str) -> bool {
    // Check for `optional=#true` property
    if line.contains("optional=#true") || line.contains("optional=true") {
        return true;
    }
    // Check for bare `optional` word (not inside quotes)
    let mut in_quote = false;
    for token in line.split_whitespace() {
        if token.starts_with('"') {
            in_quote = true;
        }
        if in_quote && token.ends_with('"') {
            in_quote = false;
            continue;
        }
        if !in_quote && token == "optional" {
            return true;
        }
    }
    false
}

fn extract_quoted_values(line: &str) -> Vec<String> {
    let mut values = Vec::new();
    let mut start = 0usize;
    while let Some(open_rel) = line[start..].find('"') {
        let open = start + open_rel + 1;
        if let Some(close_rel) = line[open..].find('"') {
            let close = open + close_rel;
            values.push(line[open..close].to_string());
            start = close + 1;
        } else {
            break;
        }
    }
    values
}

fn extract_first_quoted_value(line: &str) -> Option<String> {
    extract_quoted_values(line).into_iter().next()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_default_schema() {
        let schema = StoreSchema::default();
        assert!(schema.fields.is_empty());
        for kind in BUILTIN_KINDS {
            assert!(schema.kinds.contains_key(kind), "missing kind {kind}");
        }
    }

    #[test]
    fn parse_schema_with_kinds() {
        let text = r#"
kind "task"

kind "bug" {
    severity "low" "medium" "high" optional=#true
}
"#;
        let schema = parse_schema_text(text, PathBuf::new()).unwrap();
        assert!(schema.kinds.contains_key("task"));
        assert!(schema.kinds.contains_key("bug"));

        let severity = &schema.kinds["bug"].fields["severity"];
        assert_eq!(severity.values, vec!["low", "medium", "high"]);
        assert!(severity.optional);
    }

    /// Statuses left over from when they were configurable are ignored, not
    /// mistaken for a custom field named "status".
    #[test]
    fn legacy_status_declarations_are_ignored() {
        let text = r#"
status "open" "closed"
terminal "closed"

kind "bug" {
    status "open" "investigating" "resolved"
    terminal "resolved"
}
"#;
        let schema = parse_schema_text(text, PathBuf::new()).unwrap();
        assert!(schema.fields.is_empty());
        assert!(schema.kinds["bug"].fields.is_empty());
        assert!(schema.validate_custom_fields("bug", &[]).is_ok());
    }

    #[test]
    fn parse_schema_with_global_fields() {
        let text = r#"
component
priority "low" "medium" "high" optional
"#;
        let schema = parse_schema_text(text, PathBuf::new()).unwrap();
        let component = &schema.fields["component"];
        assert!(!component.optional);
        assert!(component.values.is_empty());

        let priority = &schema.fields["priority"];
        assert!(priority.optional);
        assert_eq!(priority.values, vec!["low", "medium", "high"]);
    }

    #[test]
    fn builtin_templates() {
        let task = load_kind_template(Path::new("/nonexistent"), None, "task");
        assert!(task.contains("## Description"));
        assert!(task.contains("## Acceptance"));

        let bug = load_kind_template(Path::new("/nonexistent"), None, "bug");
        assert!(bug.contains("## Description"));
        assert!(bug.contains("## Acceptance"));

        let milestone = load_kind_template(Path::new("/nonexistent"), None, "milestone");
        assert!(milestone.contains("## Description"));
        assert!(milestone.contains("## Acceptance"));

        // Unknown kinds also use the same builtin template
        let custom = load_kind_template(Path::new("/nonexistent"), None, "custom");
        assert!(custom.contains("## Description"));
        assert!(custom.contains("## Acceptance"));

        let doc = load_kind_template(Path::new("/nonexistent"), None, "doc");
        assert!(doc.contains("## Summary"));
        assert!(!doc.contains("## Acceptance"));

        let decision = load_kind_template(Path::new("/nonexistent"), None, "decision");
        assert!(decision.contains("## Context"));
        assert!(decision.contains("## Consequences"));
    }

    #[test]
    fn available_kinds_includes_builtins() {
        let schema = StoreSchema::default();
        let kinds = schema.available_kinds();
        for kind in BUILTIN_KINDS {
            assert!(kinds.contains(&kind.to_string()), "missing kind {kind}");
        }
    }

    #[test]
    fn available_kinds_includes_schema_declared() {
        let text = r#"
kind "feature"
kind "task"
"#;
        let schema = parse_schema_text(text, PathBuf::new()).unwrap();
        let kinds = schema.available_kinds();
        assert!(kinds.contains(&"feature".to_string()));
        assert!(kinds.contains(&"task".to_string()));
    }

    #[test]
    fn validate_kind_rejects_unknown() {
        let text = r#"kind "task""#;
        let schema = parse_schema_text(text, PathBuf::new()).unwrap();
        assert!(schema.validate_kind("task").is_ok());
        assert!(schema.validate_kind("unknown").is_err());
    }

    #[test]
    fn validate_custom_fields_required() {
        let text = r#"
component
"#;
        let schema = parse_schema_text(text, PathBuf::new()).unwrap();
        // Missing required field
        let result = schema.validate_custom_fields("task", &[]);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("component"));

        // Present required field
        let result = schema.validate_custom_fields("task", &["component \"backend\"".to_string()]);
        assert!(result.is_ok());
    }

    #[test]
    fn validate_custom_fields_enum() {
        let text = r#"
priority "low" "medium" "high" optional
"#;
        let schema = parse_schema_text(text, PathBuf::new()).unwrap();
        // Valid value
        let result = schema.validate_custom_fields("task", &["priority \"medium\"".to_string()]);
        assert!(result.is_ok());

        // Invalid value
        let result = schema.validate_custom_fields("task", &["priority \"critical\"".to_string()]);
        assert!(result.is_err());

        // Missing optional field is OK
        let result = schema.validate_custom_fields("task", &[]);
        assert!(result.is_ok());
    }

    #[test]
    fn is_optional_detection() {
        assert!(is_optional(r#"priority "low" "high" optional"#));
        assert!(is_optional(r#"severity "low" "high" optional=#true"#));
        assert!(!is_optional(r#"component"#));
        // "optional" inside quotes should not trigger
        assert!(!is_optional(r#"field "optional" "required""#));
    }
}
