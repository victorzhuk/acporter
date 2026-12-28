//! YAML reading for dsh patch and dump documents, backed by saphyr.

use std::path::Path;

use saphyr::{LoadableYamlNode, Yaml};

use super::SetupError;

/// One `acporter` launch definition found in a patch document.
#[derive(PartialEq)]
pub(super) struct Definition {
    pub(super) command: Option<String>,
    /// `None` covers an absent `args` and one whose entries are not all
    /// strings; either way the row can never match the registered launch.
    pub(super) args: Option<Vec<String>>,
    pub(super) disabled: bool,
    pub(super) id: Option<String>,
    /// `true` when the selected client row sets a `transport` other than
    /// the `stdio` default, including a non-string value.
    pub(super) foreign_transport: bool,
    /// `true` when the selected client row declares a `url`.
    pub(super) has_url: bool,
}

/// Parses every YAML document in `text`; a parse failure is an
/// `Unrecognized` error naming `source`.
pub(super) fn load<'text>(text: &'text str, source: &Path) -> Result<Vec<Yaml<'text>>, SetupError> {
    Yaml::load_from_str(text).map_err(|error| SetupError::Unrecognized {
        source: source.to_path_buf(),
        reason: format!("is not valid YAML ({error})"),
    })
}

/// Collects the `<name>` launch definitions of one top-level document.
pub(super) fn definitions(doc: &Yaml<'_>, name: &str) -> Vec<Definition> {
    doc.as_vec()
        .map(|items| {
            items
                .iter()
                .flat_map(|item| item_definitions(item, name))
                .collect()
        })
        .unwrap_or_default()
}

/// Collects the `<name>` launch definitions of one top-level item. An
/// `insert` item contributes one check per inserted row; every other item
/// is checked as a row.
pub(super) fn item_definitions(item: &Yaml<'_>, name: &str) -> Vec<Definition> {
    match item
        .as_mapping_get("insert")
        .and_then(|insert| insert.as_vec())
    {
        Some(rows) => rows
            .iter()
            .flat_map(|row| row_definition(row, name))
            .collect(),
        None => row_definition(item, name),
    }
}

/// Reports whether an `insert` item in `doc` carries a row with `id`.
pub(super) fn has_inserted_id(doc: &Yaml<'_>, id: &str) -> bool {
    doc.as_vec().is_some_and(|items| {
        items.iter().any(|item| {
            item.as_mapping_get("insert")
                .and_then(|insert| insert.as_vec())
                .is_some_and(|rows| {
                    rows.iter()
                        .any(|row| row.as_mapping_get("id").and_then(Yaml::as_str) == Some(id))
                })
        })
    })
}

/// Renders `text` as a single-quoted YAML scalar.
pub(super) fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn row_definition(row: &Yaml<'_>, name: &str) -> Vec<Definition> {
    let client = row.as_mapping_get("name").and_then(Yaml::as_str);
    let config = match row.as_mapping_get("config") {
        Some(config) => config,
        None => return Vec::new(),
    };
    let id = row
        .as_mapping_get("id")
        .and_then(Yaml::as_str)
        .map(str::to_owned);
    match client {
        Some("@deepseek-ai/dsh-mcp-client") => {
            if config.as_mapping_get("serverName").and_then(Yaml::as_str) != Some(name) {
                return Vec::new();
            }
            vec![Definition {
                command: config
                    .as_mapping_get("command")
                    .and_then(Yaml::as_str)
                    .map(str::to_owned),
                args: string_list(config.as_mapping_get("args")),
                disabled: row.as_mapping_get("disabled").and_then(Yaml::as_bool) == Some(true),
                id,
                foreign_transport: config
                    .as_mapping_get("transport")
                    .is_some_and(|transport| transport.as_str() != Some("stdio")),
                has_url: config.as_mapping_get("url").is_some(),
            }]
        }
        Some("@deepseek-ai/dsh-mcp-manager") => {
            let managed = config
                .as_mapping_get("servers")
                .and_then(|servers| servers.as_mapping_get(name));
            let Some(managed) = managed else {
                return Vec::new();
            };
            vec![Definition {
                command: None,
                args: None,
                disabled: managed.as_mapping_get("enabled").and_then(Yaml::as_bool) == Some(false),
                id,
                foreign_transport: false,
                has_url: false,
            }]
        }
        _ => Vec::new(),
    }
}

/// `Some` only when the value is a sequence of plain strings. A mistyped
/// entry yields `None` rather than a filtered list, so the row can never
/// match the registered launch by accident.
fn string_list(value: Option<&Yaml<'_>>) -> Option<Vec<String>> {
    let items = value?.as_vec()?;
    items
        .iter()
        .map(|item| item.as_str().map(str::to_owned))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const REGISTRATION: &str = "/bin/acporter";

    #[test]
    fn dump_output_loads_and_finds_the_row() {
        let text = "# == system layer\n- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter\n    transport: stdio\n    command: '/bin/acporter'\n    args:\n      - stdio-bridge\n- name: '@deepseek-ai/dsh-other'\n  config:\n    marker: !!js keep\n";
        let docs = load(text, Path::new("dump")).expect("the dump parses");
        let found: Vec<Definition> = docs
            .iter()
            .flat_map(|doc| definitions(doc, "acporter"))
            .collect();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].command.as_deref(), Some(REGISTRATION));
        assert_eq!(found[0].args, Some(vec!["stdio-bridge".to_owned()]));
        assert!(!found[0].disabled);
        assert!(found[0].id.is_none());
        assert!(docs.iter().all(|doc| !has_inserted_id(doc, "mcp-acporter")));

        // Another registration name scans only its own serverName rows.
        let found: Vec<Definition> = docs
            .iter()
            .flat_map(|doc| definitions(doc, "acporter-telemetry"))
            .collect();
        assert!(found.is_empty());
    }

    #[test]
    fn mistyped_args_are_kept_unmatched() {
        let text = "- name: '@deepseek-ai/dsh-mcp-client'\n  config:\n    serverName: acporter\n    command: /bin/acporter\n    args:\n      - stdio-bridge\n      - 5\n";
        let docs = load(text, Path::new("patch")).expect("the patch parses");
        let found: Vec<Definition> = docs
            .iter()
            .flat_map(|doc| definitions(doc, "acporter"))
            .collect();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].args, None);
    }

    #[test]
    fn inserts_mappings_and_manager_rows_are_read() {
        let text = "- insert:\n    - id: mcp-acporter\n      name: '@deepseek-ai/dsh-mcp-client'\n      config:\n        serverName: acporter\n        command: /bin/acporter\n        args:\n          - stdio-bridge\n";
        let docs = load(text, Path::new("patch")).expect("the patch parses");
        let found: Vec<Definition> = docs
            .iter()
            .flat_map(|doc| definitions(doc, "acporter"))
            .collect();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id.as_deref(), Some("mcp-acporter"));
        assert!(docs.iter().all(|doc| has_inserted_id(doc, "mcp-acporter")));

        let manager = "- name: '@deepseek-ai/dsh-mcp-manager'\n  config:\n    servers:\n      acporter:\n        enabled: false\n";
        let docs = load(manager, Path::new("patch")).expect("the manager row parses");
        let found: Vec<Definition> = docs
            .iter()
            .flat_map(|doc| definitions(doc, "acporter"))
            .collect();
        assert_eq!(found.len(), 1);
        assert!(found[0].command.is_none());
        assert!(found[0].disabled);
    }

    #[test]
    fn a_top_level_mapping_is_not_a_row_source() {
        let docs = load("name: acporter\n", Path::new("patch")).expect("the mapping parses");
        assert!(
            docs.iter()
                .all(|doc| definitions(doc, "acporter").is_empty())
        );
    }

    #[test]
    fn quoted_scalars_double_their_quotes() {
        assert_eq!(quoted("/bin/acporter"), "'/bin/acporter'");
        assert_eq!(quoted("it's"), "'it''s'");
    }
}
