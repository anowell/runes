//! Rune states. A `status` is a core state plus an optional substate, written
//! `state:substate`: in `wip:review`, `wip` is the state and `review` the
//! substate. The core states `todo`, `wip` and `closed` are fixed; their
//! substates are configurable, per kind or across every kind. Bare `closed`
//! means completed, as does `closed:done`.

use crate::{Error, Result};
use std::collections::HashMap;

pub const TODO: &str = "todo";
pub const WIP: &str = "wip";
pub const CLOSED: &str = "closed";

/// The core states, in lifecycle order.
pub const CORE_STATES: [&str; 3] = [TODO, WIP, CLOSED];

/// Core states that are not terminal — what the `open` view lists.
pub const OPEN_STATES: [&str; 2] = [TODO, WIP];

/// State names from the pre-substate vocabulary, accepted on input but never emitted.
const ALIASES: [(&str, &str); 2] = [("done", CLOSED), ("in-progress", WIP)];

/// Split a status into its core state and optional substate.
pub fn split(status: &str) -> (&str, Option<&str>) {
    match status.split_once(':') {
        Some((core, substate)) => (core, Some(substate)),
        None => (status, None),
    }
}

/// The core state of a status, ignoring any substate.
pub fn core_of(status: &str) -> &str {
    split(status).0
}

/// Whether a status is terminal. Every `closed:*` status is.
pub fn is_terminal(status: &str) -> bool {
    core_of(status) == CLOSED
}

/// Map legacy state names onto core states, preserving any substate.
/// Applied to input everywhere so `done` and `in-progress` keep working.
pub fn normalize(status: &str) -> String {
    let (core, substate) = split(status.trim());
    let core = ALIASES
        .iter()
        .find(|(alias, _)| *alias == core)
        .map_or(core, |(_, core_state)| *core_state);
    match substate {
        Some(substate) => format!("{core}:{substate}"),
        None => core.to_string(),
    }
}

/// Allowed substates keyed by core state. A core state with no entry accepts any substate.
type Substates = HashMap<String, Vec<String>>;

/// The kind to ask about when no one kind is in view: it resolves to whatever
/// a kind with no substates of its own gets.
pub const ANY_KIND: &str = "";

/// Kinds whose lifecycle differs from the work-item default of [`builtin_substates`].
fn builtin_kind_substates() -> HashMap<String, Substates> {
    HashMap::from([
        (
            "doc".to_string(),
            Substates::from([
                (WIP.to_string(), owned(&["draft", "review"])),
                (CLOSED.to_string(), owned(&["done", "canceled"])),
            ]),
        ),
        (
            "decision".to_string(),
            Substates::from([
                (WIP.to_string(), owned(&["draft", "review"])),
                (
                    CLOSED.to_string(),
                    owned(&["accepted", "rejected", "canceled"]),
                ),
            ]),
        ),
    ])
}

/// The substates every other kind gets.
fn builtin_substates() -> Substates {
    Substates::from([
        (WIP.to_string(), owned(&["design", "impl", "review"])),
        (
            CLOSED.to_string(),
            owned(&["done", "canceled", "duplicate"]),
        ),
    ])
}

/// Allowed substates per core state, from the user config (global or repo).
///
/// Four layers resolve a substate list, most specific first: set for this kind,
/// set for every kind, built in for this kind, built in for everything else. A
/// core state named by none accepts any substate — that is how `todo` works.
#[derive(Clone, Debug)]
pub struct StateConfig {
    builtin: Substates,
    builtin_by_kind: HashMap<String, Substates>,
    configured: Substates,
    configured_by_kind: HashMap<String, Substates>,
}

impl Default for StateConfig {
    fn default() -> Self {
        Self {
            builtin: builtin_substates(),
            builtin_by_kind: builtin_kind_substates(),
            configured: Substates::new(),
            configured_by_kind: HashMap::new(),
        }
    }
}

fn owned(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| value.to_string()).collect()
}

impl StateConfig {
    /// Restrict a core state to the given substates (empty means "no substates").
    /// `kind` of `None` applies to every kind without a per-kind list of its own.
    pub fn set_substates(
        &mut self,
        kind: Option<&str>,
        core: &str,
        substates: Vec<String>,
    ) -> Result<()> {
        if !CORE_STATES.contains(&core) {
            return Err(Error::new(format!(
                "Unknown state '{}'. Allowed: {}",
                core,
                CORE_STATES.join(", ")
            )));
        }
        let target = match kind {
            Some(kind) => self.configured_by_kind.entry(kind.to_string()).or_default(),
            None => &mut self.configured,
        };
        target.insert(core.to_string(), substates);
        Ok(())
    }

    /// Allowed substates for a kind's core state, or `None` when any substate is accepted.
    pub fn substates(&self, kind: &str, core: &str) -> Option<&[String]> {
        self.configured_by_kind
            .get(kind)
            .and_then(|substates| substates.get(core))
            .or_else(|| self.configured.get(core))
            .or_else(|| {
                self.builtin_by_kind
                    .get(kind)
                    .and_then(|substates| substates.get(core))
            })
            .or_else(|| self.builtin.get(core))
            .map(Vec::as_slice)
    }

    /// Sorted, so output that walks the kinds stays stable.
    pub fn kinds_with_own_substates(&self) -> Vec<&str> {
        let mut kinds: Vec<&str> = self
            .builtin_by_kind
            .keys()
            .chain(self.configured_by_kind.keys())
            .map(String::as_str)
            .collect();
        kinds.sort_unstable();
        kinds.dedup();
        kinds
    }

    /// Validate a `state` or `state:substate` status for a kind.
    pub fn validate(&self, kind: &str, status: &str) -> Result<()> {
        let (core, substate) = split(status);
        if !CORE_STATES.contains(&core) {
            return Err(Error::new(format!(
                "Invalid status '{}'. Allowed states: {} (each takes an optional substate, e.g. wip:review)",
                status,
                CORE_STATES.join(", ")
            )));
        }
        let Some(substate) = substate else {
            return Ok(());
        };
        if self.accepts(kind, core, substate) {
            Ok(())
        } else {
            Err(Error::new(format!(
                "Invalid status '{}' for kind '{}'. Allowed: {}",
                status,
                kind,
                self.allowed_display(kind, core)
            )))
        }
    }

    /// Validate a status typed as a filter: with no kind in view, anything at least one kind allows.
    pub fn validate_any(&self, status: &str) -> Result<()> {
        let (core, substate) = split(status);
        if !CORE_STATES.contains(&core) {
            return Err(Error::new(format!(
                "Invalid status '{}'. Allowed states: {} (each takes an optional substate, e.g. wip:review)",
                status,
                CORE_STATES.join(", ")
            )));
        }
        let Some(substate) = substate else {
            return Ok(());
        };
        if std::iter::once(ANY_KIND)
            .chain(self.kinds_with_own_substates())
            .any(|kind| self.accepts(kind, core, substate))
        {
            return Ok(());
        }
        Err(Error::new(format!(
            "Invalid status '{}'. Allowed: {}",
            status,
            self.allowed_display_any(core)
        )))
    }

    fn accepts(&self, kind: &str, core: &str, substate: &str) -> bool {
        !substate.is_empty()
            && self
                .substates(kind, core)
                .is_none_or(|allowed| allowed.iter().any(|value| value == substate))
    }

    /// The statuses a kind's core state accepts, e.g. `wip, wip:design, wip:impl, wip:review`.
    pub fn allowed_display(&self, kind: &str, core: &str) -> String {
        display(core, self.substates(kind, core))
    }

    /// The statuses a core state accepts across every kind, for kind-agnostic messages.
    fn allowed_display_any(&self, core: &str) -> String {
        let mut merged: Vec<String> = Vec::new();
        for kind in std::iter::once(ANY_KIND).chain(self.kinds_with_own_substates()) {
            match self.substates(kind, core) {
                Some(substates) => {
                    for substate in substates {
                        if !merged.iter().any(|value| value == substate) {
                            merged.push(substate.clone());
                        }
                    }
                }
                // Some kind takes anything, so the merged list is unbounded.
                None => return display(core, None),
            }
        }
        display(core, Some(&merged))
    }
}

fn display(core: &str, substates: Option<&[String]>) -> String {
    match substates {
        Some(substates) => std::iter::once(core.to_string())
            .chain(substates.iter().map(|value| format!("{core}:{value}")))
            .collect::<Vec<_>>()
            .join(", "),
        None => format!("{core}, {core}:*"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn core_state_and_terminality_ignore_substates() {
        assert_eq!(core_of("closed:canceled"), CLOSED);
        assert_eq!(core_of("closed"), CLOSED);
        assert!(is_terminal("closed"));
        assert!(is_terminal("closed:duplicate"));
        assert!(!is_terminal("wip:review"));
        assert!(!is_terminal("todo"));
    }

    #[test]
    fn normalize_maps_legacy_names() {
        assert_eq!(normalize("done"), "closed");
        assert_eq!(normalize("closed:done"), "closed:done");
        assert_eq!(normalize("in-progress"), "wip");
        assert_eq!(normalize(" wip:review "), "wip:review");
        assert_eq!(normalize("in-progress:review"), "wip:review");
        assert_eq!(normalize("todo"), "todo");
    }

    #[test]
    fn validate_accepts_core_states_and_default_substates() {
        let states = StateConfig::default();
        for status in [
            "todo",
            "wip",
            "closed",
            "wip:review",
            "closed:done",
            "closed:canceled",
        ] {
            assert!(states.validate("task", status).is_ok(), "rejected {status}");
        }
        // todo takes any substate by default
        assert!(states.validate("task", "todo:next").is_ok());
    }

    #[test]
    fn validate_rejects_unknown_states_and_substates() {
        let states = StateConfig::default();
        let err = states.validate("task", "doing").unwrap_err().to_string();
        assert!(err.contains("todo, wip, closed"), "{err}");

        let err = states.validate("task", "wip:qa").unwrap_err().to_string();
        assert!(
            err.contains("wip, wip:design, wip:impl, wip:review"),
            "{err}"
        );

        // An empty substate is never a status
        assert!(states.validate("task", "closed:").is_err());
    }

    #[test]
    fn doc_and_decision_ship_with_their_own_substates() {
        let states = StateConfig::default();
        for status in ["wip:draft", "wip:review", "closed:done", "closed:canceled"] {
            assert!(states.validate("doc", status).is_ok(), "rejected {status}");
        }
        assert!(states.validate("doc", "wip:impl").is_err());
        assert!(states.validate("doc", "closed:accepted").is_err());

        for status in ["wip:draft", "closed:accepted", "closed:rejected"] {
            assert!(
                states.validate("decision", status).is_ok(),
                "rejected {status}"
            );
        }
        assert!(states.validate("decision", "closed:done").is_err());
        assert!(states.validate("decision", "todo:someday").is_ok());
    }

    #[test]
    fn configured_substates_replace_the_defaults() {
        let mut states = StateConfig::default();
        states.set_substates(None, WIP, owned(&["review"])).unwrap();
        states.set_substates(None, TODO, owned(&["next"])).unwrap();
        assert!(states.validate("task", "wip:review").is_ok());
        assert!(states.validate("task", "wip:design").is_err());
        assert!(states.validate("task", "todo:next").is_ok());
        assert!(states.validate("task", "todo:someday").is_err());
        assert!(states
            .set_substates(None, "started", owned(&["x"]))
            .is_err());
    }

    #[test]
    fn a_global_setting_outranks_a_builtin_per_kind_list() {
        let mut states = StateConfig::default();
        states
            .set_substates(None, CLOSED, owned(&["done", "wontfix"]))
            .unwrap();
        assert!(states.validate("doc", "closed:wontfix").is_ok());
        assert!(states.validate("doc", "closed:canceled").is_err());
        // The kind's untouched core states keep their built-in list.
        assert!(states.validate("doc", "wip:draft").is_ok());
        assert!(states.validate("doc", "wip:impl").is_err());
    }

    #[test]
    fn a_per_kind_setting_outranks_everything() {
        let mut states = StateConfig::default();
        states.set_substates(None, WIP, owned(&["review"])).unwrap();
        states
            .set_substates(Some("doc"), WIP, owned(&["outline", "draft"]))
            .unwrap();
        assert!(states.validate("doc", "wip:outline").is_ok());
        assert!(states.validate("doc", "wip:review").is_err());
        assert!(states.validate("task", "wip:review").is_ok());
        assert!(states.validate("task", "wip:outline").is_err());
    }

    #[test]
    fn a_configured_kind_falls_back_for_states_it_does_not_name() {
        let mut states = StateConfig::default();
        states
            .set_substates(Some("rfc"), WIP, owned(&["draft"]))
            .unwrap();
        assert!(states.validate("rfc", "wip:draft").is_ok());
        assert!(states.validate("rfc", "closed:duplicate").is_ok());
    }

    #[test]
    fn filters_accept_a_substate_any_kind_allows() {
        let states = StateConfig::default();
        // `impl` is a task substate, `accepted` a decision one; both are valid filters.
        assert!(states.validate_any("wip:impl").is_ok());
        assert!(states.validate_any("closed:accepted").is_ok());
        let err = states
            .validate_any("closed:shipped")
            .unwrap_err()
            .to_string();
        assert!(err.contains("closed:done"), "{err}");
        assert!(err.contains("closed:accepted"), "{err}");
        assert!(states.validate_any("nonsense").is_err());
    }
}
