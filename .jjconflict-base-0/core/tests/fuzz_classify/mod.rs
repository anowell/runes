//! The replica fuzz's classifier of failures (rn-zzo): which failures are
//! known pijul-core bugs (rn-c3w) and which are unknown. Shared by
//! `core/tests/replica_fuzz.rs` and the CLI's sync fuzz
//! (`cli/tests/sync_merge.rs`, through `#[path]`), so both judge by one
//! predicate.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

/// What went wrong in one trial.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureKind {
    /// Same changes, a file renders differently on two replicas.
    Divergence,
    /// A fresh replica applying every change renders a file differently.
    FreshDiffers,
    /// Conflict markers in a frontmatter or comment section.
    MarkersOutsideProse,
    /// The resolvers build something on a converged store, or replicas
    /// report different conflicts.
    NotSettled,
    /// Syncing every pair did not stop moving changes.
    NotConverged,
    /// A comment was lost or duplicated.
    CommentsLost,
    /// A `runes` change does not rebuild to its own hash.
    RebuildMismatch,
    /// The engine or a resolver errored.
    Error,
}

/// An rn-c3w symptom seen on a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Symptom {
    /// Bug 1: a recorded prose resolution re-outputs with markers (not a
    /// cycle) on the replica that recorded it.
    RecordComesBackWithMarkers,
    /// Bug 2: same changes, one replica renders the file clean and another
    /// with a deletion conflict.
    PullOrderDeletionConflict,
    /// Bug 3: a cycle conflict, or the recorded lines in another order.
    CycleOrReorder,
    /// A recorded resolution re-outputs differently in no known way.
    RecordOther,
    /// Case 4: same changes, the file drawn differently by apply order with
    /// a deletion conflict, and the conflict visible on every replica.
    VisibleDeletionConflictByOrder,
}

#[derive(Clone, Debug)]
pub struct Failure {
    pub kind: FailureKind,
    /// Files the failure shows in.
    pub files: BTreeSet<String>,
    /// Files a person resolved prose in, this trial.
    pub prose_resolved: BTreeSet<String>,
    /// rn-c3w symptoms per file.
    pub symptoms: BTreeMap<String, BTreeSet<Symptom>>,
    pub detail: String,
}

pub struct KnownBug {
    pub id: &'static str,
    pub summary: &'static str,
    pub symptom: Symptom,
    /// Failure kinds the bug can show as.
    pub kinds: &'static [FailureKind],
    /// Only after a person recorded a prose resolution in the file
    /// (conditions (a) and (b)).
    pub after_prose_resolution: bool,
}

pub const ANY_STATE: &[FailureKind] = &[
    FailureKind::Divergence,
    FailureKind::FreshDiffers,
    FailureKind::MarkersOutsideProse,
    FailureKind::NotSettled,
    FailureKind::NotConverged,
    FailureKind::CommentsLost,
];

/// rn-c3w: three pijul-core bugs after a recorded prose resolution.
pub const KNOWN_BUGS: &[KnownBug] = &[
    KnownBug {
        id: "rn-c3w/2",
        summary: "same changes, one replica clean and another with a deletion conflict",
        symptom: Symptom::PullOrderDeletionConflict,
        kinds: &[FailureKind::Divergence, FailureKind::FreshDiffers],
        after_prose_resolution: true,
    },
    KnownBug {
        id: "rn-c3w/1",
        summary: "recorded resolution comes back with conflict markers",
        symptom: Symptom::RecordComesBackWithMarkers,
        kinds: ANY_STATE,
        after_prose_resolution: true,
    },
    KnownBug {
        id: "rn-c3w/3",
        summary: "recorded resolution comes back as a cycle or reordered",
        symptom: Symptom::CycleOrReorder,
        kinds: ANY_STATE,
        after_prose_resolution: true,
    },
    KnownBug {
        id: "rn-c3w/4",
        summary: "same changes, a deletion conflict drawn by apply order, visible everywhere",
        symptom: Symptom::VisibleDeletionConflictByOrder,
        kinds: &[FailureKind::Divergence, FailureKind::FreshDiffers],
        after_prose_resolution: false,
    },
];

/// The known bug a failure is, if (a) a person recorded a prose resolution,
/// (b) every file involved is one they resolved, and (c) one of those files
/// shows the bug's symptom. Never for errors or rebuild mismatches.
///
/// Case 4 needs no prose resolution, but every file involved must show its
/// symptom (a deletion conflict drawn by apply order, visible on every
/// replica), and the trial's conflict reports must agree (checked before
/// the failure is raised).
pub fn classify(f: &Failure) -> Option<&'static KnownBug> {
    if f.files.is_empty() {
        return None;
    }
    let resolved = !f.prose_resolved.is_empty() && f.files.is_subset(&f.prose_resolved);
    let has = |file: &String, s: Symptom| f.symptoms.get(file).is_some_and(|x| x.contains(&s));
    KNOWN_BUGS.iter().find(|bug| {
        bug.kinds.contains(&f.kind)
            && if bug.after_prose_resolution {
                resolved && f.files.iter().any(|file| has(file, bug.symptom))
            } else {
                f.files.iter().all(|file| has(file, bug.symptom))
            }
    })
}
