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
    /// A line a person wrote in an unrecorded draft is gone from the file
    /// (CLI sync fuzz).
    DraftLost,
    /// The index after catch-up lists or shows runes differently from a
    /// cold rebuild of it (CLI sync fuzz).
    IndexDiffersFromRebuild,
    /// A command failed that must succeed (CLI sync fuzz).
    CommandFailed,
    /// A recorded change inserts a conflict-marker line as text, or a
    /// draft fold's temporary change (`unrecorded draft`) is on a channel
    /// (CLI sync fuzz; never a known bug).
    MarkersRecorded,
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
    /// Case 6: a Runes resolution does not rebuild from its declared
    /// inputs in the declared order, but does from the same inputs in the
    /// replica's log order: the inputs draw the file differently by apply
    /// order.
    ResolutionInputsDrawnByApplyOrder,
    /// Case 7: replaying each replica's own log, in its order, on a fresh
    /// store with no resolver reproduces each replica's rendering: the
    /// same changes draw the file differently by apply order alone.
    DrawnByApplyOrderAlone,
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

/// What bugs 1 and 3 can show as. Not a lost or duplicated comment: rn-c3w
/// documents no comment loss, so a Runes comment bug is never excused as
/// one of them (review T2).
pub const AFTER_RECORD: &[FailureKind] = &[
    FailureKind::Divergence,
    FailureKind::FreshDiffers,
    FailureKind::MarkersOutsideProse,
    FailureKind::NotSettled,
    FailureKind::NotConverged,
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
        kinds: AFTER_RECORD,
        after_prose_resolution: true,
    },
    KnownBug {
        id: "rn-c3w/3",
        summary: "recorded resolution comes back as a cycle or reordered",
        symptom: Symptom::CycleOrReorder,
        kinds: AFTER_RECORD,
        after_prose_resolution: true,
    },
    KnownBug {
        id: "rn-c3w/4",
        summary: "same changes, a deletion conflict drawn by apply order, visible everywhere",
        symptom: Symptom::VisibleDeletionConflictByOrder,
        kinds: &[FailureKind::Divergence, FailureKind::FreshDiffers],
        after_prose_resolution: false,
    },
    KnownBug {
        id: "rn-c3w/6",
        summary: "a resolution rebuilds from its inputs only in the replica's apply order",
        symptom: Symptom::ResolutionInputsDrawnByApplyOrder,
        kinds: &[FailureKind::RebuildMismatch],
        after_prose_resolution: true,
    },
    KnownBug {
        id: "rn-c3w/7",
        summary: "same changes, drawn differently by apply order alone (fresh replays reproduce each replica)",
        symptom: Symptom::DrawnByApplyOrderAlone,
        kinds: &[FailureKind::Divergence],
        after_prose_resolution: false,
    },
];

/// The known bug a failure is, if (a) a person recorded a prose resolution,
/// (b) every file involved is one they resolved, and (c) one of those files
/// shows the bug's symptom. Never for errors; a rebuild mismatch only as
/// case 6 (rebuilt in the replica's log order).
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

/// The lines of `text` outside conflict regions, and those inside (marker
/// lines dropped), blank lines left out.
pub fn split_conflicts(text: &str) -> (Vec<String>, Vec<String>) {
    let (mut outside, mut inside) = (Vec::new(), Vec::new());
    let mut depth = 0usize;
    for l in text.lines() {
        if l.starts_with(">>>>>>>") {
            depth += 1;
            continue;
        }
        if l.starts_with("<<<<<<<") {
            depth = depth.saturating_sub(1);
            continue;
        }
        if l.starts_with("=======") || l.trim().is_empty() {
            continue;
        }
        if depth > 0 {
            inside.push(l.to_string());
        } else {
            outside.push(l.to_string());
        }
    }
    (outside, inside)
}

/// Case 4's location rule (review T2): the renderings differ only inside
/// the deletion conflict. Outside it, two renderings may differ only by
/// lines the other draws inside its conflict (the documented untouched
/// comment pulled into it); any other difference is not case 4.
pub fn differs_only_inside_conflicts(texts: &[&str]) -> bool {
    let split: Vec<(Vec<String>, Vec<String>)> = texts.iter().map(|t| split_conflicts(t)).collect();
    let count = |v: &[String]| {
        let mut m: BTreeMap<String, usize> = BTreeMap::new();
        for l in v {
            *m.entry(l.clone()).or_default() += 1;
        }
        m
    };
    for (oi, _) in &split {
        for (oj, ij) in &split {
            let (ci, cj, inj) = (count(oi), count(oj), count(ij));
            for (l, n) in &ci {
                let extra = n.saturating_sub(cj.get(l).copied().unwrap_or(0));
                if extra > inj.get(l).copied().unwrap_or(0) {
                    return false;
                }
            }
        }
    }
    true
}
