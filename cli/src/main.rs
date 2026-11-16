mod authors;
mod checks;
mod color;
mod doctor_migrate;
mod links;
mod moves;
mod output;
mod remote;
mod saving;
mod screen;
mod sync;
mod table;
mod user_config;
use atty::Stream;
use authors::{Claims, CommitAuthor};
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use runes_core::cache;
use runes_core::config::{discover_stores, ensure_dir, get_store, Store};
use runes_core::engine::{self, ChangeHash, ChangeInfo, ChangeMeta, Engine};
use runes_core::identity::{Identity, Mailmap, UserDisplay, MAILMAP_FILE};
use runes_core::layout;
use runes_core::model::{
    discover_project_docs, ensure_title, has_frontmatter, id_len, new_milestone_doc, new_rune_doc,
    next_short_id, parse_doc, parse_doc_text, parse_full_id, render_doc, replace_title, slugify,
    RuneDoc,
};
use runes_core::paths::{runes_home, user_home};
use runes_core::schema::{find_kind_template_path, load_kind_template, load_schema};
use runes_core::state::{self, StateConfig};
use runes_core::write_atomic;
use runes_core::{Error, Result};
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::rc::Rc;
use user_config::UserConfig;

#[derive(Debug, Parser)]
#[command(
    name = "runes",
    version,
    about = "A local-first issue tracker stored as markdown rune docs",
    propagate_version = true
)]
struct Cli {
    /// Print one JSON object (schema 1, docs/schema.md) on stdout instead of
    /// text; failures too, as {"schema": 1, "error": {...}}
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Option<CliCommand>,
}

#[derive(Debug, Subcommand)]
enum CliCommand {
    /// Create a new rune doc (task, bug, milestone, doc, decision, ...)
    New(NewArgs),
    /// List rune docs with optional filters
    List(ListArgs),
    /// Full-text search rune titles and bodies
    Search(SearchArgs),
    /// Show a rune doc by ID
    Show(ShowArgs),
    /// Edit metadata on an existing rune doc
    Edit(EditArgs),
    /// Record pending rune doc changes in the store
    Commit(CommitArgs),
    /// Move a rune doc to a different project
    Move(MoveArgs),
    /// Archive a rune doc (hidden from lists; to bring it back, remove
    /// `archived #true` from its file and `runes commit <id>`)
    Archive(ArchiveArgs),
    /// Delete a rune doc: a recorded rune becomes a tombstone (archived and
    /// deleted, its id kept); a never-recorded draft is removed
    Delete(DeleteArgs),
    /// Show change log for store or a specific rune doc
    Log(LogArgs),
    /// Show diff for a rune doc at a revision or between revisions
    Diff(DiffArgs),
    /// Restore a rune doc to a previous revision
    Restore(RestoreArgs),
    /// Pull, then push: exchange changes with the store's remote
    Sync(SyncArgs),
    /// Fetch the remote's changes and apply them here
    Pull(ExchangeArgs),
    /// Send this store's changes to the remote, signing yours first
    Push(ExchangeArgs),
    /// Serve the exchange protocol for a store (used over ssh)
    #[command(hide = true)]
    Serve(ServeArgs),
    /// Manage stores
    #[command(subcommand)]
    Store(StoreCommand),
    /// Read and write config values
    #[command(subcommand)]
    Config(ConfigCommand),
    /// Initialize runes for a repo or globally
    Init(InitArgs),
    /// Add a comment to a rune doc
    Comment(CommentArgs),
    /// Show a quickstart guide for using runes
    Quickstart(QuickstartArgs),
}

#[derive(Debug, Parser)]
struct QuickstartArgs {
    /// Write the guide for an AI agent (the default when one is detected)
    #[arg(long)]
    agent: bool,
    /// Write the guide for a person at a terminal (the default otherwise)
    #[arg(long, conflicts_with = "agent")]
    human: bool,
}

#[derive(Debug, Subcommand)]
enum StoreCommand {
    /// Initialize a new store
    Init {
        /// Store name
        name: String,
        /// Path to the store directory (default <runes home>/stores/<name>; the runes home is $RUNES_HOME or ~/.runes)
        #[arg(long)]
        path: Option<PathBuf>,
        /// Set as the default store
        #[arg(long)]
        default: bool,
    },
    /// List configured stores
    List,
    /// Show store details
    Info {
        /// Store name (uses default store if omitted)
        name: Option<String>,
    },
    /// Remove a store from config
    Remove {
        /// Store name
        name: String,
    },
    /// Make a new store that replicates the one at <url> (a path,
    /// ssh://[user@]host[:port]/path, or host:path); its remote `origin` is <url>
    Clone {
        /// Where the store is: a path, ssh://[user@]host[:port]/path, or host:path
        url: String,
        /// Store name (default: the last part of <url>)
        #[arg(long)]
        name: Option<String>,
        /// Store directory (default <runes home>/stores/<name>)
        #[arg(long)]
        path: Option<PathBuf>,
        /// Set as the default store
        #[arg(long)]
        default: bool,
    },
    /// Create the store at a remote's location and push everything to it
    Publish {
        /// Remote name
        remote: String,
        /// Store (default store if omitted)
        #[arg(long)]
        store: Option<String>,
    },
    /// Manage a store's remotes
    #[command(subcommand)]
    Remote(RemoteCommand),
    /// Check store health and fix issues
    Doctor {
        /// Store name
        store: String,
        /// Convert a jj store to a Pijul store, once (builds with the
        /// `migrate-jj` feature). Stop all agents first; afterwards relink
        /// `runes` to this build before they resume
        #[arg(long = "from-jj")]
        from_jj: bool,
        /// With --from-jj: print the plan and change nothing
        #[arg(long = "dry-run")]
        dry_run: bool,
        /// Undo --from-jj: an interrupted one, or a finished one while the
        /// new store holds no later changes (the jj store and config come back)
        #[arg(long)]
        rollback: bool,
        /// With --from-jj: uncommitted jj edits are refused (default),
        /// carried over as unrecorded edits, or left in the backup
        #[arg(long, value_name = "refuse|carry|leave", default_value = "refuse")]
        uncommitted: String,
    },
}

#[derive(Debug, Subcommand)]
enum RemoteCommand {
    /// Add a remote (or change its URL)
    Add {
        name: String,
        url: String,
        #[arg(long)]
        store: Option<String>,
    },
    /// Remove a remote
    Remove {
        name: String,
        #[arg(long)]
        store: Option<String>,
    },
    /// List remotes
    List {
        #[arg(long)]
        store: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum ConfigCommand {
    /// List all config values
    List {
        /// Show global config only
        #[arg(short, long)]
        global: bool,
    },
    /// Get a config value by key
    Get {
        /// Config key (e.g. user.email, defaults.store)
        key: String,
        /// Read from global config
        #[arg(short, long)]
        global: bool,
    },
    /// Set a config value
    Set {
        /// Config key (e.g. user.email, defaults.store)
        key: String,
        /// Value to set
        value: String,
        /// Write to global config
        #[arg(short, long)]
        global: bool,
    },
    /// Remove a config value
    Unset {
        /// Config key to remove
        key: String,
        /// Remove from global config
        #[arg(short, long)]
        global: bool,
    },
}

#[derive(Debug, Parser)]
struct InitArgs {
    /// Project prefix (optionally store:project)
    #[arg(long)]
    project: Option<String>,
    /// Skip installing the agent skill (init refreshes it on every run otherwise)
    #[arg(long = "no-skill", conflicts_with = "force_skill")]
    no_skill: bool,
    /// Overwrite a hand-edited agent skill (unedited ones refresh silently)
    #[arg(long = "force-skill")]
    force_skill: bool,
}

#[derive(Debug, Parser)]
struct NewArgs {
    /// Title for the new rune doc
    title: String,
    /// Target project (or store:project)
    #[arg(long)]
    project: Option<String>,
    /// Store to create the doc in
    #[arg(long)]
    store: Option<String>,
    /// Rune kind (task, bug, milestone, doc, decision, or a project's own)
    #[arg(short = 'k', long = "kind")]
    command_kind: Option<String>,
    /// Initial status
    #[arg(long)]
    status: Option<String>,
    /// Assignee
    #[arg(long)]
    assignee: Option<String>,
    /// Parent rune ID
    #[arg(long)]
    parent: Option<String>,
    /// Milestone ID to associate with
    #[arg(long)]
    milestone: Option<String>,
    /// Override the generated ID
    #[arg(long = "id")]
    id_override: Option<String>,
    /// Add a label (repeatable)
    #[arg(short = 'l', long = "label")]
    labels: Vec<String>,
    /// Add a relation e.g. "blocks:runes-x1" (repeatable)
    #[arg(long = "relation")]
    relations: Vec<String>,
    /// Add a dependency (repeatable)
    #[arg(long = "dep")]
    deps: Vec<String>,
    /// Body, or full doc whose frontmatter seeds metadata (use - for stdin)
    #[arg(short = 'f', long = "file")]
    file: Option<PathBuf>,
    /// Open editor after creation
    #[arg(short = 'e', long = "edit")]
    edit: bool,
    /// Commit immediately, even where a bare `new` would leave a draft
    #[arg(long = "commit", conflicts_with = "no_commit")]
    commit: bool,
    /// Leave the new doc uncommitted for in-place editing, then `runes commit <id>`
    #[arg(long = "no-commit")]
    no_commit: bool,
    /// Commit message (implies commit)
    #[arg(short = 'm', long = "message")]
    message: Option<String>,
}

/// Built-in views, in the order they are listed to users.
const BUILTIN_VIEWS: &[(&str, &str)] = &[
    ("open", "runes that aren't closed yet (the default)"),
    ("mine", "open runes assigned to you"),
    ("all", "every rune, whatever its status"),
    ("closed", "runes in the closed state"),
];

const VIEW_OPEN: &str = "open";
const VIEW_MINE: &str = "mine";
const VIEW_ALL: &str = "all";
const VIEW_CLOSED: &str = "closed";

fn builtin_views_help() -> String {
    let mut help = String::from("Built-in views (runes list <view>):\n");
    for (name, description) in BUILTIN_VIEWS {
        help.push_str(&format!("  {name:<8}{description}\n"));
    }
    help
}

/// `list --help` epilogue: the views, then what a listing sees of edits
/// made outside runes (the index's freshness contract, docs/schema.md).
fn list_help() -> String {
    format!(
        "{}\nFreshness: rows a listing returns are re-read when their file changed, so\n\
         they never show stale fields, and are marked `*` when they differ from what\n\
         was recorded. Filters match what runes last read: after editing a file\n\
         directly, a filtered list can miss the rune (or still include it) until you\n\
         `runes commit <id>` it or pass --fresh (--all always re-reads every file).\n",
        builtin_views_help()
    )
}

#[derive(Debug, Default, Parser)]
#[command(after_help = list_help())]
struct ListArgs {
    /// Built-in view to apply (open, mine, all, closed)
    #[arg(value_name = "view")]
    view: Option<String>,
    /// Store to list from
    #[arg(long)]
    store: Option<String>,
    /// Filter by project (or store:project; empty string for all)
    #[arg(long)]
    project: Option<String>,
    /// Every matching row, no page limit; without a view it also means the
    /// `all` view (any status). Stats every file first, like --fresh.
    #[arg(long = "all")]
    all: bool,
    /// Filter by kind (e.g. tasks, bugs, docs, decisions, milestones)
    #[arg(short = 'k', long = "kind")]
    kind: Option<String>,
    /// Filter by status
    #[arg(long)]
    status: Option<String>,
    /// Filter by assignee
    #[arg(long)]
    assignee: Option<String>,
    /// Show only archived docs
    #[arg(long, conflicts_with = "with_archived")]
    archived: bool,
    /// Include archived docs in results
    #[arg(long = "with-archived", conflicts_with = "archived")]
    with_archived: bool,
    /// Include archived docs and the tombstones of deleted runes
    #[arg(long = "with-deleted", conflicts_with = "archived")]
    with_deleted: bool,
    /// Filter by label (repeatable)
    #[arg(short = 'l', long = "label")]
    labels: Vec<String>,
    /// Show only blocked runes (have unresolved deps)
    #[arg(long, conflicts_with = "ready")]
    blocked: bool,
    /// Show only ready runes (no unresolved deps)
    #[arg(long, conflicts_with = "blocked")]
    ready: bool,
    /// Show runes blocked by a specific rune ID
    #[arg(long = "blocked-by")]
    blocked_by: Option<String>,
    /// Show runes that block a specific rune ID
    #[arg(long)]
    blocks: Option<String>,
    /// Rows per page (default 50)
    #[arg(long, conflicts_with = "all")]
    limit: Option<usize>,
    /// Rows to skip before the page
    #[arg(long, default_value_t = 0)]
    offset: usize,
    /// Order: updated, created, id, title or status, optionally :asc or :desc
    /// (default updated:desc; ties by id)
    #[arg(long)]
    sort: Option<String>,
    /// Re-read every rune file first, so filters see edits made outside runes
    #[arg(long)]
    fresh: bool,
    /// Columns to show, in order: id,kind,status,assignee,labels,title,updated,created
    #[arg(long, value_name = "LIST")]
    columns: Option<String>,
}

#[derive(Debug, Parser)]
struct SearchArgs {
    /// Text to look for in rune titles and bodies (including comments)
    term: String,
    /// Store to search
    #[arg(long)]
    store: Option<String>,
    /// Filter by project (or store:project; empty string for all)
    #[arg(long)]
    project: Option<String>,
    /// Filter by status (all statuses are searched by default)
    #[arg(long)]
    status: Option<String>,
    /// Filter by label (repeatable)
    #[arg(short = 'l', long = "label")]
    labels: Vec<String>,
    /// Search only archived docs
    #[arg(long, conflicts_with = "with_archived")]
    archived: bool,
    /// Include archived docs in results
    #[arg(long = "with-archived", conflicts_with = "archived")]
    with_archived: bool,
    /// Include archived docs and the tombstones of deleted runes
    #[arg(long = "with-deleted", conflicts_with = "archived")]
    with_deleted: bool,
    /// Every match, no page limit (stats every file first, like --fresh)
    #[arg(long = "all")]
    all: bool,
    /// Rows per page (default 50)
    #[arg(long, conflicts_with = "all")]
    limit: Option<usize>,
    /// Rows to skip before the page
    #[arg(long, default_value_t = 0)]
    offset: usize,
    /// Order (default: relevance): updated, created, id, title or status, optionally :asc or :desc
    #[arg(long)]
    sort: Option<String>,
    /// Re-read every rune file first, so filters see edits made outside runes
    #[arg(long)]
    fresh: bool,
    /// Columns to show, in order: id,kind,status,assignee,labels,title,updated,created
    #[arg(long, value_name = "LIST")]
    columns: Option<String>,
}

#[derive(Debug, Parser)]
struct ShowArgs {
    /// Rune doc ID (or store:id)
    id: String,
    /// Show rune at a specific revision
    #[arg(long)]
    revision: Option<String>,
}

#[derive(Debug, Parser)]
struct EditArgs {
    /// Rune doc ID (or store:id); several apply the field flags to each,
    /// recorded as one change per rune in one transaction
    #[arg(required = true, num_args = 1..)]
    ids: Vec<String>,
    /// Set the title
    #[arg(long)]
    title: Option<String>,
    /// Set the status
    #[arg(long)]
    status: Option<String>,
    /// Set the assignee (use "none" to clear)
    #[arg(long)]
    assignee: Option<String>,
    /// Add a label (repeatable)
    #[arg(long = "label")]
    add_labels: Vec<String>,
    /// Remove a label (repeatable)
    #[arg(long = "remove-label")]
    remove_labels: Vec<String>,
    /// Set the milestone
    #[arg(long)]
    milestone: Option<String>,
    /// Add a relation e.g. "blocks:runes-x1" (repeatable)
    #[arg(long = "relation")]
    add_relations: Vec<String>,
    /// Remove a relation (repeatable)
    #[arg(long = "remove-relation")]
    remove_relations: Vec<String>,
    /// Add a dependency (repeatable)
    #[arg(long = "dep")]
    add_deps: Vec<String>,
    /// Remove a dependency (repeatable)
    #[arg(long = "remove-dep")]
    remove_deps: Vec<String>,
    /// Replace body, or full doc with frontmatter (use - for stdin)
    #[arg(short = 'f', long = "file")]
    file: Option<PathBuf>,
    /// Open editor
    #[arg(short = 'e', long = "edit")]
    edit: bool,
    /// Skip auto-commit after edit
    #[arg(long = "no-commit")]
    no_commit: bool,
    /// Commit message (implies commit)
    #[arg(short = 'm', long = "message")]
    message: Option<String>,
}

#[derive(Debug, Parser)]
struct CommitArgs {
    /// Rune IDs to commit (just those runes, one change each)
    targets: Vec<String>,
    /// Commit all runes in a specific store
    #[arg(long = "store")]
    store: Option<String>,
    /// Commit all runes in a specific project (within the default store)
    #[arg(long = "project")]
    project: Option<String>,
    /// Commit message
    #[arg(short = 'm', long = "message")]
    message: Option<String>,
    /// Override commit author (email or "Name <email>")
    #[arg(long)]
    author: Option<String>,
}

#[derive(Debug, Parser)]
struct MoveArgs {
    /// Rune doc ID to move
    id: String,
    /// Destination project
    #[arg(long = "project")]
    target_project: String,
    /// New parent rune ID in the destination project
    #[arg(long)]
    parent: Option<String>,
    /// Skip auto-commit after move
    #[arg(long = "no-commit")]
    no_commit: bool,
    /// Commit message (implies commit)
    #[arg(short = 'm', long = "message")]
    message: Option<String>,
}

#[derive(Debug, Parser)]
struct ArchiveArgs {
    /// Rune doc ID to archive
    id: String,
    /// Skip auto-commit after archive
    #[arg(long = "no-commit")]
    no_commit: bool,
    /// Commit message (implies commit)
    #[arg(short = 'm', long = "message")]
    message: Option<String>,
}

#[derive(Debug, Parser)]
struct DeleteArgs {
    /// Rune doc ID to delete
    id: String,
    /// Required to delete a recorded rune (a never-recorded draft needs none)
    #[arg(long)]
    force: bool,
    /// Skip auto-commit after delete
    #[arg(long = "no-commit")]
    no_commit: bool,
    /// Commit message (implies commit)
    #[arg(short = 'm', long = "message")]
    message: Option<String>,
}

#[derive(Debug, Parser)]
struct LogArgs {
    /// Rune ID: <project>-<shortid>, <store>:<project>-<shortid>, or bare <shortid>
    /// (bare shortid requires the rune to still exist on disk)
    id: Option<String>,
    /// Filter by project (or store:project)
    #[arg(long, conflicts_with_all = ["id", "all"])]
    project: Option<String>,
    /// Max number of entries to show
    #[arg(long)]
    limit: Option<usize>,
    /// Filter to a specific section (requires rune ID)
    #[arg(long)]
    section: Option<String>,
    /// Filter by change author
    #[arg(long = "changed-by")]
    changed_by: Option<String>,
    /// Disable pager
    #[arg(long)]
    no_pager: bool,
    /// Show all projects (ignore default project)
    #[arg(long, conflicts_with = "id")]
    all: bool,
}

#[derive(Debug, Parser)]
struct DiffArgs {
    /// Rune doc ID
    id: String,
    /// Show what changed in this specific revision
    #[arg(short = 'r', long = "revision", conflicts_with_all = ["from", "to"])]
    revision: Option<String>,
    /// Diff from this revision (to working copy, or to --to revision)
    #[arg(long)]
    from: Option<String>,
    /// Diff to this revision (requires --from)
    #[arg(long, requires = "from")]
    to: Option<String>,
}

#[derive(Debug, Parser)]
struct RestoreArgs {
    /// Rune doc ID to restore
    id: String,
    /// Revision to restore from
    #[arg(long)]
    revision: String,
    /// Skip auto-commit after restore
    #[arg(long = "no-commit")]
    no_commit: bool,
    /// Commit message (implies commit)
    #[arg(short = 'm', long = "message")]
    message: Option<String>,
}

#[derive(Debug, Parser)]
struct CommentArgs {
    /// Rune doc ID (or store:id)
    id: String,
    /// Comment text
    #[arg(short = 'm', long = "message")]
    message: Option<String>,
    /// Read comment from file (use - for stdin)
    #[arg(short = 'f', long = "file", conflicts_with = "message")]
    file: Option<PathBuf>,
    /// Skip auto-commit after commenting
    #[arg(long = "no-commit")]
    no_commit: bool,
}

#[derive(Debug, Parser)]
struct SyncArgs {
    /// Store to sync
    #[arg(long)]
    store: Option<String>,
    /// Remote to sync with (default `origin`, else the only one)
    #[arg(long)]
    remote: Option<String>,
}

#[derive(Debug, Parser)]
struct ExchangeArgs {
    /// Store (default store if omitted)
    #[arg(long)]
    store: Option<String>,
    /// Remote (default `origin`, else the only one)
    #[arg(long)]
    remote: Option<String>,
}

#[derive(Debug, Parser)]
struct ServeArgs {
    /// Speak the protocol on stdin and stdout (the only transport)
    #[arg(long, required = true)]
    stdio: bool,
    /// Create the store if there is none (`store publish`)
    #[arg(long)]
    init: bool,
    /// Serve reads only: refuse every push, and `--init` (for a forced
    /// ssh command that gives a key read access)
    #[arg(long, conflicts_with = "init")]
    read_only: bool,
    /// The store's directory
    path: PathBuf,
}

fn main() {
    if let Some(reason) = runes_core::paths::test_guard_violation() {
        eprintln!("error: RUNES_TEST_GUARD refuses to run: {reason}");
        std::process::exit(runes_core::paths::TEST_GUARD_EXIT);
    }
    restore_default_sigpipe();
    let cli = parse_cli();
    output::set_json(cli.json);
    let command = cli.command.unwrap_or(CliCommand::List(ListArgs::default()));
    let result = handle_command(command);
    if std::env::var_os("RUNES_TEST_COUNT_OPENS").is_some() {
        eprintln!("engine-opens={}", engine::opens());
        eprintln!("history-walks={}", engine::history_walks());
        eprintln!("index-ingests={}", cache::ingests());
        eprintln!("index-recorded-reads={}", cache::recorded_reads());
        eprintln!("index-file-ingests={}", cache::file_ingests());
    }
    if let Err(err) = result {
        let message = with_hint(err.to_string());
        // Under --json stdout carries the error as JSON; stderr keeps the
        // line a person reads either way.
        if output::json() {
            output::error("error", &message);
        }
        eprintln!("error: {message}");
        std::process::exit(1);
    }
}

/// What to do next, for failures whose own text cannot say it.
fn with_hint(message: String) -> String {
    if message.contains("open pristine") && message.contains("Permission denied") {
        // The engine's database is opened read-write by every command.
        return format!(
            "{message}. runes needs write access to the store directory, even to read it: \
             check the permissions of the store's `.pijul-runes` directory"
        );
    }
    message
}

/// Parse argv, teaching `runes init --help` about this machine's stores.
/// The listing costs a directory scan, so only a help run pays for it.
fn parse_cli() -> Cli {
    let mut command = Cli::command();
    let wants_help = std::env::args().any(|arg| arg == "-h" || arg == "--help" || arg == "help");
    if wants_help {
        if let Some(text) = stores_help_text() {
            command = command.mut_subcommand("init", |init| init.after_help(text));
        }
    }
    let parsed = command
        .try_get_matches()
        .and_then(|matches| Cli::from_arg_matches(&matches));
    parsed.unwrap_or_else(|err| {
        use clap::error::ErrorKind;
        let informational = matches!(
            err.kind(),
            ErrorKind::DisplayHelp
                | ErrorKind::DisplayVersion
                | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
        );
        // A usage error under --json is JSON too (exit 2, as clap's).
        if output::args_want_json() && !informational {
            let message = err.render().to_string();
            // The whole error, not just its first line: clap names the
            // missing or bad argument on the lines that follow.
            let detail = message
                .lines()
                .take_while(|line| !line.starts_with("Usage:") && !line.starts_with("For more"))
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .collect::<Vec<_>>()
                .join(" ");
            output::error("usage", detail.trim_start_matches("error: "));
            eprint!("{message}");
            std::process::exit(2);
        }
        err.exit()
    })
}

/// Rust ignores SIGPIPE, so writing past a closed pipe (`runes show <id> | head -3`)
/// panics instead of ending quietly the way other unix CLIs do.
fn restore_default_sigpipe() {
    #[cfg(unix)]
    // SAFETY: installing a signal disposition before any threads are spawned.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
}

fn handle_command(command: CliCommand) -> Result<()> {
    match command {
        CliCommand::New(args) => run_new(args),
        CliCommand::List(args) => run_list(args),
        CliCommand::Search(args) => run_search(args),
        CliCommand::Show(args) => run_show(args),
        CliCommand::Edit(args) => run_edit(args),
        CliCommand::Commit(args) => run_commit(args),
        CliCommand::Move(args) => run_move(args),
        CliCommand::Archive(args) => run_archive(args),
        CliCommand::Delete(args) => run_delete(args),
        CliCommand::Log(args) => run_log(args),
        CliCommand::Diff(args) => run_diff(args),
        CliCommand::Restore(args) => run_restore(args),
        CliCommand::Sync(args) => exit_with(sync::run(
            sync::Direction::Both,
            args.store.as_deref(),
            args.remote.as_deref(),
        )),
        CliCommand::Pull(args) => exit_with(sync::run(
            sync::Direction::Pull,
            args.store.as_deref(),
            args.remote.as_deref(),
        )),
        CliCommand::Push(args) => exit_with(sync::run(
            sync::Direction::Push,
            args.store.as_deref(),
            args.remote.as_deref(),
        )),
        CliCommand::Serve(args) => sync::serve(&args.path, args.init, args.read_only),
        CliCommand::Store(store_cmd) => run_store(store_cmd),
        CliCommand::Config(config_cmd) => run_config(config_cmd),
        CliCommand::Init(args) => run_init(args),
        CliCommand::Comment(args) => run_comment(args),
        CliCommand::Quickstart(args) => run_quickstart(args),
    }
}
fn default_store_path(name: &str) -> Result<PathBuf> {
    Ok(runes_home()?.join("stores").join(name))
}

/// A change as the CLI renders it.
#[derive(Clone, Debug)]
struct LogEntry {
    revision: String,
    timestamp: i64,
    /// Author display name, falling back to the email when the change has none.
    author: String,
    /// Author email, the key identities are recorded under. May be empty.
    author_email: String,
    /// The agent that acted for the author, if any.
    agent: Option<String>,
    /// Whether the change's signature checks out.
    verification: authors::LazyVerification,
    description: String,
    changed_files: Vec<String>,
}

impl LogEntry {
    fn identity(&self) -> Identity {
        Identity::from_parts(&self.author, &self.author_email)
    }

    fn from_info(info: ChangeInfo, claims: &Rc<Claims>) -> Self {
        Self::from_parts(
            info.hash.to_string(),
            info.timestamp,
            info.authors,
            info.message,
            info.paths,
            claims,
        )
    }

    /// An entry attributed and verified against the store's key claims.
    fn from_parts(
        revision: String,
        timestamp: i64,
        authors: Vec<engine::Author>,
        description: String,
        changed_files: Vec<String>,
        claims: &Rc<Claims>,
    ) -> Self {
        let who = claims.attribute(&authors);
        let verification = authors::LazyVerification::new(claims, ChangeHash::parse(&revision));
        Self {
            revision,
            timestamp,
            author: who.name,
            author_email: who.email,
            agent: who.agent,
            verification,
            description,
            changed_files,
        }
    }

    /// The author as `user.format` asks, then `via <agent>`, then the
    /// signature marker.
    fn render_author(&self, display: &UserDisplay) -> String {
        format!(
            "{}{}",
            authors::render(
                display,
                &self.author,
                &self.author_email,
                self.agent.as_deref(),
            ),
            self.verification.get().marker()
        )
    }

    /// A change in `show --json` (`createdBy`, `updatedBy`).
    fn change_json(&self) -> serde_json::Value {
        runes_core::view::change(
            &self.revision,
            self.timestamp,
            &runes_core::authorship::Attribution {
                name: self.author.clone(),
                email: self.author_email.clone(),
                agent: self.agent.clone(),
            },
            self.verification.get(),
        )
    }
}

/// The store's engine, opened once per process and shared by every step.
fn engine_for(store: &Store) -> Result<std::sync::Arc<Engine>> {
    engine::shared(&store.path)
}

/// The store's commits, newest first. The changes of one multi-rune commit
/// (one per rune, sharing a batch tag) read as one entry, so `limit` counts
/// commits.
fn rich_log(store: &Store, limit: usize) -> Result<Vec<LogEntry>> {
    let engine = engine_for(store)?;
    let claims = Rc::new(Claims::new(&store.path));
    let mut walk = limit.max(1);
    loop {
        let changes = engine.log(walk, true)?;
        let exhausted = changes.len() < walk;
        let mut entries: Vec<(Option<String>, LogEntry)> = Vec::new();
        for info in changes {
            let batch = info.batch.clone();
            match entries.last_mut() {
                Some((Some(tag), entry)) if batch.as_ref() == Some(tag) => {
                    entry.changed_files.extend(info.paths);
                }
                _ => entries.push((batch, LogEntry::from_info(info, &claims))),
            }
        }
        // The last group may continue past the walk unless it is beyond the
        // limit or the log ended.
        if exhausted || entries.len() > limit {
            entries.truncate(limit);
            return Ok(entries.into_iter().map(|(_, entry)| entry).collect());
        }
        walk = walk.saturating_mul(2);
    }
}

/// The rune's own history, newest first (its path stands in for the files),
/// from the index's history (it follows moves; no history walk).
fn file_rich_log(store: &Store, rel_path: &Path, limit: usize) -> Result<Vec<LogEntry>> {
    let entries = cache::file_history(store, rel_path, limit)?;
    let claims = Rc::new(Claims::new(&store.path));
    let path = rel_path.display().to_string();
    Ok(entries
        .into_iter()
        .map(|entry| {
            LogEntry::from_parts(
                entry.hash,
                entry.timestamp,
                entry.authors,
                entry.message,
                vec![path.clone()],
                &claims,
            )
        })
        .collect())
}

fn resolve_revision(store: &Store, revision: &str) -> Result<ChangeHash> {
    engine_for(store)?.resolve_change(revision)
}

/// `revision` as a revision of the rune at `rel_path`: a multi-rune
/// commit's revision (one entry in the store log) reads the rune's own
/// change of that commit.
fn rune_revision(store: &Store, rel_path: &Path, revision: &str) -> Result<ChangeHash> {
    let hash = resolve_revision(store, revision)?;
    engine_for(store)?.change_for_file(rel_path, hash)
}

/// The file's text as of `revision` (inclusive), empty if it did not exist.
fn file_at_revision(store: &Store, rel_path: &Path, revision: &str) -> Result<String> {
    let hash = rune_revision(store, rel_path, revision)?;
    Ok(engine_for(store)?
        .file_at(rel_path, hash, true)?
        .unwrap_or_default())
}

/// The file's text just before and just after `revision`, each empty if
/// the file did not exist then.
fn file_around_revision(
    store: &Store,
    rel_path: &Path,
    revision: &str,
) -> Result<(String, String)> {
    let hash = rune_revision(store, rel_path, revision)?;
    let mut texts = engine_for(store)?
        .files_at(rel_path, &[(hash, false), (hash, true)])?
        .into_iter()
        .map(Option::unwrap_or_default);
    let before = texts.next().unwrap_or_default();
    let after = texts.next().unwrap_or_default();
    Ok((before, after))
}

/// Move a rune file or container on disk and in the engine, so the next
/// record keeps its history (a native move).
fn move_in_store(store: &Store, from: &Path, to: &Path) -> Result<()> {
    let rel = |p: &Path| -> Result<PathBuf> {
        p.strip_prefix(&store.path)
            .map(Path::to_path_buf)
            .map_err(|e| Error::new(e.to_string()))
    };
    let engine = engine_for(store)?;
    let lock = engine.lock_write()?;
    let to = rel(to)?;
    layout::prepare(&engine, &lock, &to)?;
    engine.move_path(&lock, &rel(from)?, &to)?;
    runes_core::note_moved(from, &store.path.join(&to));
    Ok(())
}
const DEFAULT_STORE_NAME: &str = "proj";

const DRAFT_MAX_AGE_DAYS: u64 = 30;

fn drafts_root(store_name: &str) -> Result<PathBuf> {
    Ok(runes_home()?.join("drafts").join(store_name))
}

/// Build a draft file path under `~/.runes/drafts/<store>/<proj>/` for editor-based edits.
///
/// Format: `<rune_id>--<content_hash>--<title_slug>.md`
/// where `content_hash` is a short hash of the original content for uniqueness.
fn draft_path(store_name: &str, rune_id: &str, title: &str, content: &str) -> Result<PathBuf> {
    use std::hash::{Hash, Hasher};
    let parsed = parse_full_id(rune_id)?;
    let drafts_dir = drafts_root(store_name)?.join(&parsed.project);
    ensure_dir(&drafts_dir)?;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    content.hash(&mut hasher);
    let content_hash = format!("{:07x}", hasher.finish() & 0x0FFFFFFF);
    let slug: String = slugify(title).chars().take(60).collect();
    let filename = format!("{rune_id}--{content_hash}--{slug}.md");
    Ok(drafts_dir.join(filename))
}

/// A draft open in an editor, for as long as this lives: an exclusive
/// `flock` on `.<draft name>.open` beside it, which the kernel drops if the
/// process dies. Pruning leaves a draft alone while another process holds
/// its marker.
struct DraftSession {
    marker: PathBuf,
    _file: fs::File,
}

fn draft_marker(draft: &Path) -> PathBuf {
    let name = draft
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    draft.with_file_name(format!(".{name}.open"))
}

/// `flock` with `LOCK_NB`: whether this call took the lock.
fn try_flock(file: &fs::File) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        // SAFETY: flock on a descriptor the caller owns.
        unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) == 0 }
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        true
    }
}

impl DraftSession {
    fn open(draft: &Path) -> Result<Self> {
        let marker = draft_marker(draft);
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&marker)?;
        try_flock(&file);
        Ok(Self {
            marker,
            _file: file,
        })
    }
}

impl Drop for DraftSession {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.marker);
    }
}

/// Whether another process has `draft` open in an editor.
fn draft_in_use(draft: &Path) -> bool {
    fs::OpenOptions::new()
        .write(true)
        .open(draft_marker(draft))
        .is_ok_and(|file| !try_flock(&file))
}

/// Drop drafts for a rune whose edits just landed: what is left over comes from an
/// aborted or failed editor session and is no longer recoverable state. A
/// draft another process has open in an editor is left alone.
fn prune_drafts_for_rune(store_name: &str, rune_id: &str) {
    let (Ok(parsed), Ok(root)) = (parse_full_id(rune_id), drafts_root(store_name)) else {
        return;
    };
    let Ok(entries) = fs::read_dir(root.join(&parsed.project)) else {
        return;
    };
    let prefix = format!("{rune_id}--");
    for entry in entries.flatten() {
        if entry.file_name().to_string_lossy().starts_with(&prefix) && !draft_in_use(&entry.path())
        {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// Delete drafts untouched for `max_age`, returning how many were removed; younger
/// drafts stay recoverable.
fn prune_aged_drafts(store_name: &str, max_age: std::time::Duration) -> Result<usize> {
    let Ok(projects) = fs::read_dir(drafts_root(store_name)?) else {
        return Ok(0);
    };
    let now = std::time::SystemTime::now();
    let mut removed = 0;
    for project in projects.flatten() {
        let Ok(entries) = fs::read_dir(project.path()) else {
            continue;
        };
        for entry in entries.flatten() {
            let aged = entry
                .metadata()
                .and_then(|meta| meta.modified())
                .ok()
                .and_then(|modified| now.duration_since(modified).ok())
                .is_some_and(|age| age >= max_age);
            if aged && !draft_in_use(&entry.path()) && fs::remove_file(entry.path()).is_ok() {
                removed += 1;
            }
        }
    }
    Ok(removed)
}

/// Exit like the start-up guard when a store path reaches the real home.
fn enforce_store_guard(path: &Path) {
    if let Some(reason) = runes_core::paths::guard_store_path(path) {
        eprintln!("error: RUNES_TEST_GUARD refuses to run: {reason}");
        std::process::exit(runes_core::paths::TEST_GUARD_EXIT);
    }
}

fn load_context() -> Result<(Vec<Store>, UserConfig, PathBuf)> {
    let cwd = std::env::current_dir().map_err(|e| Error::new(e.to_string()))?;
    let user_cfg = UserConfig::load_from_dir(&cwd)?;
    let stores = known_stores(&user_cfg)?;
    Ok((stores, user_cfg, cwd))
}

/// The discovered stores, with `user_cfg`'s store definitions merged in.
fn known_stores(user_cfg: &UserConfig) -> Result<Vec<Store>> {
    let mut stores = discover_stores()?;
    // Merge store definitions from KDL config (overrides discovered stores)
    for store_def in &user_cfg.stores {
        if store_def.path.is_empty() {
            continue;
        }
        // Stores are Pijul-only. A jj store (`backend "jj"` in older
        // configs) is still listed, and refused with the conversion hint
        // when a command resolves it, so other stores keep working.
        let store = Store::new(store_def.name.clone(), PathBuf::from(&store_def.path));
        if let Some(existing) = stores.iter_mut().find(|s| s.name == store.name) {
            *existing = store;
        } else {
            stores.push(store);
        }
    }
    for store in &stores {
        enforce_store_guard(&store.path);
    }
    Ok(stores)
}
fn split_store_prefix(spec: &str) -> (Option<String>, &str) {
    if let Some((store, rest)) = spec.split_once(':') {
        return (Some(store.to_string()), rest);
    }
    if let Some((store, rest)) = spec.split_once('/') {
        return (Some(store.to_string()), rest);
    }
    (None, spec)
}

fn resolve_store_with_context(
    stores: &[Store],
    user_config: &UserConfig,
    cwd: &Path,
    store_hint: Option<&str>,
) -> Result<Store> {
    let store = pick_store(stores, user_config, cwd, store_hint)?;
    refuse_jj_store(user_config, &store)?;
    Ok(store)
}

/// A jj store is listed but never opened or written; converting it is
/// rn-uf6.
fn refuse_jj_store(user_config: &UserConfig, store: &Store) -> Result<()> {
    // A store mid-swap (rn-uf6) is not used until the swap is finished or
    // rolled back, so a rollback never has later work to lose. Checked
    // first: early in the swap the jj store is still in place, and the
    // conversion hint would be wrong (e2e-migration M6).
    if doctor_migrate::swap_under_way(&store.path) {
        return Err(Error::new(format!(
            "a migration of store '{0}' was interrupted; run `runes store doctor {0}` to finish it, or add --rollback to undo it",
            store.name
        )));
    }
    if !engine::is_store(&store.path)
        && (store.path.join(".jj").is_dir() || is_jj_backend(user_config, &store.name))
    {
        return Err(Error::new(engine::jj_store_message(&store.name)));
    }
    Ok(())
}

/// Whether the config still names `store`'s backend as jj.
fn is_jj_backend(user_config: &UserConfig, store: &str) -> bool {
    user_config
        .stores
        .iter()
        .any(|def| def.name == store && !def.backend.is_empty() && def.backend != "pijul")
}

fn pick_store(
    stores: &[Store],
    user_config: &UserConfig,
    cwd: &Path,
    store_hint: Option<&str>,
) -> Result<Store> {
    if let Some(name) = store_hint {
        return get_store(stores, name);
    }
    if let Some(name) = user_config.store_for_path(cwd) {
        return get_store(stores, &name);
    }
    if let Some(name) = user_config.default_store.as_deref() {
        return get_store(stores, name);
    }
    if stores.len() == 1 {
        return Ok(stores[0].clone());
    }
    Err(Error::new(
        "No default store configured. Set defaults.store in ~/.runes/config.kdl or the repo's .runes/config.kdl",
    ))
}

fn resolve_store_and_project(
    stores: &[Store],
    user_config: &UserConfig,
    cwd: &Path,
    store_hint: Option<&str>,
    project_spec: Option<&String>,
) -> Result<(Store, Option<String>)> {
    if let Some(spec) = project_spec {
        let (project_store_hint, project) = split_store_prefix(spec);
        if project.is_empty() {
            return Err(Error::new("Project name may not be empty"));
        }
        let hint = project_store_hint.as_deref().or(store_hint);
        let store = resolve_store_with_context(stores, user_config, cwd, hint)?;
        return Ok((store, Some(project.to_string())));
    }
    let store = resolve_store_with_context(stores, user_config, cwd, store_hint)?;
    Ok((store, None))
}

fn resolve_store_and_project_required(
    stores: &[Store],
    user_config: &UserConfig,
    cwd: &Path,
    store_hint: Option<&str>,
    project_spec: &str,
) -> Result<(Store, String)> {
    let (project_store_hint, project) = split_store_prefix(project_spec);
    if project.is_empty() {
        return Err(Error::new("Project name may not be empty"));
    }
    let hint = project_store_hint.as_deref().or(store_hint);
    let store = resolve_store_with_context(stores, user_config, cwd, hint)?;
    Ok((store, project.to_string()))
}

fn resolve_store_and_id(
    stores: &[Store],
    user_config: &UserConfig,
    cwd: &Path,
    store_hint: Option<&str>,
    id_spec: &str,
) -> Result<(Store, String)> {
    let (project_store_hint, id_part) = split_store_prefix(id_spec);
    if id_part.is_empty() {
        return Err(Error::new("ID may not be empty"));
    }
    let hint = project_store_hint.as_deref().or(store_hint);
    let store = resolve_store_with_context(stores, user_config, cwd, hint)?;
    Ok((store, id_part.to_string()))
}

/// Resolve a rune ID spec to its store and file path.
///
/// Accepts all three forms:
/// - `store:project-short` (fully qualified)
/// - `project-short` (uses default store)
/// - `short` (uses default store, tries default project first, then scans all projects)
fn resolve_rune_id(
    stores: &[Store],
    user_config: &UserConfig,
    cwd: &Path,
    id_spec: &str,
) -> Result<(Store, PathBuf)> {
    let (store_hint, id_part) = split_store_prefix(id_spec);
    if id_part.is_empty() {
        return Err(Error::new("ID may not be empty"));
    }
    let store = resolve_store_with_context(stores, user_config, cwd, store_hint.as_deref())?;
    let path = if parse_full_id(id_part).is_ok() {
        resolve_full_id(&store, id_part)?
    } else {
        // Bare short ID: try default project first to avoid ambiguity
        let mut found = None;
        if let Some(default_spec) = user_config.default_project.as_deref() {
            let project = split_store_prefix(default_spec).1;
            if !project.is_empty() {
                let full_id = format!("{project}-{id_part}");
                if let Ok(path) = resolve_full_id(&store, &full_id) {
                    found = Some(path);
                }
            }
        }
        match found {
            // A tombstone in the default project yields to a live rune.
            Some(path) if parse_doc(&path).is_ok_and(|d| d.deleted) => {
                find_short_id(&store, id_part).unwrap_or(path)
            }
            Some(path) => path,
            None => find_short_id(&store, id_part)?,
        }
    };
    Ok((store, path))
}

/// A full id's file, found without parsing a document (rn-6at): where the
/// cache last saw it, if a file of that id's name is still there, else from
/// the project's directory listings.
/// Resolve a rune, take its store's write lock, then resolve it again (a
/// move that landed while this waited is seen). Every read-modify-record of
/// a rune starts here, so its read and its write happen under one lock.
fn resolve_rune_locked(
    stores: &[Store],
    user_config: &UserConfig,
    cwd: &Path,
    id_spec: &str,
) -> Result<(Store, PathBuf, engine::WriteLock)> {
    let (store, _) = resolve_rune_id(stores, user_config, cwd, id_spec)?;
    let lock = engine_for(&store)?.lock_write()?;
    let (store, path) = resolve_rune_id(stores, user_config, cwd, id_spec)?;
    Ok((store, path, lock))
}

fn resolve_full_id(store: &Store, full_id: &str) -> Result<PathBuf> {
    if let Ok(Some(rel)) = cache::lookup_path(store, full_id) {
        if layout::path_matches(&rel, full_id) && store.path.join(&rel).is_file() {
            return Ok(store.path.join(rel));
        }
    }
    match layout::resolve_one(&store.path, full_id) {
        Ok(rel) => Ok(store.path.join(rel)),
        Err(err) => {
            // An old id the index saw renamed (rn-7up): follow it, and say so.
            // Current duplicate holders must remain ambiguous even if an old alias exists.
            if layout::resolve(&store.path, full_id)?.is_empty() {
                if let Ok(Some((new_id, rel))) = cache::renamed(store, full_id) {
                    if store.path.join(&rel).is_file() {
                        eprintln!("note: {full_id} is now {new_id}");
                        return Ok(store.path.join(rel));
                    }
                }
            }
            Err(err)
        }
    }
}

/// A bare short id's file, in any project: from the cache, else from every
/// project's listings.
fn find_short_id(store: &Store, short: &str) -> Result<PathBuf> {
    let mut matches: Vec<PathBuf> = Vec::new();
    if let Ok(Some(rows)) = cache::lookup_short(store, short) {
        for (id, rel) in rows {
            if layout::path_matches(&rel, &id) && store.path.join(&rel).is_file() {
                matches.push(rel);
            }
        }
    }
    if matches.is_empty() {
        for project in all_projects(store)? {
            matches.extend(layout::resolve(&store.path, &format!("{project}-{short}"))?);
        }
    }
    // A deleted rune's tombstone never makes a short id ambiguous; alone,
    // it still resolves (to show it, or to see that it was deleted).
    if matches.len() > 1 {
        let live: Vec<PathBuf> = matches
            .iter()
            .filter(|rel| !parse_doc(&store.path.join(rel)).is_ok_and(|d| d.deleted))
            .cloned()
            .collect();
        if !live.is_empty() {
            matches = live;
        }
    }
    match matches.len() {
        0 => Err(Error::new(format!(
            "No file found for id '{short}' (`runes list --all` or `runes search <text>` finds a rune; deleted ones need --with-deleted)"
        ))),
        1 => Ok(store.path.join(matches.remove(0))),
        _ => Err(Error::new(format!(
            "Multiple files matched id '{short}'. Narrow your query next time."
        ))),
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
enum ListKind {
    /// Milestones are directories with a control doc, so they list differently.
    Milestones,
    Rows(String),
}

impl ListKind {
    fn parse(value: &str) -> ListKind {
        match value.to_lowercase().as_str() {
            "milestone" | "milestones" => ListKind::Milestones,
            "issue" | "issues" | "task" | "tasks" => ListKind::Rows("task".to_string()),
            "bug" | "bugs" => ListKind::Rows("bug".to_string()),
            "doc" | "docs" => ListKind::Rows("doc".to_string()),
            "decision" | "decisions" => ListKind::Rows("decision".to_string()),
            other => ListKind::Rows(other.to_string()),
        }
    }
}

use runes_core::cache::{ArchivedMode, CacheFilter};

fn parse_relations(relations: &[String]) -> Result<Vec<(String, String)>> {
    let mut parsed = Vec::new();
    for rel in relations {
        if let Some((kind, id)) = rel.split_once(':') {
            if kind.is_empty() || id.is_empty() {
                return Err(Error::new(format!(
                    "Invalid relation '{rel}', expected kind:id"
                )));
            }
            parsed.push((kind.to_string(), id.to_string()));
        } else {
            return Err(Error::new(format!(
                "Invalid relation '{rel}', expected kind:id"
            )));
        }
    }
    Ok(parsed)
}

/// Whether any file holds `id`, by directory listings (exact, for ids the
/// caller chose).
fn id_exists(store: &Store, id: &str) -> Result<bool> {
    Ok(!layout::resolve(&store.path, id)?.is_empty())
}

/// A fresh short id for a new rune of `project` that will live in `dir`
/// (absolute). With a current cache, taken ids are the cache's (the index)
/// plus `dir`'s listing, which catches runes placed there since; without
/// one, every bucket's listing. Runes created on another replica and not
/// seen yet are the risk the id length bounds (rn-6at).
fn new_short_id(store: &Store, project: &str, dir: &Path) -> Result<String> {
    let in_dir: std::collections::HashSet<String> = fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().to_string();
            name.split_once("--").map(|(short, _)| short.to_string())
        })
        .collect();
    if let Some(count) = cache::project_count(store, project)? {
        return next_short_id(id_len(count), &mut |short| {
            if in_dir.contains(short) {
                return Ok(true);
            }
            Ok(cache::paths_of(store, &format!("{project}-{short}"))?
                .is_some_and(|paths| !paths.is_empty()))
        });
    }
    let all = layout::project_ids(&store.path, project)?;
    next_short_id(id_len(all.len()), &mut |short| {
        Ok(in_dir.contains(short) || all.contains(short))
    })
}

/// The directory a new rune of `project` goes in (absolute): its latest
/// bucket, or a new one (rn-ypb).
fn placement_dir(store: &Store, project: &str) -> Result<PathBuf> {
    // A project directory the exchange would refuse is never made.
    if !engine::store_paths::is_project(project) {
        return Err(Error::new(format!(
            "project name '{project}' must be 1 to 64 characters from a-z, 0-9 and _, starting with a letter or digit (docs/schema.md)"
        )));
    }
    let epoch_year = engine_for(store)?.store_id()?.epoch_year;
    let rel = layout::place(&store.path, project, epoch_year, layout::today_utc())?;
    Ok(store.path.join(rel))
}

/// An author string (`Name <email>` or a bare email) as the (name, email) a
/// commit signature needs, the name defaulting to the email.
fn parse_author_string(s: &str) -> (String, String) {
    let identity = Identity::parse(s);
    let email = identity.canonical();
    let name = identity.name.clone().unwrap_or_else(|| email.clone());
    (name, email)
}

/// Environment lookup, injected so agent detection stays unit-testable.
type EnvLookup<'a> = &'a dyn Fn(&str) -> Option<String>;

/// Read an env var, trimmed, treating blank values as unset.
fn system_env(key: &str) -> Option<String> {
    std::env::var(key).ok().and_then(|value| {
        let trimmed = value.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    })
}

/// Explicit, caller-chosen agent slug. Outranks every other signal.
const AGENT_OVERRIDE_VAR: &str = "RUNES_AGENT";

/// Generic conventions whose value names the agent. Lowest confidence: the
/// value is free-form and often version-stamped (Claude Code exports
/// `AI_AGENT=claude-code_2-1-218_agent`), so it is normalized to its first
/// `_`-separated token and only used when no canonical marker matched.
const AGENT_SLUG_VARS: &[&str] = &["AI_AGENT", "AGENT"];

/// Env markers implying a fixed agent slug: (var, required value, slug).
/// Only markers an agent sets for its own subprocesses — terminal/IDE hints
/// like TERM_PROGRAM describe the terminal, not the agent.
const AGENT_MARKER_VARS: &[(&str, Option<&str>, &str)] = &[
    ("CLAUDECODE", None, "claude"),
    ("GEMINI_CLI", None, "gemini"),
    ("CODEX_SANDBOX", None, "codex"),
    ("CODEX_THREAD_ID", None, "codex"),
    ("CURSOR_AGENT", None, "cursor"),
    ("CURSOR_EXTENSION_HOST_ROLE", Some("agent-exec"), "cursor"),
    ("AUGMENT_AGENT", None, "augment"),
    ("OPENCODE", None, "opencode"),
    ("OPENCODE_CLIENT", None, "opencode"),
    ("JUNIE_DATA", None, "junie"),
    ("JUNIE_SHIM_PATH", None, "junie"),
    ("CLINE_ACTIVE", None, "cline"),
];

/// Normalize an env value into an agent slug, or `None` if it can't be one.
/// The slug lands in the agent author entry and in `log` output, so it
/// must be lowercase and match `[a-z0-9][a-z0-9._-]*`; anything else (spaces,
/// `@`, quotes) is rejected rather than injected into an identity.
fn agent_slug(value: &str) -> Option<String> {
    let slug = value.trim().to_lowercase();
    let mut chars = slug.chars();
    if !chars.next()?.is_ascii_alphanumeric() {
        return None;
    }
    chars
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        .then_some(slug)
}

/// Detect the AI agent running this command, first match wins:
/// `RUNES_AGENT` > canonical markers > generic `AI_AGENT`/`AGENT`. Canonical
/// markers outrank the generic vars because their slug is exact, while a
/// generic value is whatever the agent chose to stamp there.
fn detect_agent(env: EnvLookup) -> Option<String> {
    if let Some(slug) = env(AGENT_OVERRIDE_VAR).as_deref().and_then(agent_slug) {
        return Some(slug);
    }
    for (var, required, slug) in AGENT_MARKER_VARS {
        let Some(value) = env(var) else { continue };
        let value = value.trim();
        if !value.is_empty() && required.is_none_or(|expected| value == expected) {
            return Some((*slug).to_string());
        }
    }
    AGENT_SLUG_VARS
        .iter()
        .filter_map(|var| env(var))
        .find_map(|value| agent_slug(value.split('_').next().unwrap_or_default()))
}

/// The email domain agents committed under before rn-a2j.
const LEGACY_AGENT_DOMAIN: &str = "@agents.localhost";

/// Injected so the git-config fallback stays unit-testable.
type IdentityLookup<'a> = &'a dyn Fn() -> Option<(String, String)>;

/// `git config` identity of the repo holding the nearest runes config, so a
/// project that already declares who you are needs no runes-specific setup.
/// With no such repo it reads from `dir`, which still finds `~/.gitconfig`.
fn git_identity(dir: &Path) -> Option<(String, String)> {
    let repo_dir = user_config::find_repo_root(dir).unwrap_or_else(|| dir.to_path_buf());
    let read = |key: &str| -> Option<String> {
        let output = Command::new("git")
            .arg("-C")
            .arg(&repo_dir)
            .arg("config")
            .arg("--get")
            .arg(key)
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let value = String::from_utf8(output.stdout).ok()?;
        let trimmed = value.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    };
    let email = read("user.email")?;
    let name = read("user.name").unwrap_or_else(|| email.clone());
    Some((name, email))
}

/// Resolve who a commit is by. The person: override flag > `RUNES_USER` >
/// runes config > `git config` in the repo that holds the runes config file.
/// Without an override or `RUNES_USER`, a detected agent acts for the person
/// found in config (rn-a2j).
fn resolve_commit_author(
    user_cfg: &UserConfig,
    author_override: Option<&str>,
) -> Result<CommitAuthor> {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let git = || git_identity(&cwd);
    resolve_commit_author_env(user_cfg, author_override, &system_env, &git)
}

fn resolve_commit_author_env(
    user_cfg: &UserConfig,
    author_override: Option<&str>,
    env: EnvLookup,
    git: IdentityLookup,
) -> Result<CommitAuthor> {
    let person = |(name, email): (String, String), agent| CommitAuthor { name, email, agent };
    // An explicit `<agent>@agents.localhost` (the identity agents were given
    // before rn-a2j) names the agent, not a person: it acts for the person
    // found in config.
    let mut named_agent = None;
    if let Some(explicit) = author_override
        .map(str::to_string)
        .or_else(|| env("RUNES_USER"))
    {
        let (name, email) = parse_author_string(&explicit);
        match email.strip_suffix(LEGACY_AGENT_DOMAIN).and_then(agent_slug) {
            Some(slug) => named_agent = Some(slug),
            None => return Ok(person((name, email), None)),
        }
    }
    let configured = user_cfg.identity_email.as_deref().map(|email| {
        let name = user_cfg.identity_name.as_deref().unwrap_or(email);
        (name.to_string(), email.to_string())
    });
    let agent = named_agent.or_else(|| {
        if user_cfg.attribution_detect() {
            detect_agent(env)
        } else {
            None
        }
    });
    match configured.or_else(git) {
        Some(human) => Ok(person(human, agent)),
        None => Err(Error::new(match agent {
            Some(agent) => format!(
                "No author configured: {agent} acts for a person, and none is set. Set user.email in runes config or git config, RUNES_USER env var, or use --author flag."
            ),
            None => "No author configured. Set user.email in runes config or git config, RUNES_USER env var, or use --author flag.".to_string(),
        })),
    }
}

/// Record `paths` (store-relative), one change per rune, under the store's
/// write lock. An empty list records every changed path in the store. Moves
/// made outside Runes are inferred in the named runes' directories first.
fn commit_store_changes(
    store: &Store,
    paths: &[PathBuf],
    message: &str,
    author: &CommitAuthor,
) -> Result<()> {
    commit_scope(store, paths, None, message, author, false).map(|_| ())
}

/// What [`commit_scope`] did besides recording.
#[derive(Default)]
struct Committed {
    /// Retained JSON field; collisions now require explicit reconciliation.
    reassigned: Vec<(String, String)>,
    /// Paths not recorded (only when screened, see [`screen`]).
    skipped: Vec<screen::Skipped>,
    /// How many changes were recorded (0: nothing to commit).
    recorded: usize,
}

/// Record `paths` (or what changed `under` a directory), one change per
/// rune. With `screened` (a person's `runes commit`), only valid rune files
/// and store files are recorded, never a file deletion ([`screen`]).
fn commit_scope(
    store: &Store,
    paths: &[PathBuf],
    under: Option<&Path>,
    message: &str,
    commit_author: &CommitAuthor,
    screened: bool,
) -> Result<Committed> {
    let engine = engine_for(store)?;
    let lock = engine.lock_write()?;
    record_identity(store, &commit_author.person())?;
    let project_wide = paths.is_empty();
    let mut paths: Vec<PathBuf> = if paths.is_empty() {
        engine
            .changed_paths()?
            .into_iter()
            .filter(|p| under.is_none_or(|dir| p.starts_with(dir)))
            .collect()
    } else {
        paths.to_vec()
    };
    let mailmap_path = PathBuf::from(MAILMAP_FILE);
    paths.retain(|p| p != &mailmap_path);
    // A shell `mv` shows as a missing tracked file plus an untracked one;
    // a tracked rune still on disk is neither, and its directory (possibly
    // the whole project) is not scanned.
    let mut dirs: Vec<PathBuf> = paths
        .iter()
        .filter(|p| {
            let on_disk = store.path.join(p).exists();
            let tracked = engine.is_tracked(p).unwrap_or(false);
            on_disk != tracked
        })
        .filter_map(|p| p.parent().map(Path::to_path_buf))
        .filter(|d| !d.as_os_str().is_empty())
        .collect();
    dirs.sort();
    dirs.dedup();
    let id_of = |text: &str| {
        parse_doc_text(text, Path::new("inferred.md"))
            .ok()
            .map(|doc| doc.id)
    };
    let mut skipped = Vec::new();
    for mv in engine.infer_moves(&lock, &dirs, &id_of)? {
        if !paths.contains(&mv.to) {
            paths.push(mv.to);
        }
        paths.retain(|p| p != &mv.from);
    }
    for path in &paths {
        check_draft_id_available(store, &engine, path)?;
    }
    if screened {
        let (keep, skip) = screen::screen(&engine, std::mem::take(&mut paths), project_wide)?;
        paths = keep;
        skipped = skip;
        screen::note(&skipped);
    }
    let (change_authors, claim) = authors::change_authors(store, &engine, &lock, commit_author)?;
    let meta = || ChangeMeta {
        message: message.to_string(),
        authors: change_authors.clone(),
        batch: None,
        timestamp: None,
    };
    let batch = (paths.len() > 1).then(|| format!("{:x}", now_epoch_nanos()));
    // One change per rune; the mailmap rides with the first so a rename never
    // lands without it.
    let mut groups: Vec<(Vec<PathBuf>, ChangeMeta)> = paths
        .iter()
        .map(|p| {
            let mut meta = meta();
            meta.batch = batch.clone();
            (vec![p.clone()], meta)
        })
        .collect();
    if mailmap_to_record(store, &engine, &lock)? {
        match groups.first_mut() {
            Some(group) => group.0.push(mailmap_path),
            None => groups.push((vec![mailmap_path], meta())),
        }
    }
    // Project and bucket directories come from fixed-content changes, made
    // before any rune inside them is recorded (rn-ypb).
    let mut dirs: Vec<&Path> = paths.iter().filter_map(|p| p.parent()).collect();
    dirs.sort();
    dirs.dedup();
    for dir in dirs {
        layout::prepare_dir(&engine, &lock, dir)?;
    }
    // A file this command wrote that holds something else now was written
    // meanwhile by another process (an editor takes no lock): it is not
    // recorded, so nothing is recorded under the wrong author (review H2).
    runes_core::engine::pause_point("commit-before-record");
    let raced: Vec<PathBuf> = paths
        .iter()
        .filter(|p| runes_core::changed_since_written(&store.path.join(p)))
        .cloned()
        .collect();
    groups.retain(|(ps, _)| !ps.iter().any(|p| raced.contains(p)));
    // A key's claim is recorded only along with a change that uses it.
    if !groups.is_empty() {
        groups.splice(0..0, claim);
    }
    let recorded = engine.record_each(&lock, &groups)?;
    drop(lock);
    #[cfg(debug_assertions)]
    if std::env::var_os("RUNES_TEST_GUARD").is_some() {
        runes_core::engine::pause_point("commit-before-refresh");
    }
    let when = (recorded.iter().any(Option::is_some)).then(now_epoch_secs);
    let mut refreshed = paths.clone();
    refreshed.extend(
        skipped
            .iter()
            .filter(|s| s.restored)
            .map(|s| s.path.clone()),
    );
    cache::refresh(store, &refreshed, when)?;
    if !raced.is_empty() {
        let list: Vec<String> = raced.iter().map(|p| p.display().to_string()).collect();
        return Err(Error::new(format!(
            "{} changed on disk while this command saved it (another program wrote it); this command's edit was not recorded there, and the file keeps the other writer's text as a draft. Run the command again.",
            list.join(", ")
        )));
    }
    Ok(Committed {
        reassigned: Vec::new(),
        skipped,
        recorded: recorded.iter().filter(|r| r.is_some()).count(),
    })
}

/// `runes commit <id>` for a recorded rune whose file was removed by hand:
/// the deletion is not recorded, the file is written back ([`screen`]), and
/// the error says so.
fn removed_by_hand(
    stores: &[Store],
    user_config: &UserConfig,
    cwd: &Path,
    id_spec: &str,
) -> Result<Option<Error>> {
    let (store_hint, id_part) = split_store_prefix(id_spec);
    let store = resolve_store_with_context(stores, user_config, cwd, store_hint.as_deref())?;
    let id = if parse_full_id(id_part).is_ok() {
        id_part.to_string()
    } else {
        match user_config.default_project.as_deref() {
            Some(spec) => format!("{}-{id_part}", split_store_prefix(spec).1),
            None => return Ok(None),
        }
    };
    let engine = engine_for(&store)?;
    let gone: Vec<PathBuf> = cache::paths_of(&store, &id)?
        .unwrap_or_default()
        .into_iter()
        .filter(|p| !store.path.join(p).exists() && engine.is_tracked(p).unwrap_or(false))
        .collect();
    if gone.is_empty() {
        return Ok(None);
    }
    let lock = engine.lock_write()?;
    let (_, skipped) = screen::screen(&engine, gone.clone(), false)?;
    drop(lock);
    cache::refresh(&store, &gone, None)?;
    Ok(Some(Error::new(format!(
        "Not recorded: {}",
        skipped
            .iter()
            .map(|s| format!("{}: {}", s.path.display(), s.reason))
            .collect::<Vec<_>>()
            .join("; ")
    ))))
}

/// Refuse a taken draft id: existing references may mean either rune,
/// so changing only the draft's identity would silently retarget them.
fn check_draft_id_available(store: &Store, engine: &Engine, rel: &Path) -> Result<()> {
    let full = store.path.join(rel);
    if !full.is_file() || engine.is_tracked(rel)? {
        return Ok(());
    }
    let Some(id) = layout::path_id(rel) else {
        return Ok(());
    };
    // Every file holding the id: the index, caught up with the channel
    // first, holds every recorded rune; without an index, the project's
    // bucket listings (rn-6at). Plus the draft's own bucket, for a rune
    // placed there and not indexed yet.
    let parent = rel.parent().unwrap_or(Path::new(""));
    let prefix = format!("{}--", parse_full_id(&id)?.short);
    let mut candidates = match cache::paths_of(store, &id)? {
        Some(paths) => paths,
        None => layout::resolve(&store.path, &id)?,
    };
    for entry in fs::read_dir(store.path.join(parent))?.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with(&prefix) {
            candidates.push(parent.join(name));
        }
    }
    candidates.sort();
    candidates.dedup();
    let mut taken = Vec::new();
    for other in candidates {
        if other != rel && layout::path_matches(&other, &id) && engine.is_tracked(&other)? {
            taken.push(other.display().to_string());
        }
    }
    if taken.is_empty() {
        return Ok(());
    }
    let mut referring: Vec<_> = cache::referrers(store, &id)?
        .into_iter()
        .map(|r| format!("{} ({})", r.id, r.kind))
        .collect();
    referring.sort();
    referring.dedup();
    let references = if referring.is_empty() {
        String::new()
    } else {
        format!(" Indexed references: {}.", referring.join(", "))
    };
    let parsed = parse_full_id(&id)?;
    Err(Error::new(format!(
        "Draft {id} at {} shares its ID with recorded rune(s): {}.{references} References may mean either rune. \
         Give the draft a fresh root ID and matching filename (use `runes new --project {}:{} <title> --no-commit` \
         to allocate an ID), then review references to {id} before committing. Keep both versions until reconciled.",
        rel.display(), taken.join(", "), store.name, parsed.project
    )))
}

/// Whether `.mailmap` has an edit to record with the next change. Its
/// first version comes from a fixed-content change, identical on every
/// replica, so first writes on two machines conflict visibly (rn-esd review
/// finding 8); that change is made here when the file is not tracked yet.
fn mailmap_to_record(store: &Store, engine: &Engine, lock: &engine::WriteLock) -> Result<bool> {
    let mailmap_path = PathBuf::from(MAILMAP_FILE);
    if !Mailmap::path(&store.path).exists() {
        return Ok(false);
    }
    if !engine.is_tracked(&mailmap_path)? {
        let epoch_year = engine.store_id()?.epoch_year;
        if let Some((message, secs)) =
            engine::store_paths::bookkeeping_entry(MAILMAP_FILE, epoch_year)
        {
            engine.ensure_file(lock, &mailmap_path, &message, secs)?;
        }
    }
    Ok(engine.is_modified(&mailmap_path).unwrap_or(true))
}

fn now_epoch_secs() -> i64 {
    if let Some(secs) = engine::test_env_now() {
        return secs;
    }
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn now_epoch_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

/// Record a name↔email pairing in the store's `.mailmap`, so later commands can
/// render an email-only value as a person. A value with no real name is a no-op.
fn record_identity(store: &Store, identity: &Identity) -> Result<()> {
    let mut mailmap = Mailmap::load(&store.path);
    if mailmap.upsert(identity) {
        mailmap.save(&store.path)?;
    }
    Ok(())
}

/// Canonical on-disk form of a user value: `Name <email>` splits, recording the
/// name and storing the email. Bare emails and handles pass through.
fn canonical_user_value(store: &Store, raw: &str) -> Result<String> {
    let identity = Identity::parse(raw);
    record_identity(store, &identity)?;
    let canonical = identity.canonical();
    Ok(if canonical.is_empty() {
        raw.trim().to_string()
    } else {
        canonical
    })
}

fn user_display(user_cfg: &UserConfig, store: &Store) -> Result<UserDisplay> {
    Ok(UserDisplay::new(
        Mailmap::load(&store.path),
        user_cfg.user_format()?,
    ))
}

/// Build a compact change description from an old and new RuneDoc.
/// Returns snippets like "in-progress", "assign to alice", "description", "comments", etc.
fn edit_change_snippets(old: &RuneDoc, new: &RuneDoc) -> Vec<String> {
    let mut snippets = Vec::new();
    // Status change (highest priority)
    if old.status != new.status {
        snippets.push(new.status.clone());
    }
    // A new title rewrites the body's heading too; that is not a body edit.
    let retitled;
    let old = if old.title != new.title {
        snippets.push("title".to_string());
        retitled = RuneDoc {
            body: replace_title(&old.body, &new.title),
            ..old.clone()
        };
        &retitled
    } else {
        old
    };
    // Assignee change
    if old.assignee != new.assignee {
        match &new.assignee {
            Some(a) => snippets.push(format!("assign to {a}")),
            None => snippets.push("unassign".to_string()),
        }
    }
    // Label changes
    let added_labels: Vec<_> = new
        .labels
        .iter()
        .filter(|l| !old.labels.contains(l))
        .collect();
    let removed_labels: Vec<_> = old
        .labels
        .iter()
        .filter(|l| !new.labels.contains(l))
        .collect();
    if !added_labels.is_empty() || !removed_labels.is_empty() {
        snippets.push("labels".to_string());
    }
    // Milestone change
    if old.milestone != new.milestone {
        snippets.push("milestone".to_string());
    }
    // Relation changes
    if old.relations != new.relations {
        snippets.push("relations".to_string());
    }
    // Dep changes
    if old.deps != new.deps {
        snippets.push("deps".to_string());
    }
    // Body/section changes — detect which sections changed
    let old_sections = body_section_names(&old.body);
    let new_sections = body_section_names(&new.body);
    // Check for changed section content
    for section in &new_sections {
        let old_content = extract_section_content(&old.body, section);
        let new_content = extract_section_content(&new.body, section);
        if old_content != new_content {
            snippets.push(section.to_lowercase());
        }
    }
    // Check for new sections
    for section in &new_sections {
        if !old_sections.contains(section) && !snippets.iter().any(|s| s == &section.to_lowercase())
        {
            snippets.push(section.to_lowercase());
        }
    }
    // If body changed but no section-level diff caught it, say "description"
    if old.body != new.body
        && snippets.iter().all(|s| {
            ![
                "description",
                "design",
                "comments",
                "notes",
                "acceptance criteria",
            ]
            .contains(&s.as_str())
        })
    {
        // Check if the non-section body content changed
        let old_main = extract_section_content(&old.body, "");
        let new_main = extract_section_content(&new.body, "");
        if old_main != new_main {
            snippets.push("description".to_string());
        }
    }
    // Extra frontmatter
    if old.frontmatter_extra != new.frontmatter_extra {
        snippets.push("meta".to_string());
    }
    snippets
}

/// Extract `## Section` names from a body.
fn body_section_names(body: &str) -> Vec<String> {
    body.lines()
        .filter_map(|line| line.strip_prefix("## ").map(|rest| rest.trim().to_string()))
        .collect()
}

/// Extract content of a named section (or main body if name is empty).
fn extract_section_content(body: &str, section_name: &str) -> String {
    let mut collecting = section_name.is_empty();
    let mut content = String::new();
    for line in body.lines() {
        if let Some(heading) = line.strip_prefix("## ") {
            if section_name.is_empty() {
                // Stop at first ## heading for main body
                break;
            }
            if heading.trim() == section_name {
                collecting = true;
                continue;
            } else if collecting {
                break;
            }
        }
        if collecting {
            content.push_str(line);
            content.push('\n');
        }
    }
    content
}

/// Build a commit message with verb, id, and optional change snippets, capped at ~100 chars.
fn build_commit_message(verb: &str, id: &str, snippets: &[String]) -> String {
    let prefix = format!("{verb} {id}");
    if snippets.is_empty() {
        return prefix;
    }
    let joined = snippets.join(", ");
    let full = format!("{prefix}: {joined}");
    if full.len() <= 100 {
        return full;
    }
    // Truncate by including snippets until we'd exceed the limit
    let mut msg = prefix.clone();
    msg.push_str(": ");
    let budget = 100 - msg.len();
    let mut remaining = budget;
    let mut included = 0;
    for (i, snippet) in snippets.iter().enumerate() {
        let sep_len = if i > 0 { 2 } else { 0 }; // ", "
        let needed = sep_len + snippet.len();
        if needed > remaining {
            break;
        }
        if i > 0 {
            msg.push_str(", ");
        }
        msg.push_str(snippet);
        remaining -= needed;
        included += 1;
    }
    if included == 0 {
        // First snippet itself is too long, truncate it
        let mut truncated = snippets[0].clone();
        truncated.truncate(budget.saturating_sub(3));
        msg.push_str(&truncated);
        msg.push_str("...");
    }
    msg
}

fn reconcile_filename(store: &Store, path: &Path, full_id: &str) -> Result<PathBuf> {
    let doc = parse_doc(path)?;
    let parsed = parse_full_id(full_id)?;
    let expected_name = layout::rune_file_name(&parsed.short, &doc.title);
    let current_name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
    if current_name == layout::MILESTONE_FILE || current_name == expected_name {
        return Ok(path.to_path_buf());
    }
    let new_path = path
        .parent()
        .ok_or_else(|| Error::new("Invalid issue path"))?
        .join(&expected_name);
    move_in_store(store, path, &new_path)?;
    Ok(new_path)
}

fn maybe_commit(
    store: &Store,
    no_commit: bool,
    user_message: Option<&str>,
    default_message: &str,
    user_cfg: &UserConfig,
    rune_paths: &[PathBuf],
) -> Result<bool> {
    if no_commit && user_message.is_none() {
        // list/search read the cache, not the store files, so it tracks drafts too.
        cache::refresh(store, &store_relative(store, rune_paths), None)?;
        eprintln!(
            "hint: uncommitted changes pending. Will be included in next commit or `runes commit`."
        );
        return Ok(false);
    }
    let msg = user_message.unwrap_or(default_message);
    let author = resolve_commit_author(user_cfg, None)?;
    commit_store_changes(store, &store_relative(store, rune_paths), msg, &author)?;
    Ok(true)
}

/// `--json` result of a command that wrote the rune at `path` (absolute).
fn print_written(
    store: &Store,
    path: &Path,
    committed: bool,
    saved: Option<&runes_core::merge::Saved>,
) -> Result<()> {
    let rel = path.strip_prefix(&store.path).unwrap_or(path);
    output::written(
        store,
        rel,
        committed,
        serde_json::json!({ "merge": saving::json(saved) }),
    )
}

/// `path` (absolute) relative to the store.
fn store_rel(store: &Store, path: &Path) -> PathBuf {
    path.strip_prefix(&store.path).unwrap_or(path).to_path_buf()
}

fn store_relative(store: &Store, paths: &[PathBuf]) -> Vec<PathBuf> {
    paths
        .iter()
        .map(|p| p.strip_prefix(&store.path).unwrap_or(p).to_path_buf())
        .collect()
}

/// Accept legacy status names on any input path, then validate.
fn normalize_status(doc: &mut RuneDoc, states: &StateConfig) -> Result<()> {
    doc.status = state::normalize(&doc.status);
    states.validate(&doc.kind, &doc.status)
}

/// Whether the file on disk differs from its recorded text. Unreadable
/// counts as unchanged: a hint is not worth an error.
fn has_drifted(store: &Store, rel_path: &Path) -> bool {
    let Ok(engine) = engine_for(store) else {
        return false;
    };
    match engine.recorded_text(rel_path) {
        Ok(Some(recorded)) => {
            fs::read_to_string(store.path.join(rel_path)).is_ok_and(|current| current != recorded)
        }
        _ => false,
    }
}

/// Nudge only about runes that are already in history but have drifted on disk.
/// A never-committed draft is what `runes new` leaves behind by design, so
/// warning about one would nag on every single list.
fn warn_modified(modified: &[&str]) {
    let Some(first) = modified.first() else {
        return;
    };
    if modified.len() == 1 {
        eprintln!(
            "hint: {first} has edits not yet in history. Record them with `runes commit {first}`."
        );
    } else {
        eprintln!(
            "hint: {} runes have edits not yet in history, e.g. `runes commit {first}`.",
            modified.len()
        );
    }
}

/// Nudge about runes that reached history and have edits not recorded
/// yet; a draft is what `runes new` leaves by design, so it is not one.
fn warn_if_modified(rows: &[cache::CacheRow]) {
    let modified: Vec<&str> = rows
        .iter()
        .filter(|row| row.modified)
        .map(|row| row.id.as_str())
        .collect();
    warn_modified(&modified);
}

/// Nudge about drafts written outside a bucket (the layout before buckets,
/// where the jj-era binary writes): a commit never records them.
fn warn_outside_bucket(store: &Store, rows: &[cache::CacheRow]) {
    let outside: Vec<&str> = rows
        .iter()
        .filter(|row| row.draft)
        .filter(|row| {
            let rel = Path::new(&row.path)
                .strip_prefix(&store.path)
                .unwrap_or(Path::new(&row.path));
            screen::is_outside_bucket(store, rel)
        })
        .map(|row| row.id.as_str())
        .collect();
    if let Some(first) = outside.first() {
        eprintln!(
            "hint: {} draft(s) sit outside a bucket (e.g. {first}), where the previous, jj-era runes binary writes; `runes commit` will not record them. See `runes store doctor {}`.",
            outside.len(),
            store.name
        );
    }
}

fn stdin_is_tty() -> bool {
    atty::is(Stream::Stdin)
}

fn editor_available() -> bool {
    atty::is(Stream::Stdout) && stdin_is_tty()
}

fn open_editor(path: &Path) -> Result<()> {
    let editor = std::env::var("VISUAL")
        .or_else(|_| std::env::var("EDITOR"))
        .unwrap_or_else(|_| "vi".to_string());
    let status = Command::new(editor)
        .arg(path)
        .status()
        .map_err(|e| Error::new(format!("Editor launch failed: {e}")))?;
    if !status.success() {
        return Err(Error::new(format!("Editor exited with status: {status}")));
    }
    Ok(())
}

fn read_from_stdin() -> Result<String> {
    let mut buffer = String::new();
    io::stdin()
        .read_to_string(&mut buffer)
        .map_err(|e| Error::new(e.to_string()))?;
    Ok(buffer)
}

/// Fields `runes show` injects for display; they are never stored, so full-doc
/// input must not carry them back in.
const DERIVED_FRONTMATTER_FIELDS: [&str; 5] = [
    "created_by",
    "created_at",
    "updated_by",
    "updated_at",
    "pending_changes",
];

/// Read `--file` input, where `-` means stdin.
fn read_file_input(path: &Path) -> Result<String> {
    if path == Path::new("-") {
        read_from_stdin()
    } else {
        Ok(fs::read_to_string(path)?)
    }
}

/// Label for `--file` input in error messages.
fn input_source(path: &Path) -> &Path {
    if path == Path::new("-") {
        Path::new("<stdin>")
    } else {
        path
    }
}

/// Parse `--file` input that carries a leading frontmatter fence as a full doc.
fn parse_input_doc(contents: &str, path: &Path) -> Result<RuneDoc> {
    let mut doc = parse_doc_text(contents, input_source(path))?;
    doc.frontmatter_extra.retain(|line| {
        let field = line.split_whitespace().next().unwrap_or("");
        !DERIVED_FRONTMATTER_FIELDS.contains(&field)
    });
    doc.body = strip_show_injections(&doc.body);
    Ok(doc)
}

/// `runes show` decorates the body as well as the frontmatter: annotation lines under
/// headings, attributions above comments, and a trailing block of resolved deps and
/// milestone counts. Full-doc input is usually a copy of that output, so the
/// decorations are stripped back out before they get stored and re-accumulate on the
/// next round-trip. Matching is by exact shape and position, so body text that merely
/// resembles a decoration survives.
fn strip_show_injections(body: &str) -> String {
    let mut lines: Vec<&str> = body.lines().collect();
    truncate_show_trailers(&mut lines);

    let mut kept: Vec<&str> = Vec::with_capacity(lines.len());
    let mut in_code_fence = false;
    let mut in_comments = false;
    let mut after_heading = false;
    let mut at_comment_start = false;
    for (idx, line) in lines.iter().enumerate() {
        let is_fence = line.trim_start().starts_with("```") || line.trim_start().starts_with("~~~");
        if !in_code_fence && !is_fence {
            if after_heading && is_heading_annotation(line) {
                after_heading = false;
                continue;
            }
            // The blank line below an attribution is `show`'s too, but the stored
            // comment already starts with one, so only the attribution goes.
            if at_comment_start
                && is_comment_attribution(line)
                && lines
                    .get(idx + 1)
                    .is_some_and(|next| next.trim().is_empty())
            {
                at_comment_start = false;
                continue;
            }
            // `show` trims the blank line each comment ends with; put it back so the
            // section matches the shape `runes comment` writes.
            if in_comments
                && line.trim() == "---"
                && kept.last().is_some_and(|prev| !prev.trim().is_empty())
            {
                kept.push("");
            }
        }
        kept.push(line);
        if is_fence {
            in_code_fence = !in_code_fence;
        }
        (after_heading, at_comment_start) = if in_code_fence || is_fence {
            (false, false)
        } else if let Some(heading) = line.strip_prefix('#') {
            in_comments = heading.trim_start_matches('#').trim() == "Comments";
            (true, in_comments)
        } else {
            // Comments are separated by a `---` rule, so each one starts a new block
            (false, in_comments && line.trim() == "---")
        };
    }

    let mut out = kept.join("\n");
    if body.ends_with('\n') && !out.is_empty() {
        out.push('\n');
    }
    out
}

/// Drop the resolved-deps and milestone-progress blocks `show` appends after the body.
/// Only a trailing run of them is removed, so a body that ends in similar-looking text
/// is left alone.
fn truncate_show_trailers(lines: &mut Vec<&str>) {
    loop {
        let Some(end) = lines.iter().rposition(|line| !line.trim().is_empty()) else {
            return;
        };
        let end = end + 1;
        let start = if is_milestone_counts_line(lines[end - 1])
            || lines[end - 1].starts_with("path: /")
        {
            end - 1
        } else {
            // A `deps:`/`children:` header followed by nothing but its entries
            let mut idx = end;
            while idx > 0 && is_dep_list_entry(lines[idx - 1]) {
                idx -= 1;
            }
            let header = lines.get(idx.wrapping_sub(1)).copied().unwrap_or("");
            if idx == end
                || idx == 0
                || !(matches!(header, "deps:" | "children:") || links::is_incoming_header(header))
            {
                return;
            }
            idx - 1
        };
        lines.truncate(start);
    }
}

/// `Jul 24 at 3:40pm` — the timestamp shape `show` renders (`%b %-d at %-I:%M%P`).
fn is_show_timestamp(tokens: &[&str]) -> bool {
    let [month, day, "at", time] = tokens else {
        return false;
    };
    let digits =
        |s: &str, max: usize| (1..=max).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit());
    let clock = time
        .strip_suffix("am")
        .or_else(|| time.strip_suffix("pm"))
        .and_then(|clock| clock.split_once(':'));
    month.len() == 3
        && month.bytes().all(|b| b.is_ascii_alphabetic())
        && digits(day, 2)
        && clock.is_some_and(|(hour, min)| digits(hour, 2) && min.len() == 2 && digits(min, 2))
}

/// `Edited by <who> on <ts>`, `Edited on <ts>`, or the uncommitted marker — what `show`
/// prints directly under an edited heading.
fn is_heading_annotation(line: &str) -> bool {
    if line == "pending uncommitted changes" {
        return true;
    }
    let tokens: Vec<&str> = line.split_whitespace().collect();
    if tokens.len() < 6 || !is_show_timestamp(&tokens[tokens.len() - 4..]) {
        return false;
    }
    matches!(
        &tokens[..tokens.len() - 4],
        ["Edited", "on"] | ["Edited", "by", .., "on"]
    )
}

/// `On <ts> by <author>`, `On <ts>`, or the uncommitted marker — what `show` prints
/// above each comment.
fn is_comment_attribution(line: &str) -> bool {
    if line == "<not committed>" {
        return true;
    }
    let tokens: Vec<&str> = line.split_whitespace().collect();
    if tokens.len() < 5 || tokens[0] != "On" || !is_show_timestamp(&tokens[1..5]) {
        return false;
    }
    tokens.len() == 5 || (tokens.len() > 6 && tokens[5] == "by")
}

/// `  proj-abc (todo)` — one entry of a `deps:` or `children:` list.
fn is_dep_list_entry(line: &str) -> bool {
    let Some((id, status)) = line
        .strip_prefix("  ")
        .and_then(|rest| rest.split_once(" ("))
        .and_then(|(id, status)| Some((id, status.strip_suffix(')')?)))
    else {
        return false;
    };
    !id.is_empty()
        && !status.is_empty()
        && [id, status]
            .iter()
            .all(|s| !s.contains(|c: char| c.is_whitespace() || c == '(' || c == ')'))
}

/// `child_total=3 child_done=1 child_in_progress=1 child_todo=1 complete_pct=33.3`
fn is_milestone_counts_line(line: &str) -> bool {
    const FIELDS: [&str; 5] = [
        "child_total=",
        "child_done=",
        "child_in_progress=",
        "child_todo=",
        "complete_pct=",
    ];
    let tokens: Vec<&str> = line.split_whitespace().collect();
    tokens.len() == FIELDS.len()
        && tokens
            .iter()
            .zip(FIELDS)
            .all(|(token, field)| token.strip_prefix(field).is_some_and(|v| !v.is_empty()))
}

fn extend_unique<T: PartialEq>(dst: &mut Vec<T>, items: impl IntoIterator<Item = T>) {
    for item in items {
        if !dst.contains(&item) {
            dst.push(item);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn create_rune(
    store: &Store,
    project: &str,
    kind: &str,
    title: &str,
    body_template: &str,
    status: &str,
    parent: Option<&str>,
    milestone: Option<&str>,
    labels: &[String],
    relations: &[(String, String)],
    deps: &[String],
    assignee: Option<&str>,
    short_override: Option<&str>,
) -> Result<(String, PathBuf)> {
    let dir = match parent {
        Some(parent_id) => find_container_dir(store, parent_id)?,
        None => placement_dir(store, project)?,
    };
    ensure_dir(&dir)?;
    let short = custom_or_new_short_id(store, project, &dir, short_override)?;
    let full_id = format!("{project}-{short}");
    let path = dir.join(layout::rune_file_name(&short, title));
    let mut doc = new_rune_doc(&full_id, kind, title, body_template, milestone);
    doc.status = status.to_string();
    doc.labels = labels.to_vec();
    doc.relations = relations.to_vec();
    doc.deps = deps.to_vec();
    if let Some(assignee_value) = assignee {
        doc.assignee = Some(assignee_value.to_string());
    }
    write_atomic(&path, render_doc(&doc))?;
    Ok((full_id, path))
}

fn create_milestone(
    store: &Store,
    project: &str,
    title: &str,
    status: &str,
    labels: &[String],
    short_override: Option<&str>,
) -> Result<(String, PathBuf)> {
    let dir = placement_dir(store, project)?;
    ensure_dir(&dir)?;
    // Milestones share the rune allocator (rn-6at).
    let short = custom_or_new_short_id(store, project, &dir, short_override)?;
    let full_id = format!("{project}-{short}");
    let container_dir = dir.join(layout::container_name(&short, title));
    ensure_dir(&container_dir)?;
    let path = container_dir.join(layout::MILESTONE_FILE);
    let body_template = load_kind_template(&store.path, Some(project), "milestone");
    let mut doc = new_milestone_doc(&full_id, title, &body_template);
    doc.status = status.to_string();
    if !labels.is_empty() {
        doc.labels = labels.to_vec();
    }
    write_atomic(&path, render_doc(&doc))?;
    Ok((full_id, path))
}

/// The caller's short id, checked for form and uniqueness, else a new one.
fn custom_or_new_short_id(
    store: &Store,
    project: &str,
    dir: &Path,
    short_override: Option<&str>,
) -> Result<String> {
    let Some(short) = short_override else {
        return new_short_id(store, project, dir);
    };
    // What a store may hold (engine::store_paths): a short id of 1 to 32
    // characters from a-z and 0-9, so the rune can be pulled and cloned.
    if short.is_empty()
        || short.len() > 32
        || !short
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    {
        return Err(Error::new(format!(
            "custom short id '{short}' must be 1 to 32 characters from a-z and 0-9"
        )));
    }
    let full_id = format!("{project}-{short}");
    if id_exists(store, &full_id)? {
        return Err(Error::new(format!("ID '{full_id}' already exists")));
    }
    Ok(short.to_string())
}

/// A bare `new` splits by audience: an agent gets a draft to write in place and
/// commit itself, while a human has no such flow, so their rune is recorded.
fn should_commit_new(commit: bool, no_commit: bool, has_content: bool, env: EnvLookup) -> bool {
    if no_commit {
        return false;
    }
    commit || has_content || detect_agent(env).is_none()
}

fn run_new(args: NewArgs) -> Result<()> {
    let NewArgs {
        title,
        project: project_arg,
        store: store_hint,
        command_kind,
        status: status_flag,
        assignee,
        parent,
        mut milestone,
        id_override,
        labels,
        relations,
        mut deps,
        file,
        edit,
        commit,
        no_commit,
        message,
    } = args;
    let relation_inputs = relations;
    let relations_for_check = &relation_inputs;
    checks::title(&title)?;
    for (flag, value) in [
        ("--status", &status_flag),
        ("--assignee", &assignee),
        ("--parent", &parent),
        ("--milestone", &milestone),
        ("--id", &id_override),
    ] {
        if let Some(v) = value {
            checks::field_value(flag, v)?;
        }
    }
    for (flag, values) in [
        ("--label", &labels),
        ("--relation", relations_for_check),
        ("--dep", &deps),
    ] {
        for v in values {
            checks::field_value(flag, v)?;
        }
    }
    let (cfg, user_cfg, cwd) = load_context()?;
    if file.is_some() && edit {
        return Err(Error::new("Cannot use both --file and --edit"));
    }
    // A full-doc --file seeds metadata: explicit flags win, and the id stays ours
    let file_input = file.as_deref().map(read_file_input).transpose()?;
    let incoming = match (&file_input, file.as_deref()) {
        (Some(contents), Some(path)) if has_frontmatter(contents) => {
            Some(parse_input_doc(contents, path)?)
        }
        _ => None,
    };
    let creation_defaults = user_cfg.creation_defaults();
    let kind_value = command_kind
        .clone()
        .or_else(|| incoming.as_ref().map(|doc| doc.kind.clone()))
        .or_else(|| creation_defaults.kind.clone())
        .unwrap_or_else(|| "issue".to_string());
    let is_milestone = kind_value.eq_ignore_ascii_case("milestone");
    // Normalize "issue" to "task" for the kind field
    let kind = if is_milestone {
        "milestone".to_string()
    } else if kind_value == "issue" {
        "task".to_string()
    } else {
        kind_value.clone()
    };
    let status = state::normalize(
        &status_flag
            .clone()
            .or_else(|| incoming.as_ref().map(|doc| doc.status.clone()))
            .or_else(|| creation_defaults.status.clone())
            .unwrap_or_else(|| state::TODO.to_string()),
    );
    let mut combined_labels = creation_defaults.labels.clone();
    combined_labels.extend(labels);
    let assignee_value = assignee
        .as_deref()
        .map(|s| s.to_string())
        .or_else(|| incoming.as_ref().and_then(|doc| doc.assignee.clone()))
        .or_else(|| creation_defaults.assignee.clone());
    let resolved_assignee = assignee_value
        .as_deref()
        .and_then(|value| user_cfg.resolve_user_alias(value));
    let (store, project_name) = resolve_project_for_new(
        &cfg,
        &user_cfg,
        &cwd,
        store_hint.as_deref(),
        project_arg.as_ref(),
    )?;
    // `new` is how a project starts, so an unknown one is not refused; a
    // typo would start one silently, so say so (e2e L4).
    if !store.path.join(&project_name).is_dir() {
        let known = checks::project_names(&store);
        eprintln!(
            "note: '{project_name}' is a new project in store '{}'{}",
            store.name,
            if known.is_empty() {
                String::new()
            } else {
                format!(" (existing: {})", known.join(", "))
            }
        );
    }
    let resolved_assignee = resolved_assignee
        .map(|value| canonical_user_value(&store, &value))
        .transpose()?;
    let mut relations = parse_relations(&relation_inputs)?;
    if let Some(doc) = &incoming {
        extend_unique(&mut combined_labels, doc.labels.iter().cloned());
        extend_unique(&mut deps, doc.deps.iter().cloned());
        extend_unique(&mut relations, doc.relations.iter().cloned());
        milestone = milestone.or_else(|| doc.milestone.clone());
    }

    // Load schema and validate kind/status
    let schema = load_schema(&store.path, Some(&project_name))?;
    let states = user_cfg.state_config()?;
    schema.validate_kind(&kind)?;
    states.validate(&kind, &status)?;
    if let Some(doc) = &incoming {
        schema.validate_custom_fields(&kind, &doc.frontmatter_extra)?;
    }
    // References resolve in this store, any project (rn-eg2).
    let mut planned = RuneDoc {
        relations,
        deps: deps.clone(),
        milestone: milestone.clone(),
        ..RuneDoc::default()
    };
    links::normalize_refs(&store, &mut planned);
    links::check_added(&store, None, &planned)?;
    let relations = planned.relations;
    if edit && output::json() {
        return Err(Error::new(
            "--edit opens an editor, which --json output cannot share; write the doc with -f instead",
        ));
    }

    // Allocating the id, checking it is free, writing the file and recording
    // it happen under the store's write lock, so two `new` processes never
    // take the same id. An editor session (`-e`) drops it while the editor
    // is open.
    let mut lock = Some(engine_for(&store)?.lock_write()?);
    let (identifier, doc_path) = if kind == "milestone" {
        create_milestone(
            &store,
            &project_name,
            &title,
            &status,
            &combined_labels,
            id_override.as_deref(),
        )?
    } else {
        // Use kind template for body
        let body_template = load_kind_template(&store.path, Some(&project_name), &kind);
        create_rune(
            &store,
            &project_name,
            &kind,
            &title,
            &body_template,
            &status,
            parent.as_deref(),
            milestone.as_deref(),
            &combined_labels,
            &relations,
            &deps,
            resolved_assignee.as_deref(),
            id_override.as_deref(),
        )?
    };
    if let Some(contents) = file_input {
        let mut doc = parse_doc(&doc_path)?;
        match incoming {
            Some(input_doc) => {
                doc.body = input_doc.body;
                doc.frontmatter_extra = input_doc.frontmatter_extra;
            }
            None => doc.body = contents,
        }
        let (body, effective_title) = ensure_title(&doc.body, &title);
        doc.body = body;
        doc.title = effective_title;
        write_atomic(&doc_path, render_doc(&doc))?;
    } else if edit {
        // Use a draft file so the original stays clean until validation passes
        let original_content = fs::read_to_string(&doc_path)?;
        let tmp_path = draft_path(&store.name, &identifier, &title, &original_content)?;
        fs::copy(&doc_path, &tmp_path)?;
        let session = DraftSession::open(&tmp_path)?;
        drop(lock.take());
        open_editor(&tmp_path)?;
        lock = Some(engine_for(&store)?.lock_write()?);
        drop(session);
        let mut edited_doc = parse_doc(&tmp_path)?;
        // Validate after editor changes
        if let Err(e) = normalize_status(&mut edited_doc, &states) {
            eprintln!("error: {e}");
            eprintln!("Your edits are saved in: {}", tmp_path.display());
            eprintln!(
                "Fix and apply with: runes edit {identifier} -f {}",
                tmp_path.display()
            );
            // Clean up the newly created doc since it was never valid
            let _ = fs::remove_file(&doc_path);
            return Err(Error::new("Validation failed after editor edit"));
        }
        if let Err(e) =
            schema.validate_custom_fields(&edited_doc.kind, &edited_doc.frontmatter_extra)
        {
            eprintln!("error: {e}");
            eprintln!("Your edits are saved in: {}", tmp_path.display());
            eprintln!(
                "Fix and apply with: runes edit {identifier} -f {}",
                tmp_path.display()
            );
            let _ = fs::remove_file(&doc_path);
            return Err(Error::new("Validation failed after editor edit"));
        }
        links::normalize_refs(&store, &mut edited_doc);
        if let Err(e) = links::check_added(&store, None, &edited_doc) {
            eprintln!("error: {e}");
            eprintln!("Your edits are saved in: {}", tmp_path.display());
            let _ = fs::remove_file(&doc_path);
            return Err(Error::new("Validation failed after editor edit"));
        }
        let mut doc = edited_doc;
        let (body, effective_title) = ensure_title(&doc.body, &title);
        doc.body = body;
        doc.title = effective_title;
        write_atomic(&doc_path, render_doc(&doc))?;
        let _ = fs::remove_file(&tmp_path);
    }
    let final_path = reconcile_filename(&store, &doc_path, &identifier)?;
    let has_content = edit || file.is_some() || message.is_some();
    let should_commit = should_commit_new(commit, no_commit, has_content, &system_env);
    if should_commit {
        let default_msg = build_commit_message("Add", &identifier, std::slice::from_ref(&status));
        maybe_commit(
            &store,
            false,
            message.as_deref(),
            &default_msg,
            &user_cfg,
            std::slice::from_ref(&final_path),
        )?;
    } else {
        cache::refresh(
            &store,
            &store_relative(&store, std::slice::from_ref(&final_path)),
            None,
        )?;
    }
    drop(lock);
    let abs_path = absolute_path(&final_path, &cwd);
    if output::json() {
        let rel = final_path.strip_prefix(&store.path).unwrap_or(&final_path);
        return output::written(
            &store,
            rel,
            should_commit,
            serde_json::json!({ "path": abs_path.display().to_string() }),
        );
    }
    if should_commit {
        println!("Created {identifier}");
    } else {
        println!("Created {identifier} (uncommitted)");
    }
    println!("{}", abs_path.display());
    Ok(())
}

/// Absolute form of `path`, resolved against `cwd` when the store root is relative.
fn absolute_path(path: &Path, cwd: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    }
}

fn resolve_store_and_project_from_spec(
    stores: &[Store],
    user_config: &UserConfig,
    cwd: &Path,
    store_hint: Option<&str>,
    spec: &str,
) -> Result<(Store, String)> {
    let trimmed_spec = spec.trim();
    if trimmed_spec.is_empty() {
        return Err(Error::new("Project name may not be empty"));
    }
    let (project_store_hint, project_value) = split_store_prefix(trimmed_spec);
    let project_trimmed = project_value.trim();
    if project_trimmed.is_empty() {
        return Err(Error::new("Project name may not be empty"));
    }
    let override_hint = project_store_hint
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let hint = override_hint.or(store_hint);
    let store = resolve_store_with_context(stores, user_config, cwd, hint)?;
    Ok((store, project_trimmed.to_string()))
}

fn resolve_project_for_new(
    stores: &[Store],
    user_config: &UserConfig,
    cwd: &Path,
    store_hint: Option<&str>,
    project_arg: Option<&String>,
) -> Result<(Store, String)> {
    if let Some(spec) = project_arg {
        return resolve_store_and_project_from_spec(stores, user_config, cwd, store_hint, spec);
    }
    if let Ok(env_value) = std::env::var("RUNES_PROJECT") {
        let trimmed = env_value.trim();
        if !trimmed.is_empty() {
            return resolve_store_and_project_from_spec(
                stores,
                user_config,
                cwd,
                store_hint,
                trimmed,
            );
        }
    }
    if let Some(default_spec) = user_config.default_project.as_deref() {
        let trimmed = default_spec.trim();
        if !trimmed.is_empty() {
            return resolve_store_and_project_from_spec(
                stores,
                user_config,
                cwd,
                store_hint,
                trimmed,
            );
        }
    }
    let store = resolve_store_with_context(stores, user_config, cwd, store_hint)?;
    let projects = all_projects(&store)?;
    if let Some(name) = cwd.file_name().and_then(|n| n.to_str()) {
        if projects.iter().any(|proj| proj == name) {
            return Ok((store, name.to_string()));
        }
    }
    if let Some(repo_name) = repo_root_basename(cwd) {
        if projects.iter().any(|proj| proj == &repo_name) {
            return Ok((store, repo_name));
        }
    }
    Err(Error::new(
        "Project not specified; pass --project, set RUNES_PROJECT or the config key \
        defaults.project (`runes config set defaults.project <name>`), or run `runes init \
        --project <name>` in the repo.",
    ))
}

fn repo_root_basename(start: &Path) -> Option<String> {
    find_repo_root(start).and_then(|root| {
        root.file_name()
            .and_then(|name| name.to_str())
            .map(|value| value.to_string())
    })
}

fn find_repo_root(start: &Path) -> Option<PathBuf> {
    user_config::find_repo_root(start)
}

fn has_vcs_marker(path: &Path) -> bool {
    path.join(".git").exists() || path.join(".jj").exists() || path.join(".pijul").exists()
}

/// Print a notice that the current repo has no runes project configured,
/// followed by `runes init` usage help. Shown when a list command would
/// otherwise spill runes from every project in the store.
fn print_uninitialized_notice() {
    println!("This repo has not been initialized for runes.");
    println!();
    println!("Run `runes init` to configure a project for this repo:");
    println!();
    let mut cmd = Cli::command();
    if let Some(init) = cmd.find_subcommand_mut("init") {
        let mut init = init.clone().bin_name("runes init");
        let _ = init.print_help();
        println!();
    }
}

fn run_list(args: ListArgs) -> Result<()> {
    let ListArgs {
        view,
        store,
        project,
        all,
        kind,
        status,
        assignee,
        archived,
        with_archived,
        with_deleted,
        labels,
        blocked,
        ready,
        blocked_by,
        blocks,
        limit,
        offset,
        sort,
        fresh,
        columns,
    } = args;
    let json = output::json();
    let columns = columns.as_deref().map(table::parse_columns).transpose()?;
    let page = list_page(all, limit, offset, sort.as_deref(), fresh)?;
    let archived_mode = archived_mode(archived, with_archived, with_deleted);
    let (cfg, user_cfg, cwd) = load_context()?;
    let project_flag_present = project.is_some();
    let effective_project = project.filter(|p| !p.is_empty());
    let (store, project_proj) = resolve_store_and_project(
        &cfg,
        &user_cfg,
        &cwd,
        store.as_deref(),
        effective_project.as_ref(),
    )?;
    let status_flag_present = status.is_some();
    let display = user_display(&user_cfg, &store)?;
    // The cache stores canonical emails, so a name or `Name <email>` filter
    // has to come back down to one before it is applied.
    let assignee_filter = assignee
        .as_deref()
        .and_then(|value| user_cfg.resolve_user_alias(value))
        .map(|value| display.mailmap().canonical_query(&value));
    let list_kind = kind.as_deref().map(ListKind::parse);
    let blocked_filter = if blocked {
        Some(true)
    } else if ready {
        Some(false)
    } else {
        None
    };
    let states = user_cfg.state_config()?;
    let status = match status {
        Some(value) => {
            let normalized = state::normalize(&value);
            states.validate_any(&normalized)?;
            Some(normalized)
        }
        None => None,
    };
    let mut filters = CacheFilter {
        project: project_proj,
        statuses: status.map(|value| vec![value]).unwrap_or_default(),
        kind: None,
        assignee: assignee_filter,
        labels,
        archived: Some(archived_mode),
        blocked: blocked_filter,
        blocked_by,
        blocks,
    };
    // Carry where the name came from: an unrecognized one is an error, and a name the user
    // never typed needs to say which config key produced it.
    let (view_name, view_source) = view
        .map(|name| (name, None))
        .or_else(|| all.then(|| (VIEW_ALL.to_string(), None)))
        .or_else(|| {
            let source = "the `query` on a `path` entry in your config";
            user_cfg
                .query_for_path(&cwd)
                .map(|name| (name, Some(source)))
        })
        .or_else(|| {
            let source = "`defaults { query ... }` in your config";
            user_cfg
                .default_query
                .clone()
                .map(|name| (name, Some(source)))
        })
        .unwrap_or((VIEW_OPEN.to_string(), None));
    // Falling through instead would list everything unfiltered and look like it worked.
    let (view, _) = BUILTIN_VIEWS
        .iter()
        .find(|(name, _)| *name == view_name)
        .ok_or_else(|| {
            let source = view_source
                .map(|source| format!(" (from {source})"))
                .unwrap_or_default();
            Error::new(format!(
                "unknown view '{view_name}'{source}\n{}",
                builtin_views_help()
            ))
        })?;
    if *view == VIEW_MINE && filters.assignee.is_none() {
        filters.assignee = user_cfg.resolve_user_alias("self");
    }
    if !status_flag_present {
        match *view {
            VIEW_OPEN | VIEW_MINE => filters.statuses = open_states(),
            VIEW_CLOSED => filters.statuses = vec![state::CLOSED.to_string()],
            _ => {}
        }
    }
    // Empty project means "any project" (overrides default_project)
    if filters.project.as_deref() == Some("") {
        filters.project = None;
    } else if filters.project.is_none() && !project_flag_present {
        if let Some(default_spec) = user_cfg.default_project.as_deref() {
            let (_, proj_name) = split_store_prefix(default_spec);
            if !proj_name.is_empty() {
                filters.project = Some(proj_name.to_string());
            }
        }
    }
    filters.archived = Some(archived_mode);
    // A filter that can match nothing is an error, not an empty list.
    if project_flag_present {
        if let Some(project) = &filters.project {
            checks::project_exists(&store, project)?;
        }
    }
    if let Some(ListKind::Rows(kind_name)) = &list_kind {
        filters.kind = Some(checks::kind_filter(
            &store,
            filters.project.as_deref(),
            kind_name,
        )?);
    }
    if let Some(id) = &filters.blocked_by {
        checks::rune_filter(&store, "--blocked-by", id)?;
    }
    if let Some(id) = &filters.blocks {
        checks::rune_filter(&store, "--blocks", id)?;
    }
    // When no project context could be determined (no --project flag, no repo-local
    // config, no default project), the repo likely hasn't been initialized for
    // runes. Listing every rune across all projects is confusing in a fresh repo, so
    // show an init hint instead. Skipped for --json to keep programmatic output stable.
    if !json && !project_flag_present && filters.project.is_none() {
        print_uninitialized_notice();
        return Ok(());
    }
    // `--ready` means ready to work on, so it implies the open states.
    if filters.blocked == Some(false) && filters.statuses.is_empty() {
        filters.statuses = open_states();
    }
    match list_kind {
        Some(ListKind::Rows(_)) | None => {
            let listing = cache::list(&store, &filters, &page)?;
            output_issue_rows(&store, &listing, &page, columns.as_deref(), &display);
            if !json {
                warn_if_modified(&listing.rows);
                warn_outside_bucket(&store, &listing.rows);
            }
            Ok(())
        }
        Some(ListKind::Milestones) => {
            let mut rows = Vec::new();
            if let Some(project_name) = filters.project {
                rows = list_project_milestones(&store, &project_name, archived_mode)?;
            } else {
                let projects = all_projects(&store)?;
                for project_name in projects {
                    let mut project_rows =
                        list_project_milestones(&store, &project_name, archived_mode)?;
                    rows.append(&mut project_rows);
                }
            }
            rows.sort_by(|a, b| (&a.project, &a.id).cmp(&(&b.project, &b.id)));
            if json {
                output::all_items(rows.iter().map(|row| row.to_json(&store)).collect());
            } else {
                if rows.is_empty() {
                    return Err(Error::new("No milestones found"));
                }
                for row in &rows {
                    println!("{}", row.to_text());
                }
            }
            Ok(())
        }
    }
}

/// The non-terminal core states, which match their substates too.
fn open_states() -> Vec<String> {
    state::OPEN_STATES.iter().map(|s| s.to_string()).collect()
}

/// The page a `list` or `search` asks for: 50 rows unless `--all` or
/// `--limit`.
fn list_page(
    all: bool,
    limit: Option<usize>,
    offset: usize,
    sort: Option<&str>,
    fresh: bool,
) -> Result<cache::Page> {
    if limit == Some(0) {
        return Err(Error::new(
            "--limit must be at least 1 (use --all for every row)",
        ));
    }
    Ok(cache::Page {
        offset,
        limit: if all {
            None
        } else {
            Some(limit.unwrap_or(DEFAULT_PAGE))
        },
        sort: sort.map(cache::Sort::parse).transpose()?,
        fresh,
    })
}

const DEFAULT_PAGE: usize = 50;

/// Render rune rows in the shared list/search shape, in the order given.
/// JSON is the envelope `{"schema": 1, "items", "total", "offset", "limit"}`
/// of `RuneSummary` items; a truncated table ends with how to see the rest.
/// Which runes `list`/`search` see: live by default; `--archived` only the
/// archived; `--with-archived` both; `--with-deleted` also the tombstones of
/// deleted runes, which every other mode hides.
fn archived_mode(archived: bool, with_archived: bool, with_deleted: bool) -> ArchivedMode {
    if with_deleted {
        ArchivedMode::IncludeDeleted
    } else if archived {
        ArchivedMode::Only
    } else if with_archived {
        ArchivedMode::Include
    } else {
        ArchivedMode::Exclude
    }
}

fn output_issue_rows(
    store: &Store,
    listing: &cache::Listing,
    page: &cache::Page,
    columns: Option<&[table::Col]>,
    display: &UserDisplay,
) {
    let rows = &listing.rows;
    if output::json() {
        let items = rows.iter().map(|row| output::summary(store, row)).collect();
        output::items(items, listing.total, page.offset, page.limit);
    } else {
        print_issue_table(rows, columns, display);
        let shown_to = page.offset + rows.len();
        if !rows.is_empty() && (page.offset > 0 || shown_to < listing.total) {
            let next = if shown_to < listing.total {
                format!(", --offset {shown_to}")
            } else {
                String::new()
            };
            println!("{} of {} (--all{next})", rows.len(), listing.total);
        }
    }
}

fn run_search(args: SearchArgs) -> Result<()> {
    let SearchArgs {
        term,
        store,
        project,
        status,
        labels,
        archived,
        with_archived,
        with_deleted,
        all,
        limit,
        offset,
        sort,
        fresh,
        columns,
    } = args;
    let json = output::json();
    let columns = columns.as_deref().map(table::parse_columns).transpose()?;
    let (cfg, user_cfg, cwd) = load_context()?;
    let project_flag_present = project.is_some();
    let effective_project = project.filter(|p| !p.is_empty());
    let (store, mut project_proj) = resolve_store_and_project(
        &cfg,
        &user_cfg,
        &cwd,
        store.as_deref(),
        effective_project.as_ref(),
    )?;
    if let Some(project) = project_proj.as_ref().filter(|_| project_flag_present) {
        checks::project_exists(&store, project)?;
    }
    // `--project ''` searches every project; no flag falls back to the default.
    if project_proj.is_none() && !project_flag_present {
        if let Some(default_spec) = user_cfg.default_project.as_deref() {
            let (_, proj_name) = split_store_prefix(default_spec);
            if !proj_name.is_empty() {
                project_proj = Some(proj_name.to_string());
            }
        }
    }
    let states = user_cfg.state_config()?;
    let status = match status {
        Some(value) => {
            let normalized = state::normalize(&value);
            states.validate_any(&normalized)?;
            Some(normalized)
        }
        None => None,
    };
    let filters = CacheFilter {
        project: project_proj,
        // No status filter by default: finding closed runes is the point.
        statuses: status.map(|value| vec![value]).unwrap_or_default(),
        labels,
        archived: Some(archived_mode(archived, with_archived, with_deleted)),
        ..CacheFilter::default()
    };
    let page = list_page(all, limit, offset, sort.as_deref(), fresh)?;
    let listing = cache::search(&store, &term, &filters, &page)?;
    let display = user_display(&user_cfg, &store)?;
    output_issue_rows(&store, &listing, &page, columns.as_deref(), &display);
    if !json && listing.rows.is_empty() {
        println!("No runes match '{term}'.");
    }
    Ok(())
}

fn all_projects(store: &Store) -> Result<Vec<String>> {
    let mut projects = Vec::new();
    for entry in fs::read_dir(&store.path)? {
        let entry = entry?;
        if !entry.path().is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('.') || name == "_archive" {
            continue;
        }
        projects.push(name);
    }
    Ok(projects)
}

struct MilestoneRow {
    id: String,
    title: String,
    project: String,
    path: String,
    status: String,
    assignee: Option<String>,
    labels: Vec<String>,
    archived: bool,
    total: usize,
    closed: usize,
    wip: usize,
    todo: usize,
}

impl MilestoneRow {
    fn complete_pct(&self) -> f64 {
        if self.total == 0 {
            100.0
        } else {
            (self.closed as f64 / self.total as f64) * 100.0
        }
    }

    fn to_text(&self) -> String {
        format!(
            "milestone={} status={} total={} closed={} wip={} todo={} complete_pct={:.1}{} title={}",
            self.id,
            self.status,
            self.total,
            self.closed,
            self.wip,
            self.todo,
            self.complete_pct(),
            if self.archived { " archived=true" } else { "" },
            self.title
        )
    }

    fn to_json(&self, store: &Store) -> serde_json::Value {
        serde_json::json!({
            "id": self.id,
            "kind": "milestone",
            "status": output::status(&self.status),
            "title": self.title,
            "assignee": self.assignee,
            "labels": self.labels,
            "store": store.name,
            "project": self.project,
            "path": store.path.join(&self.path).display().to_string(),
            "relPath": self.path,
            "archived": self.archived,
            "children": {
                "total": self.total,
                "closed": self.closed,
                "wip": self.wip,
                "todo": self.todo,
                "completePct": (self.complete_pct() * 10.0).round() / 10.0,
            },
        })
    }
}

fn list_project_milestones(
    store: &Store,
    project: &str,
    archived_mode: ArchivedMode,
) -> Result<Vec<MilestoneRow>> {
    let filter = CacheFilter {
        project: Some(project.to_string()),
        kind: Some("milestone".to_string()),
        archived: Some(archived_mode),
        ..CacheFilter::default()
    };
    let mut rows = Vec::new();
    for row in cache::query_cache(store, &filter)? {
        let milestone_file = store.path.join(&row.path);
        let Some(container) = milestone_file.parent().filter(|_| milestone_file.is_file()) else {
            continue;
        };
        let (total, closed, wip, todo) = count_milestone_children(container)?;
        rows.push(MilestoneRow {
            id: row.id,
            title: row.title,
            project: project.to_string(),
            path: row.path,
            status: row.status,
            assignee: (!row.assignee.is_empty()).then_some(row.assignee),
            labels: row.labels,
            archived: row.archived,
            total,
            closed,
            wip,
            todo,
        });
    }
    Ok(rows)
}

/// Count a milestone's children as (total, closed, wip, todo), keyed by core state.
fn count_milestone_children(container: &Path) -> Result<(usize, usize, usize, usize)> {
    let mut total = 0;
    let mut closed = 0;
    let mut wip = 0;
    let mut todo = 0;
    for entry in fs::read_dir(container)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("md") {
            continue;
        }
        if path.file_name().and_then(|s| s.to_str()) == Some("_milestone.md") {
            continue;
        }
        let child = parse_doc(&path)?;
        total += 1;
        match state::core_of(&child.status) {
            state::CLOSED => closed += 1,
            state::WIP => wip += 1,
            _ => todo += 1,
        }
    }
    Ok((total, closed, wip, todo))
}
fn format_labels(labels: &[String], max: usize) -> String {
    if labels.is_empty() {
        return String::new();
    }
    let shown: Vec<&str> = labels.iter().take(max).map(|s| s.as_str()).collect();
    let mut result = shown.join(",");
    if labels.len() > max {
        result.push_str(",...");
    }
    result
}

fn format_updated(updated: Option<i64>, is_uncommitted: bool) -> String {
    if is_uncommitted && updated.is_none() {
        return "(draft)".to_string();
    }
    match updated {
        Some(epoch_secs) => {
            use jiff::Timestamp;
            let Ok(ts) = Timestamp::from_second(epoch_secs) else {
                return String::new();
            };
            let zdt = ts.to_zoned(jiff::tz::TimeZone::system());
            zdt.strftime("%b %d %H:%M").to_string()
        }
        None => String::new(),
    }
}

/// The `list` / `search` table: `columns` when given (kept whatever the
/// width), else the default set; fitted to the output width (table.rs).
fn print_issue_table(
    rows: &[cache::CacheRow],
    columns: Option<&[table::Col]>,
    display: &UserDisplay,
) {
    use table::Col;
    if rows.is_empty() {
        return;
    }
    let has_labels = rows.iter().any(|r| !r.labels.is_empty());
    let cols: Vec<Col> = match columns {
        Some(cols) => cols.to_vec(),
        None => table::DEFAULT
            .iter()
            .copied()
            .filter(|c| *c != Col::Labels || has_labels)
            .collect(),
    };
    let cell = |row: &cache::CacheRow, col: Col| -> String {
        match col {
            Col::Id if row.uncommitted() => format!("{} *", row.id),
            Col::Id => row.id.clone(),
            Col::Kind => row.kind.clone(),
            Col::Status => {
                let status = cache::conflict_label(row.conflict).unwrap_or(&row.status);
                if row.deleted {
                    format!("{status} [deleted]")
                } else if row.blocked {
                    format!("{status} [blocked]")
                } else {
                    status.to_string()
                }
            }
            Col::Assignee => display.render(&row.assignee),
            Col::Labels => format_labels(&row.labels, 3),
            Col::Title => row.title.clone(),
            Col::Updated => format_updated(row.updated, row.uncommitted()),
            Col::Created => format_updated(row.created, row.uncommitted()),
        }
    };
    let cells: Vec<Vec<String>> = rows
        .iter()
        .map(|row| cols.iter().map(|c| cell(row, *c)).collect())
        .collect();
    let style = |col: Col, r: usize, text: &str| -> String {
        let row = &rows[r];
        match col {
            Col::Updated | Col::Created => color::gray(text),
            Col::Id => {
                let id = text.trim_end();
                let pad = &text[id.len()..];
                match id.strip_suffix(" *") {
                    Some(bare) => {
                        format!("{} {}{pad}", color::colored_id(bare), color::yellow("*"))
                    }
                    None if id == row.id => format!("{}{pad}", color::colored_id(id)),
                    None => text.to_string(),
                }
            }
            Col::Status => {
                let status = text.trim_end();
                let pad = &text[status.len()..];
                if cache::conflict_label(row.conflict).is_some() {
                    format!("{}{pad}", color::red(status))
                } else if let Some(base) = status.strip_suffix(" [blocked]") {
                    format!(
                        "{} {}{pad}",
                        color::status_color(base),
                        color::yellow("[blocked]")
                    )
                } else if status == row.status {
                    format!("{}{pad}", color::status_color(status))
                } else {
                    text.to_string()
                }
            }
            _ => text.to_string(),
        }
    };
    let style: Option<table::Style> = color::is_color_enabled().then_some(&style);
    let lines = table::render(
        &cols,
        &cells,
        table::output_width(),
        columns.is_some(),
        style,
    );
    // One locked, buffered writer: `list --all` prints every row.
    use std::io::Write;
    let mut out = io::BufWriter::new(io::stdout().lock());
    for line in lines {
        let _ = writeln!(out, "{line}");
    }
}

fn run_show(args: ShowArgs) -> Result<()> {
    let (cfg, user_cfg, cwd) = load_context()?;
    let (store, path) = resolve_rune_id(&cfg, &user_cfg, &cwd, &args.id)?;
    // The index re-reads the shown file if it changed outside runes.
    if let Ok(rel) = path.strip_prefix(&store.path) {
        cache::settle_path(&store, rel)?;
    }
    // At a revision, the rune's text and line credits as of that change.
    let at_revision = match &args.revision {
        Some(revision) => {
            let rel_path = path
                .strip_prefix(&store.path)
                .map_err(|e| Error::new(e.to_string()))?;
            let hash = rune_revision(&store, rel_path, revision)?;
            let annotated = engine_for(&store)?
                .annotate(rel_path, Some(hash))?
                .ok_or_else(|| Error::new(format!("{} did not exist at {revision}", args.id)))?;
            if !output::json() {
                println!("revision={}", &revision[..revision.len().min(12)]);
            }
            Some((hash, annotated))
        }
        None => None,
    };
    let content = match &at_revision {
        Some((_, annotated)) => annotated.text.clone(),
        None => fs::read_to_string(&path)?,
    };
    // A conflicted or unparsable file still shows (rn-2ki): as it is.
    if at_revision.is_none() && parse_doc(&path).is_err() {
        let rel = path.strip_prefix(&store.path).unwrap_or(&path);
        let label = if runes_core::model::has_frontmatter(&content) {
            "conflict"
        } else {
            "conflict (fragment)"
        };
        if output::json() {
            let mut fields = output::summary_at(&store, rel)?.unwrap_or_else(|| {
                serde_json::json!({
                    "id": layout::path_id(rel),
                    "store": store.name,
                    "path": path.display().to_string(),
                    "relPath": rel.display().to_string(),
                    "status": null,
                    "conflict": if label == "conflict" { "unparsable" } else { "fragment" },
                })
            });
            fields["body"] = serde_json::Value::String(content.clone());
            output::object(fields);
        } else {
            eprintln!(
                "note: {} does not parse ({label}); shown as it is",
                rel.display()
            );
            print!("{content}");
        }
        return Ok(());
    }

    if at_revision.is_none() && !output::json() && parse_doc(&path).is_ok_and(|d| d.deleted) {
        eprintln!("note: {} was deleted; this is its tombstone", args.id);
    }
    if output::json() {
        let rel_path = path
            .strip_prefix(&store.path)
            .map_err(|e| Error::new(e.to_string()))?;
        let revision = at_revision.as_ref().map(|(hash, _)| *hash);
        let doc = parse_doc_text(&content, &path)?;
        return print_show_json(&store, rel_path, &doc, revision);
    }

    let rel_path = path
        .strip_prefix(&store.path)
        .map_err(|e| Error::new(e.to_string()))?;
    // At a revision, the rune's history and annotations stop there.
    let history = match &at_revision {
        Some((hash, _)) => {
            let claims = Rc::new(Claims::new(&store.path));
            engine_for(&store)?
                .history_at(rel_path, *hash, 50)?
                .into_iter()
                .map(|info| LogEntry::from_info(info, &claims))
                .collect()
        }
        None => file_rich_log(&store, rel_path, 50)?,
    };
    let display = user_display(&user_cfg, &store)?;
    let recorded = match at_revision {
        Some((_, annotated)) => Some(annotated),
        // A change file the rune needs is damaged (noted for the next
        // pull): the text is shown without line credits (e2e H4).
        None => match engine_for(&store)?.annotate(rel_path, None) {
            Ok(annotated) => annotated,
            Err(e) if e.to_string().starts_with(engine::UNREADABLE) => {
                eprintln!("note: {e}");
                None
            }
            Err(e) => return Err(e),
        },
    };
    print_annotated_rune_doc(
        &content,
        &history,
        &store,
        rel_path,
        &display,
        args.revision.is_some(),
        recorded.as_ref(),
    )?;
    let doc = parse_doc_text(&content, &path)?;
    // Display dep status inline
    if !doc.deps.is_empty() {
        println!("deps:");
        for dep_id in &doc.deps {
            let dep_status = cache::lookup_status(&store, dep_id).ok().flatten();
            match dep_status {
                Some(status) => println!("  {} ({})", dep_id, status),
                None => println!("  {} (unknown)", dep_id),
            }
        }
    }
    if doc.kind == "milestone" {
        if let Some(container) = path.parent() {
            if container.exists() {
                let (total, closed, wip, todo) = count_milestone_children(container)?;
                let pct = if total == 0 {
                    100.0
                } else {
                    (closed as f64 / total as f64) * 100.0
                };
                println!("child_total={total} child_closed={closed} child_wip={wip} child_todo={todo} complete_pct={pct:.1}");
                let children = list_container_children(container)?;
                if !children.is_empty() {
                    println!("children:");
                    for child in children {
                        println!("  {child}");
                    }
                }
            }
        }
    }
    links::print_incoming(&store, &links::incoming(&store, &doc.id)?);
    println!("path: {}", path.display());
    // Only a rune that reached history can carry unrecorded modifications;
    // `show` already marks a draft as `<not committed>` in its frontmatter.
    if !history.is_empty() && has_drifted(&store, rel_path) {
        warn_modified(&[&doc.id]);
    }
    Ok(())
}

/// `show --json`: the rune's summary, then its frontmatter fields,
/// outgoing and incoming references and body (docs/schema.md). At a
/// revision, the fields and body are that revision's.
fn print_show_json(store: &Store, rel: &Path, doc: &RuneDoc, at: Option<ChangeHash>) -> Result<()> {
    let summary = output::summary_at(store, rel)?;
    let (created_by, updated_by) = first_and_last_change(store, rel, at)?;
    // Comments as shown: those of the text shown, credited from the
    // current history (none at a revision: its text is not today's).
    let comments = match at {
        Some(_) => runes_core::model::comments(&doc.body)
            .into_iter()
            .map(|c| runes_core::view::Comment {
                text: c.text,
                change: None,
            })
            .collect(),
        None => runes_core::view::comments(store, &*engine_for(store)?, rel, &doc.body)?,
    };
    let claims = Claims::new(&store.path);
    let detail = runes_core::view::show(
        summary,
        runes_core::view::ShowParts {
            store,
            lookup: store,
            rel,
            doc,
            revision: at.map(|hash| hash.to_string()),
            created_by: created_by.as_ref().map(LogEntry::change_json),
            updated_by: updated_by.as_ref().map(LogEntry::change_json),
            comments: runes_core::view::comments_json(&comments, &|k| claims.person(k)),
            paths: runes_core::view::Paths::Absolute,
        },
    )?;
    let mut detail = detail;
    detail["superseded"] = serde_json::json!(rune_superseded(store, rel, at)?);
    output::object(detail);
    Ok(())
}

/// The text the authority resolutions in the rune's history (up to `at`,
/// when given) removed, oldest resolution first ([`runes_core::view::superseded`]).
fn rune_superseded(
    store: &Store,
    rel: &Path,
    at: Option<ChangeHash>,
) -> Result<Vec<serde_json::Value>> {
    let engine = engine_for(store)?;
    let mut resolutions: Vec<(i64, String)> = match at {
        Some(hash) => engine
            .history_at(rel, hash, usize::MAX)?
            .into_iter()
            .filter(|info| runes_core::view::is_authority_resolution(&info.message))
            .map(|info| (info.timestamp, info.hash.to_string()))
            .collect(),
        None => cache::file_history(store, rel, usize::MAX)?
            .into_iter()
            .filter(|e| runes_core::view::is_authority_resolution(&e.message))
            .map(|e| (e.timestamp, e.hash))
            .collect(),
    };
    resolutions.sort();
    let mut out = Vec::new();
    for (_, revision) in resolutions {
        out.extend(change_superseded(&engine, &revision)?);
    }
    Ok(out)
}

/// [`runes_core::view::superseded`] of one change; empty unless it is an
/// authority resolution.
fn change_superseded(engine: &Engine, revision: &str) -> Result<Vec<serde_json::Value>> {
    let Some(hash) = ChangeHash::parse(revision) else {
        return Ok(Vec::new());
    };
    let items = runes_core::merge::superseded(engine, hash)?;
    Ok(runes_core::view::superseded(revision, &items))
}

/// The rune's first and last recorded change (at `at`, when given), with
/// attribution and signature state; `None` before its first commit.
fn first_and_last_change(
    store: &Store,
    rel: &Path,
    at: Option<ChangeHash>,
) -> Result<(Option<LogEntry>, Option<LogEntry>)> {
    let claims = Rc::new(Claims::new(&store.path));
    let path = rel.display().to_string();
    let entry = |hash: String, timestamp, authors, message| {
        LogEntry::from_parts(
            hash,
            timestamp,
            authors,
            message,
            vec![path.clone()],
            &claims,
        )
    };
    let mut history: Vec<LogEntry> = match at {
        Some(hash) => engine_for(store)?
            .history_at(rel, hash, usize::MAX)?
            .into_iter()
            .map(|info| {
                entry(
                    info.hash.to_string(),
                    info.timestamp,
                    info.authors,
                    info.message,
                )
            })
            .collect(),
        None => cache::file_history(store, rel, usize::MAX)?
            .into_iter()
            .map(|e| entry(e.hash, e.timestamp, e.authors, e.message))
            .collect(),
    };
    // By time, then hash: replicas holding the same changes applied them
    // in different orders, so the local log order would name different
    // changes (found by `cli/tests/sync_merge.rs`).
    let key = |e: &LogEntry| (e.timestamp, e.revision.clone());
    let created = history.iter().min_by_key(|e| key(e)).cloned();
    let updated = history.iter().max_by_key(|e| key(e)).cloned();
    history.clear();
    Ok((created, updated))
}

fn split_rune_doc(content: &str) -> (String, String) {
    let mut lines = content.lines();
    let mut frontmatter = String::new();
    let mut body = String::new();
    let mut in_fm = false;
    let mut fm_done = false;
    for line in &mut lines {
        if !fm_done && line.trim() == "---" {
            frontmatter.push_str(line);
            frontmatter.push('\n');
            if in_fm {
                fm_done = true;
            } else {
                in_fm = true;
            }
            continue;
        }
        if !fm_done && in_fm {
            frontmatter.push_str(line);
            frontmatter.push('\n');
        } else if fm_done {
            body.push_str(line);
            body.push('\n');
            break;
        }
    }
    for line in lines {
        body.push_str(line);
        body.push('\n');
    }
    // Normalize body: collapse leading blank lines to a single newline
    let body_trimmed = body.trim_start_matches('\n');
    let body_normalized = format!("\n{body_trimmed}");
    (frontmatter, body_normalized)
}

fn format_timestamp_local(epoch_secs: i64) -> String {
    use jiff::Timestamp;
    let Ok(ts) = Timestamp::from_second(epoch_secs) else {
        return String::new();
    };
    let zdt = ts.to_zoned(jiff::tz::TimeZone::system());
    zdt.strftime("%b %-d at %-I:%M%P").to_string()
}

fn print_annotated_rune_doc(
    content: &str,
    history: &[LogEntry],
    store: &Store,
    rel_path: &Path,
    display: &UserDisplay,
    at_revision: bool,
    recorded: Option<&engine::Annotated>,
) -> Result<()> {
    let (frontmatter, body) = split_rune_doc(content);
    let frontmatter = render_frontmatter_users(&frontmatter, display);
    let is_uncommitted = history.is_empty();

    if is_uncommitted {
        // Never-committed rune: show frontmatter with red "<not committed>" marker
        inject_frontmatter_metadata(&frontmatter, "  created_at \"<not committed>\"\n", true);
        print_annotated_body(&body, &[], &[], "");
        return Ok(());
    }

    // Oldest entry = created, newest = last update
    let created = history.last().unwrap();
    let updated = history.first().unwrap();
    let created_by = created.render_author(display);
    let updated_by = updated.render_author(display);

    let mut injected = String::new();
    if !created_by.is_empty() {
        injected.push_str(&format!("  created_by \"{created_by}\"\n"));
    }
    if created.timestamp > 0 {
        injected.push_str(&format!(
            "  created_at \"{}\"\n",
            format_timestamp_local(created.timestamp)
        ));
    }
    if updated.revision != created.revision {
        if !updated_by.is_empty() && updated_by != created_by {
            injected.push_str(&format!("  updated_by \"{updated_by}\"\n"));
        }
        if updated.timestamp > 0 {
            injected.push_str(&format!(
                "  updated_at \"{}\"\n",
                format_timestamp_local(updated.timestamp)
            ));
        }
    }

    // Check if current disk content differs from latest committed version
    let has_pending = !at_revision && has_drifted(store, rel_path);
    if has_pending {
        injected.push_str("  pending_changes true\n");
    }

    inject_frontmatter_metadata(&frontmatter, &injected, false);

    // Section and comment attribution from the change that introduced
    // each line of the recorded text (one output of the file, no rewind).
    let engine = engine_for(store)?;
    let claims = Rc::new(Claims::new(&store.path));
    let lookup = |hash: &ChangeHash| -> Result<LogEntry> {
        let revision = hash.to_string();
        match history.iter().find(|entry| entry.revision == revision) {
            Some(entry) => Ok(entry.clone()),
            None => Ok(LogEntry::from_info(engine.change_info(*hash)?, &claims)),
        }
    };
    let (section_annotations, comment_attributions) =
        build_annotations(recorded, &body, created, has_pending, display, &lookup)?;

    // Print body with section and comment annotations
    print_annotated_body(
        &body,
        &section_annotations,
        &comment_attributions,
        &created.revision,
    );
    Ok(())
}

/// The file keeps the canonical email; only what `show` prints follows
/// `user.format`.
fn render_frontmatter_users(frontmatter: &str, display: &UserDisplay) -> String {
    let mut out = String::new();
    for line in frontmatter.lines() {
        let trimmed = line.trim_start();
        let rewritten = trimmed
            .strip_prefix("assignee \"")
            .and_then(|rest| rest.strip_suffix('"'))
            .map(|value| (value, display.render(value)))
            .filter(|(value, rendered)| rendered != value)
            .map(|(_, rendered)| {
                let indent = &line[..line.len() - trimmed.len()];
                format!("{indent}assignee \"{rendered}\"")
            });
        out.push_str(rewritten.as_deref().unwrap_or(line));
        out.push('\n');
    }
    out
}

/// Print KDL frontmatter with injected metadata lines before the closing `}`.
fn inject_frontmatter_metadata(frontmatter: &str, injected: &str, use_red: bool) {
    let fm_lines: Vec<&str> = frontmatter.trim_end().lines().collect();
    if let Some(close_idx) = fm_lines.iter().rposition(|l| l.trim() == "---") {
        if let Some(brace_idx) = fm_lines[..close_idx].iter().rposition(|l| l.trim() == "}") {
            let before = &fm_lines[..brace_idx];
            let after = &fm_lines[brace_idx..];
            let mut annotated_fm = String::new();
            for line in before {
                annotated_fm.push_str(line);
                annotated_fm.push('\n');
            }
            if use_red {
                // Print what we have so far with KDL highlighting, then the red part, then rest
                color::highlight_kdl(&annotated_fm);
                println!("{}", color::red(injected.trim_end()));
                let mut rest = String::new();
                for line in after {
                    rest.push_str(line);
                    rest.push('\n');
                }
                color::highlight_kdl(&rest);
                return;
            }
            annotated_fm.push_str(injected);
            for line in after {
                annotated_fm.push_str(line);
                annotated_fm.push('\n');
            }
            color::highlight_kdl(&annotated_fm);
            return;
        }
    }
    color::highlight_kdl(frontmatter);
}

/// A section heading annotation
struct SectionAnnotation {
    /// The heading line text (e.g. "## Design")
    heading: String,
    /// Last editor of this section
    last_editor: String,
    /// Timestamp of last edit
    last_edited_at: i64,
    /// Revision of last edit (for comparing against created revision)
    last_edit_revision: String,
    /// Whether this section has uncommitted changes
    uncommitted: bool,
}

/// Attribution for a single comment block
struct CommentAttribution {
    /// The comment text (lines between --- separators), used for matching
    #[allow(dead_code)]
    text: String,
    /// Author who added this comment
    author: String,
    /// Timestamp when this comment was added
    timestamp: i64,
    /// Whether this comment has not yet been committed
    uncommitted: bool,
}

/// Line indices of a rune file's body sections and comments, by the rules
/// of [`parse_sections`] and [`split_comments`]: each section's heading and
/// non-blank lines, and each comment's non-blank lines. Blank lines are left
/// out: the change that adds a section or comment also adds the blank line
/// before it, which belongs to the previous one.
struct BodySpans {
    sections: Vec<(String, Vec<usize>)>,
    comments: Vec<Vec<usize>>,
}

fn body_spans(text: &str) -> BodySpans {
    let lines: Vec<&str> = text.lines().collect();
    // Skip the frontmatter, as `split_rune_doc` does.
    let mut start = 0;
    if lines.first().is_some_and(|l| l.trim() == "---") {
        start = lines[1..]
            .iter()
            .position(|l| l.trim() == "---")
            .map_or(lines.len(), |i| i + 2);
    }
    let mut sections: Vec<(String, Vec<usize>)> = vec![(String::new(), Vec::new())];
    let mut in_code_fence = false;
    for (i, line) in lines.iter().enumerate().skip(start) {
        if line.trim_start().starts_with("```") || line.trim_start().starts_with("~~~") {
            in_code_fence = !in_code_fence;
        } else if !in_code_fence && line.starts_with('#') {
            let heading = line.trim_start_matches('#').trim().to_string();
            sections.push((heading, vec![i]));
            continue;
        }
        if !line.trim().is_empty() {
            if let Some(last) = sections.last_mut() {
                last.1.push(i);
            }
        }
    }
    let mut comments = Vec::new();
    if let Some((_, span)) = sections.iter().find(|(h, _)| h == "Comments") {
        let mut current = Vec::new();
        for &i in span.iter().skip(1) {
            if lines[i].trim() == "---" {
                if !current.is_empty() {
                    comments.push(std::mem::take(&mut current));
                }
            } else {
                current.push(i);
            }
        }
        if !current.is_empty() {
            comments.push(current);
        }
    }
    BodySpans { sections, comments }
}

fn build_annotations(
    recorded: Option<&engine::Annotated>,
    current_body: &str,
    created: &LogEntry,
    has_pending: bool,
    display: &UserDisplay,
    lookup: &dyn Fn(&ChangeHash) -> Result<LogEntry>,
) -> Result<(Vec<SectionAnnotation>, Vec<CommentAttribution>)> {
    let render = |entry: &LogEntry| entry.render_author(display);
    let current_sections = parse_sections(current_body);
    if current_sections.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let recorded_text = recorded.map(|a| a.text.as_str()).unwrap_or("");
    let spans = body_spans(recorded_text);
    // The credit of each line of the recorded text.
    let mut line_credit: Vec<Option<&engine::Credit>> = vec![None; recorded_text.lines().count()];
    for credit in recorded.map(|a| a.credits.as_slice()).unwrap_or(&[]) {
        for line in credit.lines.clone() {
            if let Some(slot) = line_credit.get_mut(line) {
                *slot = Some(credit);
            }
        }
    }
    // The latest change among some lines; the creation when none is credited.
    let latest = |lines: &[usize]| -> Result<LogEntry> {
        let newest = lines
            .iter()
            .filter_map(|&i| line_credit.get(i).copied().flatten())
            .max_by_key(|c| c.position);
        match newest {
            Some(credit) => lookup(&credit.change),
            None => Ok(created.clone()),
        }
    };
    let (_, last_committed_body) = split_rune_doc(recorded_text);
    let last_committed_sections = if recorded.is_some() {
        parse_sections(&last_committed_body)
    } else {
        Vec::new()
    };

    // Section annotations: the last change that wrote a line of each section
    let mut section_annotations = Vec::new();
    for (heading, current_text) in &current_sections {
        if heading == "Comments" || heading.is_empty() {
            continue;
        }
        let entry = match spans.sections.iter().find(|(h, _)| h == heading) {
            Some((_, lines)) => latest(lines)?,
            None => created.clone(),
        };

        // Check if this section has uncommitted changes
        let section_uncommitted = has_pending && {
            let committed_text = last_committed_sections
                .iter()
                .find(|(h, _)| h == heading)
                .map(|(_, t)| t.as_str());
            committed_text != Some(current_text.as_str())
        };

        section_annotations.push(SectionAnnotation {
            heading: heading.clone(),
            last_editor: render(&entry),
            last_edited_at: entry.timestamp,
            last_edit_revision: entry.revision.clone(),
            uncommitted: section_uncommitted,
        });
    }

    // Comment attributions
    let mut comment_attributions = Vec::new();
    let comments_text = current_sections
        .iter()
        .find(|(h, _)| h == "Comments")
        .map(|(_, t)| t.clone())
        .unwrap_or_default();
    let current_comments = split_comments(&comments_text);

    // Get last committed comments for uncommitted detection
    let committed_comments_text = last_committed_sections
        .iter()
        .find(|(h, _)| h == "Comments")
        .map(|(_, t)| t.clone())
        .unwrap_or_default();
    let committed_comments = split_comments(&committed_comments_text);

    for (ci, comment) in current_comments.iter().enumerate() {
        let entry = match spans.comments.get(ci) {
            Some(lines) => latest(lines)?,
            None => created.clone(),
        };

        // A comment is uncommitted if it doesn't exist in committed version
        // or its content differs
        let comment_uncommitted = has_pending && {
            let committed_text = committed_comments.get(ci).map(|c| c.trim());
            committed_text != Some(comment.trim())
        };

        comment_attributions.push(CommentAttribution {
            text: comment.clone(),
            author: render(&entry),
            timestamp: entry.timestamp,
            uncommitted: comment_uncommitted,
        });
    }

    Ok((section_annotations, comment_attributions))
}

fn split_comments(text: &str) -> Vec<String> {
    let mut comments = Vec::new();
    let mut current = String::new();
    for line in text.lines() {
        if line.trim() == "---" {
            let trimmed = current.trim().to_string();
            if !trimmed.is_empty() {
                comments.push(trimmed);
            }
            current = String::new();
        } else {
            current.push_str(line);
            current.push('\n');
        }
    }
    let trimmed = current.trim().to_string();
    if !trimmed.is_empty() {
        comments.push(trimmed);
    }
    comments
}

/// Parse markdown body into sections keyed by heading text.
/// Returns vec of (heading_text, section_content) pairs.
/// Headings inside fenced code blocks (``` or ~~~) are ignored.
fn parse_sections(body: &str) -> Vec<(String, String)> {
    let mut sections: Vec<(String, String)> = Vec::new();
    let mut current_heading = String::new();
    let mut current_content = String::new();
    let mut in_code_fence = false;

    for line in body.lines() {
        if line.trim_start().starts_with("```") || line.trim_start().starts_with("~~~") {
            in_code_fence = !in_code_fence;
            current_content.push_str(line);
            current_content.push('\n');
        } else if !in_code_fence && line.starts_with('#') {
            if !current_heading.is_empty() || !current_content.trim().is_empty() {
                sections.push((current_heading.clone(), current_content.clone()));
            }
            current_heading = line.trim_start_matches('#').trim().to_string();
            current_content = String::new();
        } else {
            current_content.push_str(line);
            current_content.push('\n');
        }
    }
    if !current_heading.is_empty() || !current_content.trim().is_empty() {
        sections.push((current_heading, current_content));
    }
    sections
}

fn print_annotated_body(
    body: &str,
    annotations: &[SectionAnnotation],
    comment_attrs: &[CommentAttribution],
    created_revision: &str,
) {
    let lines: Vec<&str> = body.lines().collect();
    let mut i = 0;
    let mut in_comments = false;
    let mut in_code_fence = false;
    let mut comment_idx = 0;
    let mut comment_buf: Vec<&str> = Vec::new();
    let mut comment_header_printed = false;

    while i < lines.len() {
        let line = lines[i];

        // Track code fences to avoid treating headings inside them as real headings
        if line.trim_start().starts_with("```") || line.trim_start().starts_with("~~~") {
            in_code_fence = !in_code_fence;
        }

        // Check if this is a heading (outside code fences)
        if !in_code_fence && line.starts_with('#') {
            let heading_text = line.trim_start_matches('#').trim();

            // Check for Comments section
            if heading_text == "Comments" {
                in_comments = true;
                color::highlight_markdown(&format!("{line}\n"));
                i += 1;
                continue;
            }

            // Find annotation for this heading
            if let Some(ann) = annotations.iter().find(|a| a.heading == heading_text) {
                color::highlight_markdown(&format!("{line}\n"));
                if ann.uncommitted {
                    println!("{}", color::red("pending uncommitted changes"));
                } else if ann.last_edit_revision != created_revision && ann.last_edited_at != 0 {
                    let ts = format_timestamp_local(ann.last_edited_at);
                    if ann.last_editor.is_empty() {
                        println!("{}", color::gray(&format!("Edited on {ts}")));
                    } else {
                        println!(
                            "{}",
                            color::gray(&format!("Edited by {} on {}", ann.last_editor, ts))
                        );
                    }
                }
                i += 1;
                continue;
            }
        }

        if in_comments {
            if line.trim() == "---" {
                // Flush buffered comment with attribution
                flush_comment_buf(
                    &mut comment_buf,
                    comment_attrs,
                    &mut comment_idx,
                    &mut comment_header_printed,
                );
                // Print separator
                println!("{}", color::gray("---"));
            } else {
                comment_buf.push(line);
            }
        } else {
            color::highlight_markdown(&format!("{line}\n"));
        }
        i += 1;
    }

    // Flush remaining comment buffer
    flush_comment_buf(
        &mut comment_buf,
        comment_attrs,
        &mut comment_idx,
        &mut comment_header_printed,
    );
}

fn flush_comment_buf(
    buf: &mut Vec<&str>,
    comment_attrs: &[CommentAttribution],
    comment_idx: &mut usize,
    header_printed: &mut bool,
) {
    if buf.is_empty() {
        return;
    }
    let text = buf.join("\n");
    let trimmed = text.trim();
    if trimmed.is_empty() {
        buf.clear();
        return;
    }

    // Print attribution header
    if let Some(attr) = comment_attrs.get(*comment_idx) {
        if attr.uncommitted {
            println!("{}", color::red("<not committed>"));
        } else {
            let ts = format_timestamp_local(attr.timestamp);
            if attr.author.is_empty() {
                println!("{}", color::gray(&format!("On {ts}")));
            } else {
                println!(
                    "{}{}",
                    color::gray(&format!("On {ts} by ")),
                    color::yellow(&attr.author),
                );
            }
        }
        println!();
        *header_printed = true;
        *comment_idx += 1;
    }

    color::highlight_markdown(&format!("{trimmed}\n"));
    buf.clear();
}

fn list_container_children(container: &Path) -> Result<Vec<String>> {
    let mut rows = Vec::new();
    for entry in fs::read_dir(container)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("md") {
            continue;
        }
        if path.file_name().and_then(|s| s.to_str()) == Some("_milestone.md") {
            continue;
        }
        if let Ok(child) = parse_doc(&path) {
            rows.push(format!("{} ({})", child.id, child.status));
        }
    }
    Ok(rows)
}
/// The field flags of `runes edit`.
struct FieldEdits {
    title: Option<String>,
    status: Option<String>,
    assignee: Option<String>,
    add_labels: Vec<String>,
    remove_labels: Vec<String>,
    milestone: Option<String>,
    add_relations: Vec<String>,
    remove_relations: Vec<String>,
    add_deps: Vec<String>,
    remove_deps: Vec<String>,
}

impl FieldEdits {
    fn any(&self) -> bool {
        self.title.is_some()
            || self.status.is_some()
            || self.assignee.is_some()
            || !self.add_labels.is_empty()
            || !self.remove_labels.is_empty()
            || self.milestone.is_some()
            || !self.add_relations.is_empty()
            || !self.remove_relations.is_empty()
            || !self.add_deps.is_empty()
            || !self.remove_deps.is_empty()
    }

    /// Every value a flag would write into the frontmatter, checked.
    fn check_values(&self) -> Result<()> {
        let one = |flag: &str, v: &Option<String>| match v {
            Some(v) => checks::field_value(flag, v),
            None => Ok(()),
        };
        one("--status", &self.status)?;
        one("--assignee", &self.assignee)?;
        one("--milestone", &self.milestone)?;
        for (flag, values) in [
            ("--label", &self.add_labels),
            ("--remove-label", &self.remove_labels),
            ("--relation", &self.add_relations),
            ("--remove-relation", &self.remove_relations),
            ("--dep", &self.add_deps),
            ("--remove-dep", &self.remove_deps),
        ] {
            for v in values {
                checks::field_value(flag, v)?;
            }
        }
        Ok(())
    }

    fn apply(
        &self,
        doc: &mut RuneDoc,
        store: &Store,
        user_cfg: &UserConfig,
        states: &StateConfig,
    ) -> Result<()> {
        self.check_values()?;
        let FieldEdits {
            title,
            status,
            assignee,
            add_labels,
            remove_labels,
            milestone,
            add_relations,
            remove_relations,
            add_deps,
            remove_deps,
        } = self;
        let doc = &mut *doc;
        if let Some(status_value) = status.clone() {
            doc.status = status_value;
            normalize_status(doc, states)?;
        }
        if let Some(assignee_value) = assignee.clone() {
            if assignee_value.eq_ignore_ascii_case("none") {
                doc.assignee = None;
            } else {
                let resolved = user_cfg
                    .resolve_user_alias(&assignee_value)
                    .unwrap_or(assignee_value);
                doc.assignee = Some(canonical_user_value(store, &resolved)?);
            }
        }
        for label in add_labels {
            if !doc.labels.iter().any(|l| l == label) {
                doc.labels.push(label.clone());
            }
        }
        for label in remove_labels {
            doc.labels.retain(|l| l != label);
        }
        if let Some(milestone_value) = milestone {
            if milestone_value == "none" {
                doc.milestone = None;
            } else {
                doc.milestone = Some(milestone_value.clone());
            }
        }
        let added = parse_relations(add_relations)?;
        for (kind, target) in added {
            if !doc.relations.iter().any(|(existing_kind, existing_id)| {
                existing_kind == &kind && existing_id == &target
            }) {
                doc.relations.push((kind, target));
            }
        }
        let removed = parse_relations(remove_relations)?;
        for (kind, target) in removed {
            doc.relations.retain(|(existing_kind, existing_id)| {
                existing_kind != &kind || existing_id != &target
            });
        }
        for dep in add_deps {
            if !doc.deps.iter().any(|d| d == dep) {
                doc.deps.push(dep.clone());
            }
        }
        for dep in remove_deps {
            doc.deps.retain(|d| d != dep);
        }
        if let Some(title_value) = title {
            if !title_value.is_empty() {
                doc.title = title_value.clone();
                doc.body = replace_title(&doc.body, title_value);
            }
        }
        Ok(())
    }
}

fn run_edit(args: EditArgs) -> Result<()> {
    let EditArgs {
        ids,
        title,
        status,
        assignee,
        add_labels,
        remove_labels,
        milestone,
        add_relations,
        remove_relations,
        add_deps,
        remove_deps,
        file,
        edit,
        no_commit,
        message,
    } = args;
    let fields = FieldEdits {
        title,
        status,
        assignee,
        add_labels,
        remove_labels,
        milestone,
        add_relations,
        remove_relations,
        add_deps,
        remove_deps,
    };
    if ids.len() > 1 {
        if file.is_some() || edit || !fields.any() {
            return Err(Error::new(
                "several ids take field flags only (no -e, no -f)",
            ));
        }
        if fields.title.is_some() {
            return Err(Error::new("--title takes one id"));
        }
        return run_bulk_edit(&ids, &fields, no_commit, message.as_deref());
    }
    let id = ids.into_iter().next().expect("one id");
    if let Some(title) = &fields.title {
        checks::title(title)?;
    }
    let (cfg, user_cfg, cwd) = load_context()?;
    // An edit that will be recorded needs an author: fail before writing
    // anything (e2e-migration M8).
    if !no_commit {
        resolve_commit_author(&user_cfg, None)?;
    }
    // Flag and file edits read, rewrite and record under the write lock; an
    // editor session must not hold it, and takes it to save (below).
    let (store, path, mut lock) = if edit {
        let (store, path) = resolve_rune_id(&cfg, &user_cfg, &cwd, &id)?;
        (store, path, None)
    } else {
        let (store, path, lock) = resolve_rune_locked(&cfg, &user_cfg, &cwd, &id)?;
        (store, path, Some(lock))
    };
    // The text the edit starts from, and the recorded state it was made
    // from (rn-ghj). A flag or file edit of a rune whose file holds a draft
    // that is not this command's is made on the recorded text, and the
    // draft stays a draft on top.
    let original_text = fs::read_to_string(&path)?;
    let started = if no_commit {
        None
    } else {
        saving::start(&store, &path)?
    };
    let draft_mode = !edit
        && started
            .as_ref()
            .is_some_and(|(base, disk)| *disk != base.text);
    let mut doc = match &started {
        Some((base, _)) if draft_mode => parse_doc_text(&base.text, &path)?,
        _ => parse_doc_text(&original_text, &path)?,
    };
    let original_doc = doc.clone();
    let original_title = doc.title.clone();
    let has_field_edits = fields.any();
    if file.is_some() && edit {
        return Err(Error::new("Cannot use both --file and --edit"));
    }
    if edit && has_field_edits {
        return Err(Error::new("Cannot mix field edits with --edit"));
    }
    // Load schema for validation
    let parsed_id = parse_full_id(&doc.id)?;
    let schema = load_schema(&store.path, Some(&parsed_id.project))?;
    let states = user_cfg.state_config()?;

    // --file first, then field flags on top: explicit flags win over the file's values
    let has_file = file.is_some();
    // Applying a kept draft (`-f` on a file in the drafts directory) is the
    // one edit that clears the rune's drafts; any other edit keeps them
    // (review M8: a refused session or a move's backup is the only copy).
    let recovers_draft = file.as_ref().is_some_and(|f| {
        drafts_root(&store.name).is_ok_and(|root| {
            let f = fs::canonicalize(f).unwrap_or_else(|_| f.clone());
            let root = fs::canonicalize(&root).unwrap_or(root);
            f.starts_with(root)
        })
    });
    if let Some(file_path) = file {
        let contents = read_file_input(&file_path)?;
        if has_frontmatter(&contents) {
            let mut input_doc = parse_input_doc(&contents, &file_path)?;
            if input_doc.id != doc.id {
                return Err(Error::new(format!(
                    "Frontmatter id '{}' does not match rune '{}'",
                    input_doc.id, doc.id
                )));
            }
            schema.validate_kind(&input_doc.kind)?;
            normalize_status(&mut input_doc, &states)?;
            schema.validate_custom_fields(&input_doc.kind, &input_doc.frontmatter_extra)?;
            doc = RuneDoc {
                path: doc.path,
                ..input_doc
            };
        } else {
            doc.body = contents;
        }
        let (body, effective_title) = ensure_title(&doc.body, &original_title);
        doc.body = body;
        doc.title = effective_title;
    }

    if has_field_edits {
        fields.apply(&mut doc, &store, &user_cfg, &states)?;
    }

    if has_field_edits || has_file {
        links::normalize_refs(&store, &mut doc);
        links::check_added(&store, Some(&original_doc), &doc)?;
        if !draft_mode {
            write_atomic(&path, render_doc(&doc))?;
        }
    } else if output::json() {
        return Err(Error::new(
            "an editor session cannot share --json output; pass field flags or -f",
        ));
    } else if edit || editor_available() {
        // Use a draft file for editor-based edits so we can validate before writing
        let original_content = render_doc(&original_doc);
        let tmp_path = draft_path(&store.name, &doc.id, &original_title, &original_content)?;
        fs::write(&tmp_path, &original_text)?;
        let session = DraftSession::open(&tmp_path)?;
        open_editor(&tmp_path)?;
        let mut edited_doc = parse_doc(&tmp_path)?;
        // Validate status after editor changes
        if let Err(e) = normalize_status(&mut edited_doc, &states) {
            eprintln!("error: {e}");
            eprintln!("Your edits are saved in: {}", tmp_path.display());
            eprintln!(
                "Fix and apply with: runes edit {} -f {}",
                id,
                tmp_path.display()
            );
            return Err(Error::new("Validation failed after editor edit"));
        }
        // Validate custom fields
        if let Err(e) =
            schema.validate_custom_fields(&edited_doc.kind, &edited_doc.frontmatter_extra)
        {
            eprintln!("error: {e}");
            eprintln!("Your edits are saved in: {}", tmp_path.display());
            eprintln!(
                "Fix and apply with: runes edit {} -f {}",
                id,
                tmp_path.display()
            );
            return Err(Error::new("Validation failed after editor edit"));
        }
        links::normalize_refs(&store, &mut edited_doc);
        if let Err(e) = links::check_added(&store, Some(&original_doc), &edited_doc) {
            eprintln!("error: {e}");
            eprintln!("Your edits are saved in: {}", tmp_path.display());
            eprintln!(
                "Fix and apply with: runes edit {} -f {}",
                id,
                tmp_path.display()
            );
            return Err(Error::new("Validation failed after editor edit"));
        }
        doc = edited_doc;
        let (body, effective_title) = ensure_title(&doc.body, &original_title);
        doc.body = body;
        doc.title = effective_title;
        // Save under the lock. A change recorded meanwhile is merged in
        // (rn-ghj, merge protocol v1), never reverted; a draft written to the
        // file meanwhile stays a draft on top.
        lock = Some(engine_for(&store)?.lock_write()?);
        let current = resolve_rune_id(&cfg, &user_cfg, &cwd, &id)
            .ok()
            .map(|(_, current)| current);
        let disk_now = current
            .as_ref()
            .and_then(|current| fs::read_to_string(current).ok());
        let unchanged = current.as_deref() == Some(path.as_path())
            && disk_now.as_deref() == Some(original_text.as_str())
            && match &started {
                Some((base, _)) => {
                    base.is_current(&*engine_for(&store)?, &store_rel(&store, &path))?
                }
                None => true,
            };
        if unchanged {
            write_atomic(&path, render_doc(&doc))?;
        } else {
            // Mergeable when the session started on the recorded text, or
            // its starting draft is still what the file holds.
            let mergeable = match (&started, &current, &disk_now) {
                (Some((base, _)), Some(_), Some(disk_now)) => {
                    !no_commit && (original_text == base.text || *disk_now == original_text)
                }
                _ => false,
            };
            if !mergeable {
                eprintln!(
                    "error: {id} changed while the editor was open; your edits were not applied"
                );
                eprintln!("Your edits are saved in: {}", tmp_path.display());
                eprintln!(
                    "Compare with `runes show {id}`, bring its changes into the draft, then apply with: runes edit {id} -f {}",
                    tmp_path.display()
                );
                return Err(Error::new("Rune changed while the editor was open"));
            }
            let (base, _) = started.as_ref().expect("mergeable");
            let current = current.expect("mergeable");
            let disk_now = disk_now.expect("mergeable");
            let base_now = runes_core::merge::Base::of(
                &*engine_for(&store)?,
                &store_rel(&store, &current),
            )?
            .ok_or_else(|| Error::new(format!("{id} is no longer recorded in this store")))?;
            let draft = (disk_now != base_now.text && disk_now != original_text)
                .then_some((disk_now.as_str(), &base_now));
            let snippets = edit_change_snippets(&original_doc, &doc);
            let msg = message
                .clone()
                .unwrap_or_else(|| build_commit_message("Update", &doc.id, &snippets));
            let saved = saving::save(
                &store,
                lock.as_ref().expect("held"),
                &user_cfg,
                &current,
                base,
                &render_doc(&doc),
                draft,
                &msg,
            )?;
            drop(session);
            let _ = fs::remove_file(&tmp_path);
            saving::report(&doc.id, &saved);
            // A title the merge settled cleanly renames the file now.
            if !saved.draft_kept && saved.conflicts.is_empty() {
                let final_path = reconcile_filename(&store, &current, &doc.id)?;
                if final_path != current {
                    maybe_commit(
                        &store,
                        false,
                        Some(&msg),
                        &msg,
                        &user_cfg,
                        std::slice::from_ref(&final_path),
                    )?;
                }
            }
            return Ok(());
        }
        // Clean up tmp file on success
        drop(session);
        let _ = fs::remove_file(&tmp_path);
    } else {
        return Err(Error::new("No edits specified and no editor available"));
    }
    let snippets = edit_change_snippets(&original_doc, &doc);
    let default_msg = build_commit_message("Update", &doc.id, &snippets);
    if draft_mode {
        // The file keeps its draft, so it keeps its name until the draft
        // is committed.
        let (base, disk) = started.as_ref().expect("draft mode");
        let saved = saving::save(
            &store,
            lock.as_ref().expect("held"),
            &user_cfg,
            &path,
            base,
            &render_doc(&doc),
            Some((disk, base)),
            message.as_deref().unwrap_or(&default_msg),
        )?;
        saving::report(&doc.id, &saved);
        if recovers_draft {
            prune_drafts_for_rune(&store.name, &doc.id);
        }
        if output::json() {
            return print_written(&store, &path, saved.change.is_some(), Some(&saved));
        }
        return Ok(());
    }
    let _lock = lock;
    let final_path = reconcile_filename(&store, &path, &doc.id)?;
    if recovers_draft {
        prune_drafts_for_rune(&store.name, &doc.id);
    }
    let committed = maybe_commit(
        &store,
        no_commit,
        message.as_deref(),
        &default_msg,
        &user_cfg,
        std::slice::from_ref(&final_path),
    )?;
    if output::json() {
        return print_written(&store, &final_path, committed, None);
    }
    Ok(())
}

/// `runes edit a b c --label x`: the field flags on each rune, recorded as
/// one change per rune, all in one transaction with one commit (rn-ghj).
/// A rune holding a draft that is not this command's is saved alone
/// through merge on save, so the draft stays a draft.
fn run_bulk_edit(
    ids: &[String],
    fields: &FieldEdits,
    no_commit: bool,
    message: Option<&str>,
) -> Result<()> {
    let (cfg, user_cfg, cwd) = load_context()?;
    if !no_commit {
        resolve_commit_author(&user_cfg, None)?;
    }
    let states = user_cfg.state_config()?;
    let mut by_store: Vec<(Store, Vec<String>)> = Vec::new();
    for id in ids {
        let (store, _) = resolve_store_and_id(&cfg, &user_cfg, &cwd, None, id)?;
        match by_store.iter_mut().find(|(s, _)| s.path == store.path) {
            Some((_, list)) => list.push(id.clone()),
            None => by_store.push((store, vec![id.clone()])),
        }
    }
    // Every rune's result is computed and checked first, under every
    // store's lock (taken in path order), and nothing is written until all
    // pass: a failure part way leaves no rune edited (review M5).
    by_store.sort_by(|a, b| a.0.path.cmp(&b.0.path));
    let mut planned = Vec::new();
    for (store, ids) in by_store {
        let lock = engine_for(&store)?.lock_write()?;
        let mut runes = Vec::new();
        for id in &ids {
            let (_, path) = resolve_rune_id(&cfg, &user_cfg, &cwd, id)?;
            let draft = if no_commit && message.is_none() {
                None
            } else {
                saving::draft(&store, &path)?
            };
            let text = match &draft {
                Some((base, _)) => base.text.clone(),
                None => fs::read_to_string(&path)?,
            };
            let mut doc = parse_doc_text(&text, &path)?;
            let original = doc.clone();
            fields.apply(&mut doc, &store, &user_cfg, &states)?;
            links::normalize_refs(&store, &mut doc);
            links::check_added(&store, Some(&original), &doc)?;
            let rendered = render_doc(&doc);
            runes.push((path, draft, text, doc.id.clone(), rendered));
        }
        planned.push((store, lock, runes));
    }
    let mut items = Vec::new();
    for (store, lock, runes) in planned {
        let mut plain = Vec::new();
        let mut saved_paths = Vec::new();
        for (path, draft, text, id, rendered) in runes {
            let default_msg = build_commit_message("Update", &id, &[]);
            match draft {
                Some((base, disk)) => {
                    let saved = saving::save(
                        &store,
                        &lock,
                        &user_cfg,
                        &path,
                        &base,
                        &rendered,
                        Some((&disk, &base)),
                        message.unwrap_or(&default_msg),
                    )?;
                    saving::report(&id, &saved);
                    saved_paths.push((path, saved.change.is_some()));
                }
                None => {
                    if rendered != text {
                        runes_core::write_atomic(&path, &rendered)?;
                    }
                    plain.push(path);
                }
            }
        }
        let default_msg = format!("Update {} runes", plain.len());
        // (No paths would mean every changed rune to `maybe_commit`.)
        let committed = !plain.is_empty()
            && maybe_commit(&store, no_commit, message, &default_msg, &user_cfg, &plain)?;
        drop(lock);
        for path in plain {
            items.push((store.clone(), path, committed));
        }
        for (path, committed) in saved_paths {
            items.push((store.clone(), path, committed));
        }
    }
    if output::json() {
        let mut list = Vec::new();
        for (store, path, committed) in items {
            let rel = store_rel(&store, &path);
            let mut row = output::summary_at(&store, &rel)?.unwrap_or(serde_json::json!({}));
            row["committed"] = serde_json::json!(committed);
            list.push(row);
        }
        output::all_items(list);
    }
    Ok(())
}

fn run_comment(args: CommentArgs) -> Result<()> {
    let CommentArgs {
        id,
        message,
        file,
        no_commit,
    } = args;
    let (cfg, user_cfg, cwd) = load_context()?;
    let (store, path) = resolve_rune_id(&cfg, &user_cfg, &cwd, &id)?;

    // Get comment text from -m, -f, or editor
    let comment_text = if let Some(msg) = message {
        msg
    } else if let Some(file_path) = file {
        if file_path == Path::new("-") {
            read_from_stdin()?
        } else {
            fs::read_to_string(&file_path)?
        }
    } else if editor_available() && !output::json() {
        // Only to name the draft; the rune is read again under the lock.
        let doc = parse_doc(&path)?;
        let tmp_path = draft_path(&store.name, &doc.id, &format!("comment {}", doc.title), "")?;
        fs::write(&tmp_path, "")?;
        let session = DraftSession::open(&tmp_path)?;
        open_editor(&tmp_path)?;
        let text = fs::read_to_string(&tmp_path)?;
        drop(session);
        let _ = fs::remove_file(&tmp_path);
        if text.trim().is_empty() {
            return Err(Error::new("Empty comment, aborting"));
        }
        text
    } else {
        return Err(Error::new(
            "No comment provided. Use -m <message> or -f <file>, or run from a terminal.",
        ));
    };

    let comment_text = comment_text.trim_end().to_string();

    // Read, rewrite and record the rune under the write lock (never across
    // the editor above), so a concurrent writer's comment is not lost.
    let (store, path, lock) = resolve_rune_locked(&cfg, &user_cfg, &cwd, &id)?;
    // A draft on disk that is not this command's stays a draft (rn-ghj):
    // the comment is made on the recorded text and the draft folded on top.
    let started = if no_commit {
        None
    } else {
        saving::start(&store, &path)?.filter(|(base, disk)| *disk != base.text)
    };
    let mut doc = match &started {
        Some((base, _)) => parse_doc_text(&base.text, &path)?,
        None => parse_doc(&path)?,
    };

    // Find or create the Comments section in the body: the `## Comments`
    // heading the merge resolver also orders (e2e retest N2).
    let body = &doc.body;
    let comments_heading_pos = runes_core::merge::comments_heading(body.lines());

    let lines: Vec<&str> = body.lines().collect();
    let mut new_body = String::new();

    if let Some(pos) = comments_heading_pos {
        // The section ends at the next `#` or `##` heading outside a code
        // fence, or at EOF.
        let mut section_end = lines.len();
        let mut fenced = false;
        for (i, line) in lines.iter().enumerate().skip(pos + 1) {
            let trimmed = line.trim_start();
            if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
                fenced = !fenced;
            }
            if !fenced && (line.starts_with("# ") || line.starts_with("## ")) {
                section_end = i;
                break;
            }
        }

        // Build new body: lines before section_end, then append comment, then rest
        for line in &lines[..section_end] {
            new_body.push_str(line);
            new_body.push('\n');
        }

        // Check if there's existing content in the section (non-empty lines after heading)
        let has_existing_content = lines[(pos + 1)..section_end]
            .iter()
            .any(|l| !l.trim().is_empty());

        if has_existing_content {
            // Separate from previous comment with horizontal rule
            new_body.push_str("\n---\n\n");
        } else {
            new_body.push('\n');
        }
        new_body.push_str(&comment_text);
        new_body.push('\n');

        // Append remaining lines after the section
        if section_end < lines.len() {
            new_body.push('\n');
            for line in &lines[section_end..] {
                new_body.push_str(line);
                new_body.push('\n');
            }
        }
    } else {
        // No Comments heading found — append one at the end
        new_body.push_str(body.trim_end());
        new_body.push_str("\n\n## Comments\n\n");
        new_body.push_str(&comment_text);
        new_body.push('\n');
    }

    doc.body = new_body;
    let default_msg = build_commit_message("Comment on", &doc.id, &[]);
    let (committed, saved) = match &started {
        Some((base, disk)) => {
            let saved = saving::save(
                &store,
                &lock,
                &user_cfg,
                &path,
                base,
                &render_doc(&doc),
                Some((disk, base)),
                &default_msg,
            )?;
            saving::report(&doc.id, &saved);
            (saved.change.is_some(), Some(saved))
        }
        None => {
            write_atomic(&path, render_doc(&doc))?;
            let committed = maybe_commit(
                &store,
                no_commit,
                None,
                &default_msg,
                &user_cfg,
                std::slice::from_ref(&path),
            )?;
            (committed, None)
        }
    };
    if output::json() {
        return print_written(&store, &path, committed, saved.as_ref());
    }
    Ok(())
}

fn run_commit(args: CommitArgs) -> Result<()> {
    let CommitArgs {
        targets,
        store: store_flag,
        project: project_flag,
        message,
        author,
    } = args;
    let (cfg, user_cfg, cwd) = load_context()?;

    // Determine scope: specific rune, project directory, or entire store
    let (store, paths, scope_label) = if !targets.is_empty() {
        // `runes commit <id>...` → just those rune files, one change each
        let mut store = None;
        let mut paths = Vec::new();
        let mut ids = Vec::new();
        for rune_id in &targets {
            let (s, doc_path) = match resolve_rune_id(&cfg, &user_cfg, &cwd, rune_id) {
                Ok(found) => found,
                Err(err) => {
                    return Err(removed_by_hand(&cfg, &user_cfg, &cwd, rune_id)?.unwrap_or(err))
                }
            };
            if store
                .as_ref()
                .is_some_and(|first: &Store| first.name != s.name)
            {
                return Err(Error::new("Commit runes of one store at a time"));
            }
            let rel = doc_path
                .strip_prefix(&s.path)
                .map_err(|e| Error::new(e.to_string()))?
                .to_path_buf();
            ids.push(layout::path_id(&rel).unwrap_or_else(|| rune_id.clone()));
            paths.push(rel);
            store = Some(s);
        }
        let store = store.ok_or_else(|| Error::new("no rune to commit"))?;
        (store, paths, ids.join(", "))
    } else if let Some(store_name) = &store_flag {
        // `runes commit --store <name>` → every changed rune in the store
        let s = resolve_store_with_context(&cfg, &user_cfg, &cwd, Some(store_name))?;
        let label = s.name.clone();
        (s, Vec::new(), label)
    } else if let Some(proj) = &project_flag {
        // `runes commit --project <name>` → every changed rune in the project
        let s = resolve_store_with_context(&cfg, &user_cfg, &cwd, None)?;
        (s, vec![PathBuf::from(proj)], proj.clone())
    } else {
        // `runes commit` (no args) → commit default store's default project
        let s = resolve_store_with_context(&cfg, &user_cfg, &cwd, None)?;
        if let Some(default_spec) = user_cfg.default_project.as_deref() {
            // default_project may be "store:project" or just "project"
            let project_name = if default_spec.contains(':') {
                default_spec.split(':').nth(1).unwrap_or(default_spec)
            } else {
                default_spec
            };
            (
                s,
                vec![PathBuf::from(project_name)],
                project_name.to_string(),
            )
        } else {
            // No default project — every changed rune in the store
            let label = s.name.clone();
            (s, Vec::new(), label)
        }
    };

    let msg = message.unwrap_or_else(|| format!("Record changes for {scope_label}"));
    let author = resolve_commit_author(&user_cfg, author.as_deref())?;
    // A single rune names its file; a project or store scope records what
    // changed under it.
    let Committed {
        reassigned,
        skipped,
        recorded,
    } = match (targets.is_empty(), paths.first()) {
        (true, Some(dir)) => {
            let dir = dir.clone();
            commit_scope(&store, &[], Some(&dir), &msg, &author, true)?
        }
        _ => commit_scope(&store, &paths, None, &msg, &author, true)?,
    };
    // A rune named on the command line that was not recorded is an error.
    if !targets.is_empty() && !skipped.is_empty() {
        return Err(Error::new(format!(
            "Not recorded: {}",
            skipped
                .iter()
                .map(|s| format!("{}: {}", s.path.display(), s.reason))
                .collect::<Vec<_>>()
                .join("; ")
        )));
    }
    if output::json() {
        output::object(serde_json::json!({
            "store": store.name,
            "scope": scope_label,
            "committed": recorded > 0,
            "recorded": recorded,
            "reassigned": reassigned
                .iter()
                .map(|(from, to)| serde_json::json!({ "from": from, "to": to }))
                .collect::<Vec<_>>(),
            "skipped": skipped.iter().map(screen::Skipped::json).collect::<Vec<_>>(),
        }));
    } else if recorded == 0 {
        println!("Nothing to commit in {}", store.name);
    } else {
        println!("Committed changes in {}", store.name);
    }
    Ok(())
}
/// The directory a child of `full_id` goes in: a milestone's container, or
/// the directory a plain rune sits in.
fn find_container_dir(store: &Store, full_id: &str) -> Result<PathBuf> {
    let path = resolve_full_id(store, full_id)
        .map_err(|_| Error::new(format!("--parent '{full_id}': no milestone with that id")))?;
    if path.file_name().and_then(|n| n.to_str()) != Some(layout::MILESTONE_FILE) {
        return Err(Error::new(format!(
            "--parent '{full_id}' is not a milestone: --parent places a rune inside a milestone. \
             To link to another rune use --dep {full_id} or --relation <kind>:{full_id}"
        )));
    }
    path.parent()
        .map(Path::to_path_buf)
        .ok_or_else(|| Error::new("Invalid container path"))
}
fn move_rune(
    from_store: &Store,
    to_store: &Store,
    source_path: &Path,
    to_project: &str,
    to_parent: Option<&str>,
) -> Result<PathBuf> {
    let source_doc = parse_doc(source_path)?;
    engine::pause_point("move-read");
    let parsed = parse_full_id(&source_doc.id)?;
    let file_name = source_path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| Error::new("Invalid source filename"))?
        .to_string();
    // A rune never changes bucket inside its project; into another project
    // it goes to that project's latest bucket (rn-ypb).
    let same_project = from_store.name == to_store.name && parsed.project == to_project;
    let target_parent = if let Some(container_id) = to_parent {
        find_container_dir(to_store, container_id)?
    } else if same_project {
        let dir = source_path
            .parent()
            .ok_or_else(|| Error::new("Invalid source path"))?;
        let in_container = dir
            .file_name()
            .is_some_and(|n| n.to_string_lossy().contains("--"));
        match dir.parent() {
            Some(bucket) if in_container => bucket.to_path_buf(),
            _ => dir.to_path_buf(),
        }
    } else {
        placement_dir(to_store, to_project)?
    };
    ensure_dir(&target_parent)?;
    let target_path = target_parent.join(&file_name);
    let mut target_doc = source_doc.clone();
    if parsed.project != to_project {
        target_doc.id = format!("{to_project}-{}", parsed.short);
    }

    if from_store.name == to_store.name {
        // A native move keeps the rune's history; the id may change with it.
        if source_path != target_path {
            move_in_store(from_store, source_path, &target_path)?;
        }
        write_atomic(&target_path, render_doc(&target_doc))?;
    } else {
        write_atomic(&target_path, render_doc(&target_doc))?;
        // The source store keeps a tombstone, never a recorded file
        // deletion: a deletion concurrent with an edit elsewhere renders by
        // apply order (review M2, docs/merge-protocol.md).
        let mut tombstone = source_doc.clone();
        tombstone.archived = true;
        tombstone.deleted = true;
        write_atomic(source_path, render_doc(&tombstone))?;
    }
    if !output::json() {
        println!("Moved {}", target_doc.id);
    }
    Ok(target_path)
}
fn run_move(args: MoveArgs) -> Result<()> {
    let MoveArgs {
        id,
        target_project,
        parent,
        no_commit,
        message,
    } = args;
    let (cfg, user_cfg, cwd) = load_context()?;
    let (to_store, project) =
        resolve_store_and_project_required(&cfg, &user_cfg, &cwd, None, &target_project)?;
    // Both stores' locks, in path order, so two moves in opposite
    // directions cannot deadlock.
    let (from_store, _) = resolve_rune_id(&cfg, &user_cfg, &cwd, &id)?;
    let mut roots = vec![from_store.clone(), to_store.clone()];
    roots.sort_by(|a, b| a.path.cmp(&b.path));
    roots.dedup_by(|a, b| a.path == b.path);
    let _locks = roots
        .iter()
        .map(|store| engine_for(store)?.lock_write())
        .collect::<Result<Vec<_>>>()?;
    let (from_store, source_path) = resolve_rune_id(&cfg, &user_cfg, &cwd, &id)?;
    let source_doc = parse_doc(&source_path)?;
    if source_doc.deleted {
        return Err(Error::new(format!(
            "{} was deleted; a tombstone does not move",
            source_doc.id
        )));
    }
    // A draft that is not this command's follows the file (rn-ghj): the
    // move records the recorded text, then the draft is folded on top at
    // the new path, unrecorded. Until then a copy waits in the drafts
    // directory, so a crash cannot lose it.
    let draft = if no_commit && message.is_none() {
        None
    } else {
        saving::draft(&from_store, &source_path)?
    };
    let backup = match &draft {
        Some((base, disk)) => {
            let backup = draft_path(&from_store.name, &source_doc.id, &source_doc.title, disk)?;
            write_atomic(&backup, disk)?;
            write_atomic(&source_path, &base.text)?;
            Some(backup)
        }
        None => None,
    };
    let target_path = move_rune(
        &from_store,
        &to_store,
        &source_path,
        &project,
        parent.as_deref(),
    )?;
    let move_msg = format!("Move {} to {project}", source_doc.id);
    let new_id = parse_doc(&target_path)?.id;
    // References to the old id follow it (rn-7up), in the move's change.
    let (committed, rewritten) = if from_store.name == to_store.name {
        let rewritten = moves::rewrite_refs(&from_store, &source_doc.id, &new_id)?;
        let committed = moves::record_move(
            &from_store,
            no_commit,
            message.as_deref(),
            &move_msg,
            &user_cfg,
            std::slice::from_ref(&target_path),
            &rewritten,
        )?;
        (committed, rewritten)
    } else {
        let move_in_msg = format!("Move in {} from {}", source_doc.id, from_store.name);
        maybe_commit(
            &to_store,
            no_commit,
            message.as_deref(),
            &move_in_msg,
            &user_cfg,
            std::slice::from_ref(&target_path),
        )?;
        // The source store's references name the rune in its new store.
        let rewritten = moves::rewrite_refs(
            &from_store,
            &source_doc.id,
            &format!("{}:{new_id}", to_store.name),
        )?;
        let default_from_msg = format!("Move out {} to {}", source_doc.id, to_store.name);
        let committed = moves::record_move(
            &from_store,
            no_commit,
            message.as_deref(),
            &default_from_msg,
            &user_cfg,
            &[source_path],
            &rewritten,
        )?;
        (committed, rewritten)
    };
    let mut saved = None;
    if let (Some((base, disk)), Some(backup)) = (draft, backup) {
        if from_store.name == to_store.name {
            let lock = engine_for(&to_store)?.lock_write()?;
            let folded = saving::fold(&to_store, &lock, &target_path, &disk, &base)?;
            saving::report(&new_id, &folded);
            saved = Some(folded);
        } else {
            // A new file in the other store: the draft, under its new id,
            // is an unrecorded edit of what the move recorded there.
            let mut doc = parse_doc_text(&disk, &target_path)?;
            doc.id = new_id.clone();
            write_atomic(&target_path, render_doc(&doc))?;
            cache::refresh(&to_store, &[store_rel(&to_store, &target_path)], None)?;
        }
        let _ = fs::remove_file(backup);
    }
    if output::json() {
        let rel = target_path
            .strip_prefix(&to_store.path)
            .unwrap_or(&target_path);
        return output::written(
            &to_store,
            rel,
            committed,
            serde_json::json!({
                "previousId": source_doc.id,
                "rewritten": rewritten.ids(),
                "merge": saving::json(saved.as_ref()),
            }),
        );
    }
    let rewritten_ids = rewritten.ids();
    if !rewritten_ids.is_empty() {
        println!("Rewrote references in {}", rewritten_ids.join(", "));
    }
    Ok(())
}
fn run_archive(args: ArchiveArgs) -> Result<()> {
    let ArchiveArgs {
        id,
        no_commit,
        message,
    } = args;
    let (cfg, user_cfg, cwd) = load_context()?;
    let (store, path, lock) = resolve_rune_locked(&cfg, &user_cfg, &cwd, &id)?;
    let doc = parse_doc(&path)?;
    let default_msg = format!("Archive {}", doc.id);
    let (committed, saved) = rewrite_runes(
        &store,
        &lock,
        &user_cfg,
        &family(&path)?,
        no_commit,
        message.as_deref(),
        &default_msg,
        &|each| !std::mem::replace(&mut each.archived, true),
    )?;
    if output::json() {
        return print_written(&store, &path, committed, saved.as_ref());
    }
    Ok(())
}

/// The rune at `source_path` and, for a milestone, its children: what
/// archive and delete act on together (a rune never changes directory,
/// rn-ypb).
fn family(source_path: &Path) -> Result<Vec<PathBuf>> {
    let mut paths = vec![source_path.to_path_buf()];
    if source_path.file_name().and_then(|s| s.to_str()) == Some(layout::MILESTONE_FILE) {
        let container = source_path
            .parent()
            .ok_or_else(|| Error::new("Invalid milestone container path"))?;
        for entry in fs::read_dir(container)? {
            let path = entry?.path();
            if path != source_path && path.extension().is_some_and(|e| e == "md") {
                paths.push(path);
            }
        }
    }
    Ok(paths)
}

/// Rewrite the runes at `paths` (absolute) with `change` (which says
/// whether it changed the doc) and record them as one change, or leave them
/// unrecorded with `--no-commit`. A file holding a draft that is not this
/// command's (rn-ghj) is changed from its recorded text and saved alone
/// through merge on save: the command's edit is recorded, the draft folded
/// on top and left unrecorded. Returns whether anything was recorded, and
/// the save of the first file if it went through merge on save.
#[allow(clippy::too_many_arguments)]
fn rewrite_runes(
    store: &Store,
    lock: &engine::WriteLock,
    user_cfg: &UserConfig,
    paths: &[PathBuf],
    no_commit: bool,
    message: Option<&str>,
    default_msg: &str,
    change: &dyn Fn(&mut RuneDoc) -> bool,
) -> Result<(bool, Option<runes_core::merge::Saved>)> {
    let mut plain = Vec::new();
    let mut first_saved = None;
    let mut recorded = false;
    for (i, path) in paths.iter().enumerate() {
        let draft = if no_commit && message.is_none() {
            None
        } else {
            saving::draft(store, path)?
        };
        match draft {
            Some((base, disk)) => {
                let mut doc = parse_doc_text(&base.text, path)?;
                if !change(&mut doc) {
                    continue;
                }
                let saved = saving::save(
                    store,
                    lock,
                    user_cfg,
                    path,
                    &base,
                    &render_doc(&doc),
                    Some((&disk, &base)),
                    message.unwrap_or(default_msg),
                )?;
                saving::report(&doc.id, &saved);
                recorded |= saved.change.is_some();
                if i == 0 {
                    first_saved = Some(saved);
                }
            }
            None => {
                let mut doc = parse_doc(path)?;
                if change(&mut doc) {
                    write_atomic(path, render_doc(&doc))?;
                }
                plain.push(path.clone());
            }
        }
    }
    if !plain.is_empty() {
        recorded |= maybe_commit(store, no_commit, message, default_msg, user_cfg, &plain)?;
    }
    Ok((recorded, first_saved))
}
fn run_delete(args: DeleteArgs) -> Result<()> {
    let DeleteArgs {
        id,
        force,
        no_commit,
        message,
    } = args;
    let (cfg, user_cfg, cwd) = load_context()?;
    let (store, path, lock) = resolve_rune_locked(&cfg, &user_cfg, &cwd, &id)?;
    let rel_path = path
        .strip_prefix(&store.path)
        .map_err(|e| Error::new(e.to_string()))?;
    // A never-committed rune is just a draft file: discarding it destroys no
    // history, so it needs neither --force nor a commit to record the removal.
    let committed = engine_for(&store)?.is_tracked(rel_path)?;
    if committed && !force {
        return Err(Error::new(format!(
            "{id} is recorded: `runes delete {id} --force` turns it into a tombstone (archived and deleted, its id kept; there is no purge)"
        )));
    }
    let (doc, recorded) = if committed {
        // A tombstone (rn-zzo, merge protocol v1): the archived flag plus
        // `deleted #true`, recorded as an edit. Deleting the file instead
        // would conflict with concurrent edits in a way Pijul renders by
        // apply order (docs/merge-protocol.md). Scoped to what this delete
        // wrote; a draft that is not its own stays a draft (rn-ghj).
        let doc = parse_doc(&path)?;
        let default_msg = format!("Delete {}", doc.id);
        let (recorded, _) = rewrite_runes(
            &store,
            &lock,
            &user_cfg,
            &family(&path)?,
            no_commit,
            message.as_deref(),
            &default_msg,
            &|each| {
                let archived = !std::mem::replace(&mut each.archived, true);
                let deleted = !std::mem::replace(&mut each.deleted, true);
                archived || deleted
            },
        )?;
        if !output::json() {
            println!("Deleted {}", doc.id);
        }
        (doc, recorded)
    } else {
        let (doc, removed) = delete_rune(&store, &path)?;
        cache::refresh(&store, &store_relative(&store, &removed), None)?;
        (doc, false)
    };
    if output::json() {
        output::object(serde_json::json!({
            "id": doc.id,
            "store": store.name,
            "path": path.display().to_string(),
            "relPath": rel_path.display().to_string(),
            "deleted": true,
            "tombstone": committed,
            "committed": recorded,
        }));
    }
    Ok(())
}

/// Delete a rune, returning its doc and the path removed — a milestone takes
/// its whole container with it. Recording a missing tracked path records its
/// deletion.
fn delete_rune(store: &Store, source_path: &Path) -> Result<(RuneDoc, Vec<PathBuf>)> {
    let doc = parse_doc(source_path)?;
    let removed = if doc.kind == "milestone" {
        let container = source_path
            .parent()
            .ok_or_else(|| Error::new("Invalid container path"))?;
        fs::remove_dir_all(container)?;
        container.to_path_buf()
    } else {
        fs::remove_file(source_path)?;
        source_path.to_path_buf()
    };
    let _ = store;
    if !output::json() {
        println!("Deleted {}", doc.id);
    }
    Ok((doc, vec![removed]))
}
fn rune_id_from_path(file_path: &str) -> Option<String> {
    layout::path_id(Path::new(file_path))
}

fn description_line_for_id<'a>(description: &'a str, id: &str) -> &'a str {
    for line in description.lines() {
        if line.contains(id) {
            return line.trim();
        }
    }
    description.lines().next().unwrap_or("").trim()
}

/// A commit that passed the log filters, plus every rune it touched.
/// `--limit` counts these commits, so text and JSON agree even when one commit
/// expands into several rune rows.
struct MatchedEntry {
    revision: String,
    timestamp: i64,
    author: String,
    author_email: String,
    agent: Option<String>,
    verification: authors::LazyVerification,
    description: String,
    rune_ids: Vec<String>,
}

/// Filters `entries` and stops at the newest `limit` matching commits.
fn match_log_entries(
    entries: &[LogEntry],
    rune_filter: Option<&str>,
    project_filter: Option<&str>,
    author_filter: Option<&str>,
    limit: usize,
) -> Vec<MatchedEntry> {
    let project_prefix = project_filter.map(|p| format!("{p}-"));
    let mut matched = Vec::new();
    for entry in entries {
        if matched.len() >= limit {
            break;
        }
        if let Some(author) = author_filter {
            let matches = entry.author.eq_ignore_ascii_case(author)
                || entry.author_email.eq_ignore_ascii_case(author)
                || entry.identity().matches_name(author)
                || entry
                    .agent
                    .as_deref()
                    .is_some_and(|agent| agent.eq_ignore_ascii_case(author));
            if !matches {
                continue;
            }
        }
        // Derive rune IDs from changed files; sorted so rows are stable across runs.
        let mut rune_ids: Vec<String> = entry
            .changed_files
            .iter()
            .filter_map(|f| rune_id_from_path(f))
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();
        rune_ids.sort();

        let scoped = rune_filter.is_some() || project_prefix.is_some();
        if scoped {
            let hit = rune_ids.iter().any(|rid| match rune_filter {
                Some(filter_id) => rid == filter_id,
                None => rid.starts_with(project_prefix.as_deref().unwrap_or_default()),
            });
            if !hit {
                continue;
            }
        }
        matched.push(MatchedEntry {
            revision: entry.revision.clone(),
            timestamp: entry.timestamp,
            author: entry.author.clone(),
            author_email: entry.author_email.clone(),
            agent: entry.agent.clone(),
            verification: entry.verification.clone(),
            description: entry.description.clone(),
            rune_ids,
        });
    }
    matched
}

/// Walks history in batches that double until `limit` commits match or the walk
/// hits the root, so a filtered log never materializes all of history up front.
fn collect_matching_entries<F>(
    mut walk: F,
    rune_filter: Option<&str>,
    project_filter: Option<&str>,
    author_filter: Option<&str>,
    limit: usize,
) -> Result<Vec<MatchedEntry>>
where
    F: FnMut(usize) -> Result<Vec<LogEntry>>,
{
    if limit == 0 {
        return Ok(Vec::new());
    }
    let mut walk_limit = limit;
    loop {
        let entries = walk(walk_limit)?;
        // A short batch means the walk hit the root: growing it further finds nothing.
        let exhausted = entries.len() < walk_limit;
        let matched =
            match_log_entries(&entries, rune_filter, project_filter, author_filter, limit);
        if exhausted || matched.len() >= limit {
            return Ok(matched);
        }
        walk_limit = walk_limit.saturating_mul(2);
    }
}

fn collect_log_entries(
    store: &Store,
    rune_path: Option<&Path>,
    rune_filter: Option<&str>,
    project_filter: Option<&str>,
    author_filter: Option<&str>,
    limit: usize,
) -> Result<Vec<MatchedEntry>> {
    // A tracked rune walks its own history (cost grows with the rune's
    // changes); a deleted one is found by walking the store's log.
    if let Some(rel) = rune_path {
        return collect_matching_entries(
            |walk_limit| file_rich_log(store, rel, walk_limit),
            rune_filter,
            project_filter,
            author_filter,
            limit,
        );
    }
    collect_matching_entries(
        |walk_limit| rich_log(store, walk_limit),
        rune_filter,
        project_filter,
        author_filter,
        limit,
    )
}

/// `log --json`: the envelope of one item per commit, `limit` as asked.
fn print_log_entries_json(store: &Store, entries: &[MatchedEntry], limit: usize) -> Result<()> {
    let engine = engine_for(store)?;
    let items: Vec<_> = entries
        .iter()
        .map(|entry| {
            let mut item = runes_core::view::log_entry(
                &entry.revision,
                entry.timestamp,
                &runes_core::authorship::Attribution {
                    name: entry.author.clone(),
                    email: entry.author_email.clone(),
                    agent: entry.agent.clone(),
                },
                entry.verification.get(),
                &entry.description,
                &entry.rune_ids,
            );
            item["superseded"] = serde_json::json!(if runes_core::view::is_authority_resolution(
                &entry.description
            ) {
                change_superseded(&engine, &entry.revision)?
            } else {
                Vec::new()
            });
            Ok(item)
        })
        .collect::<Result<_>>()?;
    let total = items.len();
    output::items(items, total, 0, Some(limit));
    Ok(())
}

fn format_log_entries(
    entries: &[MatchedEntry],
    rune_filter: Option<&str>,
    project_filter: Option<&str>,
    display: &UserDisplay,
) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    let project_prefix = project_filter.map(|p| format!("{p}-"));
    for entry in entries {
        let short_rev = &entry.revision[..entry.revision.len().min(12)];
        let ts = output::local_time(entry.timestamp);
        let rev_colored = color::gray(short_rev);
        let ts_colored = color::teal(&ts);
        let author_colored = color::yellow(&format!(
            "{}{}",
            authors::render(
                display,
                &entry.author,
                &entry.author_email,
                entry.agent.as_deref(),
            ),
            entry.verification.get().marker()
        ));

        if entry.rune_ids.is_empty() {
            let desc = entry.description.lines().next().unwrap_or("").trim();
            let _ = writeln!(out, "{rev_colored}  {ts_colored}  {author_colored}  {desc}");
            continue;
        }

        // Every matching rune of a counted commit gets a row.
        for rune_id in &entry.rune_ids {
            if let Some(filter_id) = rune_filter {
                if rune_id != filter_id {
                    continue;
                }
            } else if let Some(ref prefix) = project_prefix {
                if !rune_id.starts_with(prefix.as_str()) {
                    continue;
                }
            }
            let desc = description_line_for_id(&entry.description, rune_id);
            let id_colored = color::colored_id(rune_id);
            let _ = writeln!(
                out,
                "{rev_colored}  {ts_colored}  {author_colored}  {id_colored}  {desc}"
            );
        }
    }
    out
}

/// The `## ` heading that holds 1-based line `line` of `text`.
fn section_of_line(text: &str, line: usize) -> Option<&str> {
    text.lines()
        .take(line.max(1))
        .filter(|l| l.starts_with("## "))
        .last()
        .map(str::trim_end)
}

/// A hunk as unified-diff lines.
fn hunk_lines(hunk: &engine::DiffHunk) -> Vec<String> {
    let mut out = vec![format!(
        "@@ -{},{} +{},{} @@",
        hunk.old_start, hunk.old_lines, hunk.new_start, hunk.new_lines
    )];
    for line in &hunk.lines {
        out.push(match line {
            engine::DiffLine::Context(t) => format!(" {t}"),
            engine::DiffLine::Removed(t) => format!("-{t}"),
            engine::DiffLine::Added(t) => format!("+{t}"),
        });
    }
    out
}

fn run_log(args: LogArgs) -> Result<()> {
    let LogArgs {
        id,
        project,
        limit,
        section,
        changed_by,
        no_pager,
        all,
    } = args;
    let json = output::json();
    let limit = limit.unwrap_or(50);
    let (cfg, user_cfg, cwd) = load_context()?;

    // Resolve scope: a specific rune (positional), a project (--project), all (--all),
    // or the default project (no args). Clap enforces mutual exclusion.
    let (rune_filter, project_filter) = match (&id, &project) {
        (Some(spec), _) => {
            let (_, id_part) = split_store_prefix(spec);
            if id_part.is_empty() {
                return Err(Error::new("ID may not be empty"));
            }
            let resolved = if id_part.contains('-') {
                // Full form (project-shortid): no FS lookup, so deleted runes still work.
                let (_, full) = resolve_store_and_id(&cfg, &user_cfg, &cwd, None, spec)?;
                full
            } else {
                // Bare shortid: scan filesystem to recover the project.
                let (_, path) = resolve_rune_id(&cfg, &user_cfg, &cwd, spec)?;
                parse_doc(&path)?.id
            };
            (Some(resolved), None)
        }
        (None, Some(proj)) => {
            let (_, proj_name) = split_store_prefix(proj);
            (None, Some(proj_name.to_string()))
        }
        (None, None) if all => (None, None),
        (None, None) => {
            // Use default project if configured
            let proj = user_cfg
                .default_project
                .as_ref()
                .map(|spec| {
                    let (_, proj_name) = split_store_prefix(spec);
                    proj_name.to_string()
                })
                .filter(|p| !p.is_empty());
            (None, proj)
        }
    };

    // Section filter requires a rune ID
    if section.is_some() && rune_filter.is_none() {
        return Err(Error::new(
            "--section requires a rune ID (e.g. proj:shortid)",
        ));
    }

    // If section is specified, use the section-diff logic
    if let (Some(rune_id), Some(section_raw)) = (&rune_filter, section) {
        let (store, path) = resolve_rune_id(&cfg, &user_cfg, &cwd, rune_id)?;
        let rel_path = path
            .strip_prefix(&store.path)
            .map_err(|e| Error::new(e.to_string()))?;
        let marker = if section_raw.starts_with('#') {
            section_raw
        } else {
            format!("## {section_raw}")
        };
        // Each change's diff of the rune; a change is listed when one of its
        // hunks sits in the section.
        let versions = engine_for(&store)?.file_versions(rel_path, limit)?;
        let mut printed = 0usize;
        let mut items = Vec::new();
        for (i, (info, after)) in versions.iter().enumerate() {
            let before = versions.get(i + 1).and_then(|(_, text)| text.clone());
            let diff = engine::FileDiff::new(rel_path, before, after.clone());
            let after_text = after.clone().unwrap_or_default();
            let hits = diff.hunks.iter().any(|hunk| {
                section_of_line(&after_text, hunk.new_start) == Some(marker.as_str())
                    || hunk_lines(hunk).iter().any(|l| l.contains(&marker))
            });
            if hits && json {
                items.push(serde_json::json!({
                    "revision": info.hash.to_string(),
                    "time": output::time(Some(info.timestamp)),
                    "message": info.message.trim_end(),
                    "diff": diff.hunks.iter().flat_map(hunk_lines).collect::<Vec<_>>(),
                }));
            } else if hits {
                println!("Change {}", info.hash);
                println!("{}", info.message.lines().next().unwrap_or(""));
                for line in diff.hunks.iter().flat_map(hunk_lines).take(30) {
                    println!("{line}");
                }
                println!();
                printed += 1;
            }
        }
        if json {
            let total = items.len();
            output::items(items, total, 0, Some(limit));
        } else if printed == 0 {
            println!("No matching section edits found for '{marker}'");
        }
        return Ok(());
    }

    // Rich log: filtered by project, rune, or all
    let store = resolve_store_with_context(&cfg, &user_cfg, &cwd, None)?;
    // Filter, then limit: capping the walk at `limit` raw commits would hide runes
    // whose changes are older than that, so the walk grows until `limit` commits match.
    let rune_path = match &id {
        Some(spec) if rune_filter.is_some() => resolve_rune_id(&cfg, &user_cfg, &cwd, spec)
            .ok()
            .filter(|(rune_store, _)| rune_store.name == store.name)
            .and_then(|(_, path)| path.strip_prefix(&store.path).ok().map(Path::to_path_buf))
            .filter(|rel| {
                engine_for(&store)
                    .and_then(|e| e.is_tracked(rel))
                    .unwrap_or(false)
            }),
        _ => None,
    };
    let entries = collect_log_entries(
        &store,
        rune_path.as_deref(),
        rune_filter.as_deref(),
        project_filter.as_deref(),
        changed_by.as_deref(),
        limit,
    )?;
    if json {
        print_log_entries_json(&store, &entries, limit)?;
    } else {
        let display = user_display(&user_cfg, &store)?;
        let output = format_log_entries(
            &entries,
            rune_filter.as_deref(),
            project_filter.as_deref(),
            &display,
        );
        if output.is_empty() {
            println!("No matching changes found.");
        } else {
            color::print_with_pager(&output, no_pager);
        }
    }
    Ok(())
}
fn run_diff(args: DiffArgs) -> Result<()> {
    let DiffArgs {
        id,
        revision,
        from,
        to,
    } = args;
    let (cfg, user_cfg, cwd) = load_context()?;
    let (store, path) = resolve_rune_id(&cfg, &user_cfg, &cwd, &id)?;
    let rel_path = path
        .strip_prefix(&store.path)
        .map_err(|e| Error::new(e.to_string()))?;

    // In process: no `pijul` or `jj` binary is spawned.
    let (before, after) = if let Some(rev) = &revision {
        // One change: the rune just before it against just after it.
        file_around_revision(&store, rel_path, rev)?
    } else if let Some(from_rev) = &from {
        let before = file_at_revision(&store, rel_path, from_rev)?;
        let after = if let Some(to_rev) = &to {
            file_at_revision(&store, rel_path, to_rev)?
        } else {
            fs::read_to_string(&path)?
        };
        (before, after)
    } else {
        // The draft: recorded text against the file on disk; nothing when
        // the rune is clean. The index re-reads the file too.
        cache::settle_path(&store, rel_path)?;
        let diff = engine_for(&store)?.diff(rel_path)?;
        if diff.is_empty() {
            (String::new(), String::new())
        } else {
            (
                diff.before.unwrap_or_default(),
                diff.after.unwrap_or_default(),
            )
        }
    };
    if output::json() {
        let text = similar::TextDiff::from_lines(&before, &after)
            .unified_diff()
            .context_radius(3)
            .header(
                &format!("a/{}", rel_path.display()),
                &format!("b/{}", rel_path.display()),
            )
            .to_string();
        output::object(serde_json::json!({
            "id": layout::path_id(rel_path),
            "store": store.name,
            "path": path.display().to_string(),
            "relPath": rel_path.display().to_string(),
            "revision": revision,
            "from": from,
            "to": to,
            "changed": before != after,
            "diff": text,
        }));
        return Ok(());
    }
    // A clean rune's draft diff prints nothing.
    if revision.is_none() && from.is_none() && before == after {
        return Ok(());
    }
    print_unified_diff(rel_path, &before, &after);
    Ok(())
}

fn print_unified_diff(rel_path: &Path, before: &str, after: &str) {
    let diff = similar::TextDiff::from_lines(before, after);
    let path_str = rel_path.display();
    let mut has_changes = false;
    for hunk in diff.unified_diff().context_radius(3).iter_hunks() {
        if !has_changes {
            println!("{}", color::diff_file_header(&format!("--- a/{path_str}")));
            println!("{}", color::diff_file_header(&format!("+++ b/{path_str}")));
            has_changes = true;
        }
        let hunk_str = hunk.to_string();
        for line in hunk_str.lines() {
            if line.starts_with("@@") {
                println!("{}", color::diff_hunk_header(line));
            } else if line.starts_with('+') {
                println!("{}", color::diff_added(line));
            } else if line.starts_with('-') {
                println!("{}", color::diff_removed(line));
            } else {
                println!("{line}");
            }
        }
    }
    if !has_changes {
        println!("(no changes)");
    }
}

fn run_restore(args: RestoreArgs) -> Result<()> {
    let RestoreArgs {
        id,
        revision,
        no_commit,
        message,
    } = args;
    let (cfg, user_cfg, cwd) = load_context()?;
    let (store, path, lock) = resolve_rune_locked(&cfg, &user_cfg, &cwd, &id)?;
    let rel_path = path
        .strip_prefix(&store.path)
        .map_err(|e| Error::new(e.to_string()))?;
    let hash = rune_revision(&store, rel_path, &revision)?;
    let contents = engine_for(&store)?
        .file_at(rel_path, hash, true)?
        .ok_or_else(|| {
            Error::new(format!(
                "{} did not exist at {revision}",
                rel_path.display()
            ))
        })?;
    let short_rev = &revision[..revision.len().min(12)];
    // A draft that is not this command's stays a draft on top of the
    // restored text (rn-ghj); the file keeps its name until it is recorded.
    let draft = if no_commit && message.is_none() {
        None
    } else {
        saving::draft(&store, &path)?
    };
    if let Some((base, disk)) = draft {
        let doc = parse_doc_text(&contents, &path)?;
        if !output::json() {
            println!("Restored {} to revision {short_rev}", doc.id);
        }
        let default_msg = format!("Restore {} to revision {short_rev}", doc.id);
        let saved = saving::save(
            &store,
            &lock,
            &user_cfg,
            &path,
            &base,
            &contents,
            Some((&disk, &base)),
            message.as_deref().unwrap_or(&default_msg),
        )?;
        saving::report(&doc.id, &saved);
        if output::json() {
            return print_written(&store, &path, saved.change.is_some(), Some(&saved));
        }
        return Ok(());
    }
    write_atomic(&path, &contents)?;
    let doc = parse_doc(&path)?;
    let final_path = reconcile_filename(&store, &path, &doc.id)?;
    if !output::json() {
        println!("Restored {} to revision {short_rev}", doc.id);
    }
    let default_msg = format!("Restore {} to revision {short_rev}", doc.id);
    let committed = maybe_commit(
        &store,
        no_commit,
        message.as_deref(),
        &default_msg,
        &user_cfg,
        std::slice::from_ref(&final_path),
    )?;
    drop(lock);
    if output::json() {
        return print_written(&store, &final_path, committed, None);
    }
    Ok(())
}

/// Exit with `code` when it is not 0 (after the command printed its report).
fn exit_with(code: Result<i32>) -> Result<()> {
    match code? {
        0 => Ok(()),
        code => std::process::exit(code),
    }
}

fn run_store(command: StoreCommand) -> Result<()> {
    match command {
        StoreCommand::Init {
            name,
            path,
            default,
        } => store_init(name, path, default),
        StoreCommand::List => store_list(),
        StoreCommand::Info { name } => store_info(name),

        StoreCommand::Remove { name } => store_remove(name),
        StoreCommand::Clone {
            url,
            name,
            path,
            default,
        } => sync::clone(&url, name.as_deref(), path.as_deref(), default),
        StoreCommand::Publish { remote, store } => sync::publish(store.as_deref(), &remote),
        StoreCommand::Remote(RemoteCommand::Add { name, url, store }) => {
            sync::remote_add(store.as_deref(), &name, &url)
        }
        StoreCommand::Remote(RemoteCommand::Remove { name, store }) => {
            sync::remote_remove(store.as_deref(), &name)
        }
        StoreCommand::Remote(RemoteCommand::List { store }) => sync::remote_list(store.as_deref()),
        StoreCommand::Doctor {
            store,
            from_jj,
            dry_run,
            rollback,
            uncommitted,
        } => {
            if from_jj || rollback || doctor_migrate::interrupted(&store)? {
                return doctor_migrate::run(&store, from_jj, dry_run, rollback, &uncommitted);
            }
            store_doctor(store)
        }
    }
}
fn store_init(name: String, path: Option<PathBuf>, set_default: bool) -> Result<()> {
    let path = if let Some(path_arg) = path {
        path_arg
    } else {
        default_store_path(&name)?
    };
    create_store(&name, &path, set_default)
}

/// Config records the store because discovery only scans `~/.runes/stores`,
/// and `--path` can put one anywhere.
fn create_store(name: &str, path: &Path, set_default: bool) -> Result<()> {
    enforce_store_guard(path);
    if path.join(".jj").is_dir() && !engine::is_store(path) {
        return Err(Error::new(engine::jj_store_message(name)));
    }
    Engine::init(path)?;
    let global_path = user_config::global_config_path()?;
    user_config::config_set(
        &global_path,
        &format!("store.{name}.path"),
        &path.display().to_string(),
    )?;
    let has_default = user_config::config_get(&global_path, "defaults.store")?.is_some();
    if set_default || !has_default {
        user_config::config_set(&global_path, "defaults.store", name)?;
    }
    if output::json() {
        output::object(serde_json::json!({
            "name": name,
            "path": path.display().to_string(),
            "default": set_default || !has_default,
        }));
    } else {
        println!("Initialized store '{name}' at {}", path.display());
    }
    Ok(())
}

fn store_list() -> Result<()> {
    let (stores, user_cfg, _) = load_context()?;
    let default_store = user_cfg.default_store.as_deref();
    if output::json() {
        output::all_items(
            stores
                .iter()
                .map(|store| {
                    serde_json::json!({
                        "name": store.name,
                        "path": store.path.display().to_string(),
                        "default": default_store == Some(store.name.as_str()),
                    })
                })
                .collect(),
        );
        return Ok(());
    }
    for store in &stores {
        let marker = if default_store == Some(store.name.as_str()) {
            "*"
        } else {
            " "
        };
        println!("{} {} {}", marker, store.name, store.path.display());
    }
    Ok(())
}

fn store_info(name: Option<String>) -> Result<()> {
    let (stores, user_cfg, cwd) = load_context()?;
    let store = if let Some(name) = name {
        get_store(&stores, &name)?
    } else {
        resolve_store_with_context(&stores, &user_cfg, &cwd, None)?
    };
    refuse_jj_store(&user_cfg, &store)?;
    let engine = engine_for(&store)?;
    if output::json() {
        let position = engine.channel_position()?;
        let uncommitted: Vec<serde_json::Value> = engine
            .modified_paths()?
            .iter()
            .map(|p| {
                serde_json::json!({
                    "id": rune_id_from_store_path(p),
                    "relPath": p.display().to_string(),
                })
            })
            .collect();
        output::object(serde_json::json!({
            "name": store.name,
            "path": store.path.display().to_string(),
            "engine": engine::ENGINE_VERSION,
            "changes": position.changes,
            "state": position.state,
            "uncommitted": uncommitted,
        }));
        return Ok(());
    }
    println!("store \"{}\" {{", store.name);
    println!("  engine=\"{}\"", engine::ENGINE_VERSION);
    println!("  path=\"{}\"", store.path.display());
    let position = engine.channel_position()?;
    println!("  status {{");
    println!("    changes={}", position.changes);
    println!("    state=\"{}\"", position.state);
    // Uncommitted runes, in a read transaction: a report never holds up
    // writers.
    for p in &engine.modified_paths()? {
        match rune_id_from_store_path(p) {
            Some(id) => println!("    uncommitted \"{id}\" path=\"{}\"", p.display()),
            None => println!("    uncommitted path=\"{}\"", p.display()),
        }
    }
    println!("  }}");
    println!("}}");
    Ok(())
}

/// The rune id a store-relative path names, from its file name.
fn rune_id_from_store_path(rel_path: &Path) -> Option<String> {
    layout::path_id(rel_path)
}

fn store_remove(name: String) -> Result<()> {
    let (stores, _, _) = load_context()?;
    let store = get_store(&stores, &name)?;
    if output::json() {
        output::object(serde_json::json!({
            "name": name,
            "path": store.path.display().to_string(),
            "removed": false,
            "message": format!("delete the store's directory to remove it: rm -rf {}", store.path.display()),
        }));
        return Ok(());
    }
    eprintln!("To remove store '{name}', delete its directory:");
    eprintln!("  rm -rf {}", store.path.display());
    Ok(())
}
/// Rewrite a legacy state name onto its core state, leaving the rest of the file alone.
/// Returns `None` when nothing needs migrating.
fn migrate_status_line(text: &str) -> Option<String> {
    let mut out = String::with_capacity(text.len());
    let mut delimiters = 0;
    let mut migrated = false;
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim();
        if trimmed == "---" {
            delimiters += 1;
        }
        // Only the first status, and only inside the frontmatter block.
        if !migrated && delimiters == 1 {
            if let Some(value) = trimmed
                .strip_prefix("status \"")
                .and_then(|rest| rest.split('"').next())
            {
                let normalized = state::normalize(value);
                if normalized != value {
                    out.push_str(
                        &line.replace(&format!("\"{value}\""), &format!("\"{normalized}\"")),
                    );
                    migrated = true;
                    continue;
                }
            }
        }
        out.push_str(line);
    }
    migrated.then_some(out)
}

/// Migrate every rune in the store off the pre-substate state names.
/// Returns the store-relative paths that changed.
fn migrate_store_statuses(store: &Store) -> Result<Vec<PathBuf>> {
    let mut migrated = Vec::new();
    for project in all_projects(store)? {
        for path in discover_project_docs(&store.path.join(&project))? {
            let Some(updated) = migrate_status_line(&fs::read_to_string(&path)?) else {
                continue;
            };
            write_atomic(&path, updated)?;
            let rel = path.strip_prefix(&store.path).unwrap_or(&path);
            migrated.push(rel.to_path_buf());
        }
    }
    Ok(migrated)
}

fn store_doctor(store_name: String) -> Result<()> {
    let (stores, user_cfg, _) = load_context()?;
    let store = get_store(&stores, &store_name)?;
    // A jj store is refused before anything is written or cached for it.
    refuse_jj_store(&user_cfg, &store)?;
    // The migration rewrites runes: read, rewrite and record under the lock.
    let lock = engine_for(&store)?.lock_write()?;
    let migrated = migrate_store_statuses(&store)?;
    // Files a commit would not record (e2e H3, L7, M2): removed recorded
    // runes are written back; the rest is reported.
    let problems = screen::check(&*engine_for(&store)?, true)?;
    // Change files (e2e H4): a damaged signature is replaced by one marked
    // damaged; a missing or damaged change is noted for the next pull.
    let change_files = engine_for(&store)?.check_change_files()?;
    let json = output::json();
    if !json {
        for p in &problems {
            println!("problem: {}: {}", p.path.display(), p.reason);
        }
        for (hash, health) in &change_files {
            match health {
                engine::ChangeHealth::Damaged(why) => println!(
                    "problem: change {hash}: its file is damaged ({why}); run `runes pull` to fetch it again from a replica that has it"
                ),
                _ => println!(
                    "problem: change {hash}: its signature was damaged on disk and is now marked invalid; `runes pull` brings a signed copy back"
                ),
            }
        }
    }
    if !migrated.is_empty() {
        let author = resolve_commit_author(&user_cfg, None)?;
        commit_store_changes(
            &store,
            &migrated,
            "Migrate statuses to todo/wip/closed",
            &author,
        )?;
        if !json {
            println!(
                "Migrated {} rune(s) to the todo/wip/closed states",
                migrated.len()
            );
        }
    }
    drop(lock);
    cache::rebuild_cache(&store)?;
    if !json {
        println!("Cache rebuilt for {}", store.name);
    }
    let max_age = std::time::Duration::from_secs(DRAFT_MAX_AGE_DAYS * 24 * 60 * 60);
    let pruned = prune_aged_drafts(&store.name, max_age)?;
    if json {
        output::object(serde_json::json!({
            "store": store.name,
            "migrated": migrated.len(),
            "indexRebuilt": true,
            "draftsPruned": pruned,
            "problems": problems.iter().map(screen::Skipped::json).collect::<Vec<_>>(),
            "changeFiles": change_files.iter().map(|(hash, health)| match health {
                engine::ChangeHealth::Damaged(why) => serde_json::json!({
                    "hash": hash.to_string(), "state": "damaged", "reason": why,
                    "repair": "runes pull",
                }),
                _ => serde_json::json!({
                    "hash": hash.to_string(), "state": "signature-damaged",
                    "repair": "runes pull",
                }),
            }).collect::<Vec<_>>(),
        }));
    } else if pruned > 0 {
        println!("Pruned {pruned} draft(s) older than {DRAFT_MAX_AGE_DAYS} days");
    }
    Ok(())
}

fn run_config(cmd: ConfigCommand) -> Result<()> {
    let cwd = std::env::current_dir().map_err(|e| Error::new(e.to_string()))?;
    match cmd {
        ConfigCommand::List { global } => {
            if global && !output::json() {
                let path = user_config::global_config_path()?;
                let pairs = user_config::config_list(&path)?;
                for (k, v) in pairs {
                    println!("{k}={v}");
                }
            } else {
                let global_path = user_config::global_config_path()?;
                let local_path = user_config::local_config_path(&cwd);
                let mut pairs: Vec<(String, String, PathBuf)> =
                    user_config::config_list(&global_path)?
                        .into_iter()
                        .map(|(k, v)| (k, v, global_path.clone()))
                        .collect();
                if let Some(lp) = local_path.filter(|_| !global) {
                    for (k, v) in user_config::config_list(&lp)? {
                        if let Some(existing) = pairs.iter_mut().find(|(ek, _, _)| ek == &k) {
                            existing.1 = v;
                            existing.2 = lp.clone();
                        } else {
                            pairs.push((k, v, lp.clone()));
                        }
                    }
                }
                if output::json() {
                    output::all_items(
                        pairs
                            .iter()
                            .map(|(k, v, source)| {
                                serde_json::json!({
                                    "key": k,
                                    "value": v,
                                    "source": source.display().to_string(),
                                })
                            })
                            .collect(),
                    );
                    return Ok(());
                }
                let width = pairs
                    .iter()
                    .map(|(k, v, _)| k.len() + v.len() + 1)
                    .max()
                    .unwrap_or(0);
                for (k, v, source) in pairs {
                    let entry = format!("{k}={v}");
                    println!("{entry:width$}  # {}", display_home_relative(&source));
                }
            }
            Ok(())
        }
        ConfigCommand::Get { key, global } => {
            let path = if global {
                user_config::global_config_path()?
            } else {
                // Check local first, then global
                let local = user_config::local_config_path(&cwd);
                if let Some(lp) = &local {
                    if let Some(val) = user_config::config_get(lp, &key)? {
                        print_config_value(&key, &val, lp);
                        return Ok(());
                    }
                }
                user_config::global_config_path()?
            };
            match user_config::config_get(&path, &key)? {
                Some(val) => print_config_value(&key, &val, &path),
                None => {
                    return Err(Error::new(format!(
                        "Key '{key}' not found (`runes config list` shows the keys that are set)"
                    )))
                }
            }
            Ok(())
        }
        ConfigCommand::Set { key, value, global } => {
            let path = if global {
                user_config::global_config_path()?
            } else {
                let path = user_config::local_config_path(&cwd).ok_or_else(|| {
                    Error::new("Not in a repo. Use --global or run from a repo root.")
                })?;
                if let Some(dir) = path.parent() {
                    user_config::ensure_self_ignoring_dir(dir)?;
                }
                path
            };
            user_config::config_set(&path, &key, &value)?;
            if output::json() {
                print_config_value(&key, &value, &path);
            }
            Ok(())
        }
        ConfigCommand::Unset { key, global } => {
            let path = if global {
                user_config::global_config_path()?
            } else {
                user_config::local_config_path(&cwd).ok_or_else(|| {
                    Error::new("Not in a repo. Use --global or run from a repo root.")
                })?
            };
            user_config::config_unset(&path, &key)?;
            if output::json() {
                output::object(serde_json::json!({
                    "key": key,
                    "value": null,
                    "source": path.display().to_string(),
                }));
            }
            Ok(())
        }
    }
}

fn print_config_value(key: &str, value: &str, source: &Path) {
    if output::json() {
        output::object(serde_json::json!({
            "key": key,
            "value": value,
            "source": source.display().to_string(),
        }));
    } else {
        println!("{value}");
    }
}

fn display_home_relative(path: &Path) -> String {
    if let Ok(home) = user_home() {
        if let Ok(rest) = path.strip_prefix(&home) {
            return format!("~/{}", rest.display());
        }
    }
    path.display().to_string()
}

fn run_init(args: InitArgs) -> Result<()> {
    if output::json() {
        return Err(Error::new(
            "init is setup with its own messages and has no --json form; run it without --json",
        ));
    }
    let cwd = std::env::current_dir().map_err(|e| Error::new(e.to_string()))?;
    let global_path = user_config::global_config_path()?;

    migrate_legacy_local_config(&cwd)?;

    // Local config lands at the repo/config root if there is one, else cwd.
    let local_path = user_config::local_config_path(&cwd)
        .unwrap_or_else(|| cwd.join(".runes").join("config.kdl"));
    let root = local_path
        .parent()
        .and_then(|p| p.parent())
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| cwd.clone());

    // Identity only; the store is settled below, so an existing config with no
    // store still gets one.
    if !global_path.exists() {
        if stdin_is_tty() {
            println!("Creating global config at {}", global_path.display());
        }
        let (name, email) = initial_identity(&cwd)?;
        user_config::config_set(&global_path, "user.email", &email)?;
        if let Some(name) = name {
            user_config::config_set(&global_path, "user.name", &name)?;
        }
        user_config::config_set(&global_path, "new.task.assignee", "self")?;
        println!("Global config created at {}", global_path.display());
    }

    let (stores, user_cfg, _) = load_context()?;

    let spec = if local_path.exists() {
        None
    } else if let Some(spec) = args.project.clone() {
        Some(spec)
    } else if stdin_is_tty() {
        let dir_name = root
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("myproject");
        // Only offer the store prefix once there is a choice to make.
        let default_spec = match user_cfg.default_store.as_deref() {
            Some(store) if stores.len() > 1 => format!("{store}:{dir_name}"),
            _ => dir_name.to_string(),
        };
        Some(prompt_line("Project prefix", &default_spec)?)
    } else {
        return Err(Error::new(
            "Use --project to specify the project prefix non-interactively.",
        ));
    };
    let (store_hint, project) = match &spec {
        Some(spec) => {
            let (store, project) = split_store_prefix(spec);
            (store, Some(project.to_string()))
        }
        None => (None, None),
    };

    let store_name = ensure_store(&stores, &user_cfg, store_hint.as_deref())?;

    if let Some(project) = project {
        if project.is_empty() {
            return Err(Error::new("Project prefix cannot be empty"));
        }
        user_config::ensure_self_ignoring_dir(&root.join(".runes"))?;
        // Unpinned repos follow the global default store as it changes.
        if store_hint.is_some() {
            user_config::config_set(&local_path, "defaults.store", &store_name)?;
        }
        user_config::config_set(&local_path, "defaults.project", &project)?;
        println!(
            "Local config created at {} (store '{store_name}', project '{project}')",
            local_path.display()
        );
    } else {
        println!("Local config already exists at {}", local_path.display());
    }

    if !args.no_skill {
        install_skill(args.force_skill)?;
    }

    Ok(())
}

/// Convert a legacy `<root>/runes.kdl` into `<root>/.runes/config.kdl`. The
/// vocabulary never changed, so migration is a move. Only init looks for the
/// old location: everywhere else a repo without the new path is simply a repo
/// runes has not been set up on.
fn migrate_legacy_local_config(start: &Path) -> Result<()> {
    let mut cursor = start.to_path_buf();
    let legacy = loop {
        let candidate = cursor.join("runes.kdl");
        // symlink_metadata, so a legacy config that is itself a symlink counts
        if candidate.symlink_metadata().is_ok() {
            break candidate;
        }
        // Stop where root detection would: a legacy file above this repo's
        // root belongs to some other setup.
        if has_vcs_marker(&cursor) || cursor.join(".runes").is_dir() {
            return Ok(());
        }
        if !cursor.pop() {
            return Ok(());
        }
    };
    let root = legacy.parent().expect("legacy config path has a parent");
    let new_path = root.join(".runes").join("config.kdl");
    if new_path.exists() {
        println!(
            "Ignoring legacy {}; config lives at {} now - delete the old file",
            legacy.display(),
            new_path.display()
        );
        return Ok(());
    }
    user_config::ensure_self_ignoring_dir(&root.join(".runes"))?;
    fs::rename(&legacy, &new_path)?;
    println!("Migrated {} to {}", legacy.display(), new_path.display());
    Ok(())
}

/// The (name, email) a first run writes to the global config. Falls back to
/// `RUNES_USER` then `git config`, so a non-interactive first run is not a
/// dead end.
fn initial_identity(cwd: &Path) -> Result<(Option<String>, String)> {
    if stdin_is_tty() {
        return Ok((None, prompt_required("User email")?));
    }
    if let Some(value) = system_env("RUNES_USER") {
        let identity = Identity::parse(&value);
        return Ok((
            identity.real_name().map(str::to_string),
            identity.canonical(),
        ));
    }
    if let Some((name, email)) = git_identity(cwd) {
        let identity = Identity::from_parts(&name, &email);
        return Ok((identity.real_name().map(str::to_string), email));
    }
    Err(Error::new(
        "No global config yet. Run `runes init` interactively, or set an identity first \
         with `runes config set user.email <you@example.com> --global`.",
    ))
}

/// The store `runes init` wires the repo to, created when this machine has none.
/// A name matching no existing store is read as a typo: quietly making a second
/// store is the worse guess.
fn ensure_store(stores: &[Store], user_cfg: &UserConfig, hint: Option<&str>) -> Result<String> {
    let wanted = hint.or(user_cfg.default_store.as_deref());
    if let Some(name) = wanted {
        if stores.iter().any(|s| s.name == name) {
            return Ok(name.to_string());
        }
        if !stores.is_empty() {
            let fallback = user_cfg
                .default_store
                .as_deref()
                .filter(|d| stores.iter().any(|s| s.name == *d))
                .unwrap_or(stores[0].name.as_str());
            return Err(Error::new(if hint.is_some() {
                format!(
                    "Unknown store '{name}'. Run `runes store init {name}` to create it, \
                     or use the default store '{fallback}'."
                )
            } else {
                format!(
                    "The default store '{name}' does not exist. Run `runes store init {name}` \
                     to create it, or point at another with \
                     `runes config set defaults.store <name> --global`."
                )
            }));
        }
    }

    let interactive = stdin_is_tty();
    if interactive {
        println!("No store found; creating one.");
    }
    let name = match wanted {
        Some(name) => name.to_string(),
        None if interactive => prompt_line("Store name", DEFAULT_STORE_NAME)?,
        None => DEFAULT_STORE_NAME.to_string(),
    };
    create_store(&name, &default_store_path(&name)?, true)?;
    Ok(name)
}

/// Ask on stderr and read one line, falling back to `default` on an empty answer.
fn prompt_line(label: &str, default: &str) -> Result<String> {
    eprint!("{label} [{default}]: ");
    let mut input = String::new();
    io::stdin()
        .read_line(&mut input)
        .map_err(|e| Error::new(e.to_string()))?;
    let input = input.trim();
    if input.is_empty() {
        Ok(default.to_string())
    } else {
        Ok(input.to_string())
    }
}

/// Keep asking until non-empty: a blank would be stored as an identity nothing
/// can commit under.
fn prompt_required(label: &str) -> Result<String> {
    loop {
        eprint!("{label}: ");
        let mut input = String::new();
        let read = io::stdin()
            .read_line(&mut input)
            .map_err(|e| Error::new(e.to_string()))?;
        let trimmed = input.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
        if read == 0 {
            return Err(Error::new(format!("{label} is required")));
        }
    }
}

/// This machine's stores, for `runes init --help`.
fn stores_help_text() -> Option<String> {
    let (stores, user_cfg, _) = load_context().ok()?;
    if stores.is_empty() {
        return Some("Stores:\n  none yet - init creates one".to_string());
    }
    let default = user_cfg.default_store.as_deref();
    let width = stores.iter().map(|s| s.name.len()).max().unwrap_or(0);
    let mut out = String::from("Stores (* = default):\n");
    for store in &stores {
        let marker = if default == Some(store.name.as_str()) {
            '*'
        } else {
            ' '
        };
        out.push_str(&format!(
            "  {marker} {:width$}  {}\n",
            store.name,
            store.path.display()
        ));
    }
    Some(out.trim_end().to_string())
}

/// Skill locations relative to $HOME. Codex, Gemini and Cursor are left out:
/// they have no skill directory, only a global instructions file the user owns.
const SKILL_PATHS: &[&str] = &[
    ".claude/skills/runes/SKILL.md",
    ".agents/skills/runes/SKILL.md",
];

const SKILL_DESCRIPTION: &str = "Track tasks and issues as VCS-backed markdown docs via the runes CLI. Use when creating, finding, updating, commenting on, or committing runes (tasks/issues) in a project that uses runes.";

fn skill_document() -> Result<String> {
    let mut body = Vec::new();
    write_quickstart(
        &mut body,
        QuickstartMode {
            audience: Audience::Agent,
            live: false,
        },
    )?;
    let body = String::from_utf8(body).map_err(|e| Error::new(e.to_string()))?;
    Ok(format!(
        "---\nname: \"Runes task tracking\"\ndescription: \"{SKILL_DESCRIPTION}\"\n---\n\n{body}"
    ))
}

fn install_skill(force: bool) -> Result<()> {
    let home = user_home()?;
    let document = skill_document()?;
    let mut installed = false;
    let mut failure = None;
    for relative in SKILL_PATHS {
        let path = home.join(relative);
        match write_skill(&path, &document, force) {
            Ok(()) => installed = true,
            Err(e) => {
                // One unwritable agent directory should not fail the whole init.
                eprintln!(
                    "warning: could not install the agent skill at {}: {e}",
                    path.display()
                );
                failure = Some(e);
            }
        }
    }
    match failure {
        Some(e) if !installed => Err(e),
        _ => Ok(()),
    }
}

/// Writes the skill unless the file on disk was hand-edited. Identical content
/// is rewritten silently, so re-running `runes init` keeps the skill in step
/// with the binary without any output.
fn write_skill(path: &Path, document: &str, force: bool) -> Result<()> {
    if !force && path.exists() {
        if fs::read_to_string(path).unwrap_or_default() != document {
            println!(
                "Agent skill at {} differs; leaving it alone (use --force-skill to overwrite)",
                path.display()
            );
        }
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, document)?;
    println!("Agent skill written to {}", path.display());
    Ok(())
}

/// Who the guide is for: humans work through `$EDITOR`, agents patch the doc
/// file they were given and commit it by id.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Audience {
    Human,
    Agent,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct QuickstartMode {
    audience: Audience,
    /// Live text may describe this machine. The installed skill is one
    /// machine-global file, so it must depend on nothing but the binary -
    /// otherwise a later init reports a hand edit that never happened.
    live: bool,
}

fn run_quickstart(args: QuickstartArgs) -> Result<()> {
    let stdout = io::stdout();
    let mode = QuickstartMode {
        audience: quickstart_audience(&args, &system_env),
        live: true,
    };
    if output::json() {
        let mut text = Vec::new();
        write_quickstart(&mut text, mode)?;
        output::object(serde_json::json!({
            "audience": if mode.audience == Audience::Agent { "agent" } else { "human" },
            "text": String::from_utf8(text)?,
        }));
        return Ok(());
    }
    write_quickstart(&mut stdout.lock(), mode)
}

/// Flag, then a detected agent, then human. Deliberately not isatty: agents
/// often run under a PTY and a human piping to a pager has none, so it
/// misclassifies both ways.
fn quickstart_audience(args: &QuickstartArgs, env: EnvLookup) -> Audience {
    if args.agent {
        return Audience::Agent;
    }
    if args.human {
        return Audience::Human;
    }
    if detect_agent(env).is_some() {
        Audience::Agent
    } else {
        Audience::Human
    }
}

/// The human guide opens with what is set up and what is not, rather than a
/// wall of paths: global config, then the store this repo writes to.
fn write_init_status(
    out: &mut impl io::Write,
    has_local: bool,
    active_store: Option<&Store>,
    user_cfg: &UserConfig,
) -> Result<()> {
    const OK: &str = "\u{2713}";
    const NO: &str = "\u{2717}";

    writeln!(out, "  {OK} runes is initialized globally")?;
    match (has_local, active_store) {
        (true, Some(store)) => {
            writeln!(
                out,
                "  {OK} repo is configured to use store \"{}\"",
                store.name
            )?;
            writeln!(out, "      {OK} local:  {}", store.path.display())?;
            let remotes = user_cfg
                .stores
                .iter()
                .find(|d| d.name == store.name)
                .map(|d| d.remotes.as_slice())
                .unwrap_or_default();
            if remotes.is_empty() {
                writeln!(
                    out,
                    "      {NO} remote: none - `runes store remote add origin <url>`"
                )?;
            }
            for (name, url) in remotes {
                writeln!(out, "      {OK} remote: {name} {url}")?;
            }
        }
        (true, None) => {
            writeln!(
                out,
                "  {NO} repo names a store that is not set up - run `runes init` here"
            )?;
        }
        (false, _) => {
            writeln!(
                out,
                "  {NO} repo is not configured - run `runes init` here to set it up"
            )?;
        }
    }
    writeln!(out)?;
    Ok(())
}

/// Shared by `runes quickstart` and the skill `runes init` installs, so the
/// installed skill cannot drift from the live guide.
fn write_quickstart(out: &mut impl io::Write, mode: QuickstartMode) -> Result<()> {
    let live = mode.live;
    let for_agent = mode.audience == Audience::Agent;

    let (all_stores, user_cfg) = if live {
        load_context()
            .map(|(stores, cfg, _)| (stores, cfg))
            .unwrap_or_default()
    } else {
        Default::default()
    };

    let default_store = user_cfg.default_store.as_deref();
    let default_project = user_cfg.default_project.as_deref();

    // Resolve the active store
    let active_store = default_store.and_then(|name| all_stores.iter().find(|s| s.name == name));

    // Load schema if we have a store
    let schema = active_store.and_then(|store| load_schema(&store.path, default_project).ok());

    // -- Header --
    writeln!(
        out,
        "runes - A local-first issue tracker stored as markdown rune docs"
    )?;
    writeln!(out)?;

    // -- Initialization -- (live only: it reports this machine's setup)
    if live {
        let cwd = std::env::current_dir().map_err(|e| Error::new(e.to_string()))?;
        let global_exists = user_config::global_config_path()?.exists();
        let has_local = user_config::local_config_path(&cwd)
            .map(|path| path.exists())
            .unwrap_or(false);

        if !global_exists {
            writeln!(out, "GETTING STARTED")?;
            writeln!(out, "===============")?;
            writeln!(out)?;
            writeln!(out, "  Run `runes init` to set up runes. This will:")?;
            writeln!(out, "  - Create a global config at ~/.runes/config.kdl")?;
            writeln!(
                out,
                "  - Initialize a store (a version-controlled directory of runes)"
            )?;
            writeln!(
                out,
                "  - Optionally create a local .runes/config.kdl for the current repo"
            )?;
            writeln!(out)?;
            writeln!(out, "  Example:")?;
            writeln!(
                out,
                "    runes init                     # interactive setup"
            )?;
            writeln!(
                out,
                "    runes init --project myapp     # non-interactive (needs RUNES_USER or git config user.email)"
            )?;
            writeln!(out)?;
        } else {
            write_init_status(out, has_local, active_store, &user_cfg)?;
        }
    }

    // -- Rune docs -- (neutral only: with a live config the status above already
    // names the store, and the commands below never need a path spelled out.)
    if !live {
        writeln!(out, "RUNE DOCS")?;
        writeln!(out, "=========")?;
        writeln!(out)?;
        writeln!(
            out,
            "  Rune docs are markdown files kept in a store outside the repo."
        )?;
        writeln!(
            out,
            "  `runes quickstart` reports this machine's store and schema, and"
        )?;
        writeln!(out, "  `runes show <id> --json` gives the path to one doc.")?;
        writeln!(out)?;
    }

    // -- Creating runes --
    writeln!(out, "CREATING RUNES")?;
    writeln!(out, "==============")?;
    writeln!(out)?;
    if for_agent {
        writeln!(
            out,
            "  Use `runes new` - it allocates the id and applies the project's current"
        )?;
        writeln!(out, "  template. Never create the doc file yourself.")?;
        writeln!(out)?;
        writeln!(
            out,
            "  Always pass `--json`: the answer carries id, path (absolute) and committed."
        )?;
        writeln!(out)?;
        writeln!(
            out,
            "  A bare `runes new` leaves an uncommitted draft when an agent is detected;"
        )?;
        writeln!(out, "  --commit, -e, -f or -m record it immediately.")?;
        writeln!(out)?;
        writeln!(out, "  1) Create a draft, fill it in, commit it:")?;
        writeln!(out)?;
        writeln!(out, "       runes new \"Fix login bug\" --kind bug --json")?;
        writeln!(
            out,
            "       # edit the file at the path `runes new` printed"
        )?;
        writeln!(out, "       runes commit <id>")?;
        writeln!(out)?;
        writeln!(out, "  2) Create and commit a rune with no description:")?;
        writeln!(out)?;
        writeln!(
            out,
            "       runes new \"v2.0 release\" --kind milestone --commit --json"
        )?;
        writeln!(out)?;
        writeln!(
            out,
            "  3) Create a rune from an existing markdown file (auto-commits):"
        )?;
        writeln!(out)?;
        writeln!(
            out,
            "       runes new \"Fix flake\" -f notes.md --json   # --no-commit leaves it uncommitted"
        )?;
        writeln!(out)?;
        writeln!(
            out,
            "  Also takes --status, --assignee, --label, --dep, --milestone, --parent <milestone>."
        )?;
        writeln!(out)?;
        writeln!(
            out,
            "  Without it, stdout is `Created <id>` - `Created <id> (uncommitted)` for a"
        )?;
        writeln!(out, "  draft - then the absolute path.")?;
    } else {
        writeln!(
            out,
            "  runes new \"Add auth\"                       # create and record an empty rune"
        )?;
        writeln!(
            out,
            "  runes new \"Add auth\" -e                    # draft it in $EDITOR"
        )?;
        writeln!(
            out,
            "  runes new \"Add auth\" --no-commit           # leave it for `runes commit <id>`"
        )?;
        writeln!(out, "  runes new \"Fix login bug\" --kind bug")?;
        writeln!(out, "  runes new \"v2.0 release\" --kind milestone")?;
        writeln!(
            out,
            "  runes new \"Use SQLite for the cache\" --kind decision  # also: --kind doc"
        )?;
        writeln!(
            out,
            "  runes new \"Fix flake\" -f notes.md          # create it from another markdown file"
        )?;
    }
    writeln!(out)?;

    // -- Viewing runes --
    writeln!(out, "VIEWING RUNES")?;
    writeln!(out, "=============")?;
    writeln!(out)?;
    writeln!(
        out,
        "  runes                         # list open runes (default view)"
    )?;
    writeln!(out, "  runes list                    # same as above")?;
    writeln!(
        out,
        "  runes list --status wip       # filter by status (matches wip:review too)"
    )?;
    writeln!(out, "  runes list --kind bugs        # filter by kind")?;
    writeln!(
        out,
        "  runes show <id>               # full rune doc, its links, and its path"
    )?;
    writeln!(
        out,
        "  runes search login            # full-text search, any status"
    )?;
    writeln!(out)?;
    writeln!(out, "  Built-in views:")?;
    for (name, description) in BUILTIN_VIEWS {
        writeln!(out, "    runes list {:<10}{}", name, description)?;
    }
    writeln!(
        out,
        "    runes list {:<10}every row (all statuses unless a view is named)",
        "--all"
    )?;
    writeln!(
        out,
        "  Pages of 50: --limit N, --offset N; --sort updated|created|id|title|status[:asc|:desc]."
    )?;
    writeln!(
        out,
        "  --columns id,kind,status,assignee,labels,title,updated,created picks columns."
    )?;
    writeln!(out)?;
    writeln!(out, "  Dependencies:")?;
    writeln!(
        out,
        "    runes list --ready            # no unresolved deps left"
    )?;
    writeln!(
        out,
        "    runes list --blocked          # waiting on an unresolved dep"
    )?;
    if for_agent {
        writeln!(
            out,
            "    runes list --blocked-by <id>  # runes waiting on <id>"
        )?;
        writeln!(
            out,
            "    runes list --blocks <id>      # runes <id> is waiting on"
        )?;
        writeln!(out)?;
        writeln!(
            out,
            "  Parse the output with --json (every command but init; one object, \"schema\": 1):"
        )?;
        writeln!(
            out,
            "    runes list --json             # {{schema, items, total, offset, limit}}"
        )?;
        writeln!(
            out,
            "    runes search <term> --json    # same envelope, matching runes"
        )?;
        writeln!(
            out,
            "    runes show <id> --json        # one rune: path, deps, relations, incoming, body"
        )?;
        writeln!(
            out,
            "    runes log --json              # same envelope; revision, time, authors, runes"
        )?;
        writeln!(
            out,
            "  Status is {{state, substate}}; times are UTC (RFC 3339). A failure prints"
        )?;
        writeln!(
            out,
            "  {{schema, error: {{code, message}}}} and exits non-zero."
        )?;
    }
    writeln!(out)?;

    // -- Updating runes --
    writeln!(out, "UPDATING RUNES")?;
    writeln!(out, "==============")?;
    writeln!(out)?;
    if !for_agent {
        writeln!(
            out,
            "  runes edit <id>                            # open the rune in $EDITOR"
        )?;
        writeln!(
            out,
            "  runes comment <id>                         # write a comment in $EDITOR"
        )?;
        writeln!(out)?;
        writeln!(out, "  Or change one field without leaving the shell:")?;
        writeln!(out)?;
    }
    writeln!(
        out,
        "  runes edit <id> --status wip:review        # change status"
    )?;
    writeln!(
        out,
        "  runes edit <id> --status closed            # close it"
    )?;
    writeln!(
        out,
        "  runes edit <id> --title \"New title\"        # rename (updates the h1 line)"
    )?;
    writeln!(
        out,
        "  runes edit <id> --assignee alice           # reassign"
    )?;
    writeln!(
        out,
        "  runes edit <id> --label urgent             # add a label"
    )?;
    writeln!(
        out,
        "  runes edit <id> --remove-label urgent      # remove a label"
    )?;
    writeln!(
        out,
        "  runes edit <id> --milestone <mid>          # link to milestone"
    )?;
    writeln!(
        out,
        "  runes edit <id> --dep <id2>                # <id> waits on <id2>"
    )?;
    writeln!(
        out,
        "  runes edit <id> --remove-dep <id2>         # drop that dependency"
    )?;
    writeln!(
        out,
        "  runes edit <id> --relation supersedes:<id2> # or informs, relates, blocks"
    )?;
    if for_agent {
        writeln!(
            out,
            "  runes comment <id> -m \"Looks good\"         # append under ## Comments"
        )?;
        writeln!(
            out,
            "  runes edit <id> -f doc.md                  # body (or full doc) from a file"
        )?;
        writeln!(out)?;
        writeln!(
            out,
            "  Each of these commits on its own; --no-commit defers to `runes commit <id>`."
        )?;
        writeln!(
            out,
            "  Patching the file directly is equivalent: `runes diff <id>` to review,"
        )?;
        writeln!(out, "  `runes commit <id>` to record just that rune.")?;
        writeln!(
            out,
            "  After a direct edit, filters (list --status, search) may miss or still"
        )?;
        writeln!(
            out,
            "  match the rune until `runes commit <id>`, or pass --fresh. Rows a read"
        )?;
        writeln!(
            out,
            "  returns are always re-read; `modified: true` means not yet recorded."
        )?;
        writeln!(
            out,
            "  If the rune changed meanwhile (another writer, a pull), the commit merges"
        )?;
        writeln!(
            out,
            "  your edit with it; a text conflict is left as markers, still exits 0 and"
        )?;
        writeln!(
            out,
            "  is listed in the JSON `merge.conflicts`: resolve it, then commit again."
        )?;
    } else {
        writeln!(
            out,
            "  runes comment <id> -m \"Looks good\"         # comment without the editor"
        )?;
        writeln!(out)?;
        writeln!(
            out,
            "  Each of these records the change as you go. If you edit a rune in the"
        )?;
        writeln!(
            out,
            "  store outside of runes, run `runes commit <id>` to record that change."
        )?;
        writeln!(
            out,
            "  Until then `runes list --status ...` may not see the edit; --fresh does."
        )?;
        writeln!(
            out,
            "  If the rune changed meanwhile, your edit is merged in; overlapping text"
        )?;
        writeln!(
            out,
            "  is left between conflict markers for you to resolve and commit."
        )?;
    }
    writeln!(out)?;

    // -- Retiring runes -- (the agent guide covers both under OTHER COMMANDS)
    if !for_agent {
        writeln!(out, "DELETE / ARCHIVE")?;
        writeln!(out, "================")?;
        writeln!(out)?;
        writeln!(
            out,
            "  runes archive <id>                         # keep it, out of the way"
        )?;
        writeln!(
            out,
            "  runes delete <id> --force                  # tombstone: hidden, id kept (a draft is removed)"
        )?;
        writeln!(
            out,
            "  runes list --with-deleted                  # show tombstones too"
        )?;
        writeln!(out)?;
        writeln!(
            out,
            "  To unarchive, remove `archived #true` from the file and `runes commit <id>`."
        )?;
        writeln!(out)?;
    }

    // -- Schema info --
    {
        writeln!(out, "SCHEMA")?;
        writeln!(out, "======")?;
        writeln!(out)?;

        // Neutral mode has no config to read, so this is the built-in default.
        let states = user_cfg.state_config().unwrap_or_default();
        writeln!(out, "  Statuses:")?;
        for core in state::CORE_STATES {
            writeln!(out, "    {}", states.allowed_display(state::ANY_KIND, core))?;
        }
        for kind in states.kinds_with_own_substates() {
            writeln!(out)?;
            writeln!(out, "  Statuses for {kind}:")?;
            for core in state::CORE_STATES {
                writeln!(out, "    {}", states.allowed_display(kind, core))?;
            }
        }
        writeln!(out)?;

        if !live {
            writeln!(
                out,
                "  Substates are configurable per kind, and kinds and custom fields are per-project:"
            )?;
            writeln!(
                out,
                "  run `runes quickstart` for the schema in effect here."
            )?;
            writeln!(out)?;
        }

        if let Some(ref schema) = schema {
            let kinds = schema.available_kinds();
            if !kinds.is_empty() {
                writeln!(out, "  Kinds: {}", kinds.join(", "))?;
            }
            // Show custom fields
            if !schema.fields.is_empty() {
                writeln!(out)?;
                writeln!(out, "  Custom fields:")?;
                let mut field_names: Vec<&String> = schema.fields.keys().collect();
                field_names.sort();
                for name in field_names {
                    let field = &schema.fields[name];
                    let mut desc = String::new();
                    if !field.values.is_empty() {
                        desc.push_str(&format!(" ({})", field.values.join(", ")));
                    }
                    if field.optional {
                        desc.push_str(" [optional]");
                    }
                    writeln!(out, "    {}{}", name, desc)?;
                }
            }
            writeln!(out)?;

            // Show kind templates with custom paths if any exist
            if let Some(store) = active_store {
                let has_custom_templates = kinds.iter().any(|kind| {
                    find_kind_template_path(&store.path, default_project, kind).is_some()
                });

                if has_custom_templates {
                    writeln!(out, "  Kind templates:")?;
                    for kind in &kinds {
                        if let Some(path) =
                            find_kind_template_path(&store.path, default_project, kind)
                        {
                            writeln!(out, "    {}: {}", kind, path.display())?;
                        } else {
                            writeln!(out, "    {}: (builtin default)", kind)?;
                        }
                    }
                    writeln!(out)?;
                }
            }
        }

        // Where to change what a new rune starts out as, rather than what the
        // built-in template happens to contain today.
        match active_store {
            Some(store) => {
                let kinds_dir = match default_project {
                    Some(proj) => store.path.join(proj).join(".kinds"),
                    None => store.path.join(".kinds"),
                };
                writeln!(out, "  Rune templates: {}/<kind>.md", kinds_dir.display())?;
            }
            None => {
                writeln!(
                    out,
                    "  Rune templates: <project>/.kinds/<kind>.md in the store"
                )?;
            }
        }
        writeln!(out)?;
    }

    // -- Other commands -- (agents only: the human guide stops at getting
    // going, and `runes --help` lists the rest)
    if for_agent {
        writeln!(out, "OTHER COMMANDS")?;
        writeln!(out, "==============")?;
        writeln!(out)?;
        writeln!(
            out,
            "  runes log                     # change history for the project"
        )?;
        writeln!(
            out,
            "  runes log <id>                # change history for a specific rune"
        )?;
        writeln!(
            out,
            "  runes diff <id>               # show uncommitted changes to a rune"
        )?;
        writeln!(
            out,
            "  runes commit [-m <msg>]       # record every uncommitted rune of the project"
        )?;
        writeln!(
            out,
            "  runes archive <id>            # archive (undo: drop `archived #true`, commit)"
        )?;
        writeln!(
            out,
            "  runes delete <id> --force     # tombstone it (a draft needs no --force)"
        )?;
        writeln!(
            out,
            "  runes move <id> --project p   # move rune to another project"
        )?;
        writeln!(
            out,
            "  runes restore <id> --revision r  # restore to a previous revision"
        )?;
        writeln!(
            out,
            "  runes pull                    # apply the remote's changes here"
        )?;
        writeln!(
            out,
            "  runes push                    # send this store's changes, signing yours"
        )?;
        writeln!(
            out,
            "  runes sync                    # pull, then push (exit 3 conflicts, 4 unreachable, 8 no remote)"
        )?;
        writeln!(
            out,
            "  runes store remote add origin <url>  # url: path, ssh://host/path or host:path"
        )?;
        writeln!(
            out,
            "  runes store clone <url>       # replicate a store as a new local store"
        )?;
        writeln!(out)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        collect_matching_entries, detect_agent, format_log_entries, match_log_entries,
        migrate_status_line, quickstart_audience, render_frontmatter_users,
        resolve_commit_author_env, strip_show_injections, table, Audience, LogEntry, Mailmap,
        QuickstartArgs, UserConfig, UserDisplay,
    };
    use runes_core::identity::UserFormat;
    use unicode_width::UnicodeWidthStr;

    /// Env lookup over a fixed list, returning values verbatim — detection has
    /// to cope with padding and blanks on its own, not lean on `system_env`.
    fn env_of<'a>(vars: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |key| {
            vars.iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| v.to_string())
        }
    }

    const NO_FLAG: QuickstartArgs = QuickstartArgs {
        agent: false,
        human: false,
    };
    const AGENT_FLAG: QuickstartArgs = QuickstartArgs {
        agent: true,
        human: false,
    };
    const HUMAN_FLAG: QuickstartArgs = QuickstartArgs {
        agent: false,
        human: true,
    };

    #[test]
    fn quickstart_audience_follows_the_flag_then_the_environment() {
        let agent_env = env_of(&[("CLAUDECODE", "1")]);
        let plain_env = env_of(&[("TERM", "xterm-256color")]);

        assert_eq!(quickstart_audience(&NO_FLAG, &agent_env), Audience::Agent);
        assert_eq!(quickstart_audience(&NO_FLAG, &plain_env), Audience::Human);
        assert_eq!(
            quickstart_audience(&HUMAN_FLAG, &agent_env),
            Audience::Human
        );
        assert_eq!(
            quickstart_audience(&AGENT_FLAG, &plain_env),
            Audience::Agent
        );
    }

    fn cfg_with_email(email: Option<&str>) -> UserConfig {
        UserConfig {
            identity_email: email.map(str::to_string),
            ..UserConfig::default()
        }
    }

    #[test]
    fn migrate_status_line_touches_only_the_frontmatter_status() {
        let doc = "---\ntask \"proj-abc\" {\n  status \"in-progress\"\n}\n---\n\n# Done and done\n\nstatus \"done\" in the body\n";
        let migrated = migrate_status_line(doc).expect("migrated");
        assert_eq!(
            migrated,
            "---\ntask \"proj-abc\" {\n  status \"wip\"\n}\n---\n\n# Done and done\n\nstatus \"done\" in the body\n"
        );
    }

    #[test]
    fn migrate_status_line_leaves_core_states_alone() {
        let doc = "---\ntask \"proj-abc\" {\n  status \"closed:canceled\"\n}\n---\n\n# Title\n";
        assert_eq!(migrate_status_line(doc), None);
    }

    #[test]
    fn detect_agent_marker_vars() {
        let cases = [
            (vec![("CLAUDECODE", "1")], "claude"),
            (vec![("GEMINI_CLI", "1")], "gemini"),
            (vec![("CODEX_SANDBOX", "seatbelt")], "codex"),
            (vec![("CODEX_THREAD_ID", "abc123")], "codex"),
            (vec![("CURSOR_AGENT", "1")], "cursor"),
            (vec![("CURSOR_EXTENSION_HOST_ROLE", "agent-exec")], "cursor"),
            (vec![("AUGMENT_AGENT", "1")], "augment"),
            (vec![("OPENCODE", "1")], "opencode"),
            (vec![("OPENCODE_CLIENT", "cli")], "opencode"),
            (vec![("JUNIE_DATA", "/tmp/junie")], "junie"),
            (vec![("JUNIE_SHIM_PATH", "/tmp/shim")], "junie"),
            (vec![("CLINE_ACTIVE", "1")], "cline"),
        ];
        for (vars, expected) in cases {
            assert_eq!(
                detect_agent(&env_of(&vars)).as_deref(),
                Some(expected),
                "unexpected detection for {vars:?}"
            );
        }
    }

    #[test]
    fn detect_agent_marker_values_are_trimmed() {
        assert_eq!(
            detect_agent(&env_of(&[("CLAUDECODE", " 1\n")])).as_deref(),
            Some("claude")
        );
        assert_eq!(
            detect_agent(&env_of(&[("CURSOR_EXTENSION_HOST_ROLE", " agent-exec ")])).as_deref(),
            Some("cursor")
        );
    }

    #[test]
    fn detect_agent_generic_vars_use_their_value() {
        assert_eq!(
            detect_agent(&env_of(&[("AGENT", "goose")])).as_deref(),
            Some("goose")
        );
        assert_eq!(
            detect_agent(&env_of(&[("AI_AGENT", "amp")])).as_deref(),
            Some("amp")
        );
        assert_eq!(
            detect_agent(&env_of(&[("AGENT", "goose"), ("AI_AGENT", "amp")])).as_deref(),
            Some("amp")
        );
    }

    #[test]
    fn detect_agent_generic_values_drop_version_stamp() {
        // Claude Code exports AI_AGENT=claude-code_2-1-218_agent; keeping the
        // whole value would fragment history across releases.
        assert_eq!(
            detect_agent(&env_of(&[("AI_AGENT", "claude-code_2-1-218_agent")])).as_deref(),
            Some("claude-code")
        );
        assert_eq!(
            detect_agent(&env_of(&[("AGENT", " Goose_1-2-3 ")])).as_deref(),
            Some("goose")
        );
    }

    #[test]
    fn detect_agent_canonical_markers_beat_generic_vars() {
        // The live Claude Code env exports both; the exact marker must win so
        // the agent entry is named claude, not claude-code
        let env = env_of(&[
            ("AI_AGENT", "claude-code_2-1-218_agent"),
            ("CLAUDECODE", "1"),
        ]);
        assert_eq!(detect_agent(&env).as_deref(), Some("claude"));
    }

    #[test]
    fn detect_agent_runes_agent_overrides_all() {
        let env = env_of(&[
            ("RUNES_AGENT", " Scribe "),
            ("AGENT", "goose"),
            ("CLAUDECODE", "1"),
        ]);
        assert_eq!(detect_agent(&env).as_deref(), Some("scribe"));
    }

    #[test]
    fn detect_agent_rejects_unusable_slugs() {
        // Values that can't be a slug are ignored, never injected verbatim.
        for value in ["My Tool v2", "-leading", "a@b", "\"quoted\"", "  ", "_"] {
            assert_eq!(
                detect_agent(&env_of(&[("RUNES_AGENT", value)])),
                None,
                "RUNES_AGENT={value:?} should not detect"
            );
            assert_eq!(
                detect_agent(&env_of(&[("AI_AGENT", value)])),
                None,
                "AI_AGENT={value:?} should not detect"
            );
        }
        // ...and detection falls through to the next precedence level.
        let env = env_of(&[("RUNES_AGENT", "My Tool v2"), ("CLAUDECODE", "1")]);
        assert_eq!(detect_agent(&env).as_deref(), Some("claude"));
        let env = env_of(&[("AI_AGENT", "My Tool v2"), ("AGENT", "goose")]);
        assert_eq!(detect_agent(&env).as_deref(), Some("goose"));
    }

    #[test]
    fn detect_agent_ignores_terminal_and_blank_markers() {
        let env = env_of(&[
            ("TERM_PROGRAM", "vscode"),
            ("GIT_EDITOR", "code --wait"),
            ("COPILOT_MODEL", "gpt-5"),
            ("CLAUDECODE", ""),
            ("CURSOR_EXTENSION_HOST_ROLE", "ui"),
        ]);
        assert_eq!(detect_agent(&env), None);
    }

    fn no_git() -> Option<(String, String)> {
        None
    }

    fn who(author: &crate::CommitAuthor) -> (&str, &str, Option<&str>) {
        (&author.name, &author.email, author.agent.as_deref())
    }

    #[test]
    fn author_explicit_signals_win_without_decoration() {
        let cfg = cfg_with_email(Some("anowell@gmail.com"));
        let env = env_of(&[("CLAUDECODE", "1"), ("RUNES_USER", "Bot <bot@example.com>")]);

        let author =
            resolve_commit_author_env(&cfg, Some("Ann <ann@example.com>"), &env, &no_git).unwrap();
        assert_eq!(who(&author), ("Ann", "ann@example.com", None));

        let author = resolve_commit_author_env(&cfg, None, &env, &no_git).unwrap();
        assert_eq!(who(&author), ("Bot", "bot@example.com", None));
    }

    #[test]
    fn author_detected_agent_acts_on_behalf_of_human() {
        let cfg = cfg_with_email(Some("anowell@gmail.com"));
        let author =
            resolve_commit_author_env(&cfg, None, &env_of(&[("CLAUDECODE", "1")]), &no_git)
                .unwrap();
        assert_eq!(
            who(&author),
            ("anowell@gmail.com", "anowell@gmail.com", Some("claude"))
        );
    }

    /// `RUNES_USER=claude@agents.localhost`, as agent shells were set up
    /// before rn-a2j, names the agent; the person comes from config.
    #[test]
    fn author_legacy_agent_identity_names_the_agent() {
        let cfg = cfg_with_email(Some("anowell@gmail.com"));
        let env = env_of(&[("RUNES_USER", "claude@agents.localhost")]);
        let author = resolve_commit_author_env(&cfg, None, &env, &no_git).unwrap();
        assert_eq!(
            who(&author),
            ("anowell@gmail.com", "anowell@gmail.com", Some("claude"))
        );
        let author =
            resolve_commit_author_env(&cfg, Some("codex@agents.localhost"), &env, &no_git).unwrap();
        assert_eq!(author.agent.as_deref(), Some("codex"));
        assert!(resolve_commit_author_env(&cfg_with_email(None), None, &env, &no_git).is_err());
    }

    /// An agent acts for a person (rn-a2j): with nobody to act for, it has
    /// no identity of its own to fall back on.
    #[test]
    fn author_detected_agent_without_human_identity() {
        let err = resolve_commit_author_env(
            &cfg_with_email(None),
            None,
            &env_of(&[("CLAUDECODE", "1")]),
            &no_git,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("claude acts for a person"),
            "{err}"
        );
    }

    #[test]
    fn author_unusable_agent_slug_falls_back_to_config() {
        let cfg = cfg_with_email(Some("anowell@gmail.com"));
        let author = resolve_commit_author_env(
            &cfg,
            None,
            &env_of(&[("RUNES_AGENT", "My Tool v2")]),
            &no_git,
        )
        .unwrap();
        assert_eq!(
            who(&author),
            ("anowell@gmail.com", "anowell@gmail.com", None)
        );
    }

    #[test]
    fn author_detection_disabled_falls_back_to_config() {
        let cfg = UserConfig {
            identity_email: Some("anowell@gmail.com".to_string()),
            identity_name: Some("Anthony".to_string()),
            attribution_detect: Some(false),
            ..UserConfig::default()
        };
        let author =
            resolve_commit_author_env(&cfg, None, &env_of(&[("CLAUDECODE", "1")]), &no_git)
                .unwrap();
        assert_eq!(who(&author), ("Anthony", "anowell@gmail.com", None));
    }

    #[test]
    fn author_falls_back_to_git_config() {
        let git = || Some(("Ana Ruiz".to_string(), "ana@example.com".to_string()));
        let author =
            resolve_commit_author_env(&cfg_with_email(None), None, &env_of(&[]), &git).unwrap();
        assert_eq!(who(&author), ("Ana Ruiz", "ana@example.com", None));
    }

    #[test]
    fn author_prefers_runes_config_over_git_config() {
        let git = || Some(("Ana Ruiz".to_string(), "ana@example.com".to_string()));
        let author = resolve_commit_author_env(
            &cfg_with_email(Some("anowell@gmail.com")),
            None,
            &env_of(&[]),
            &git,
        )
        .unwrap();
        assert_eq!(author.email, "anowell@gmail.com");
    }

    #[test]
    fn author_agent_acts_on_behalf_of_git_identity() {
        let git = || Some(("Ana Ruiz".to_string(), "ana@example.com".to_string()));
        let author = resolve_commit_author_env(
            &cfg_with_email(None),
            None,
            &env_of(&[("CLAUDECODE", "1")]),
            &git,
        )
        .unwrap();
        assert_eq!(
            who(&author),
            ("Ana Ruiz", "ana@example.com", Some("claude"))
        );
    }

    #[test]
    fn frontmatter_assignee_renders_through_the_mailmap() {
        let display = UserDisplay::new(
            Mailmap::parse("Ana Ruiz <ana@example.com>\n"),
            UserFormat::Name,
        );
        let frontmatter = concat!(
            "---\n",
            "task \"rn-abc\" {\n",
            "  status \"todo\"\n",
            "  assignee \"ana@example.com\"\n",
            "  labels \"assignee\"\n",
            "}\n",
            "---\n",
        );
        let rendered = render_frontmatter_users(frontmatter, &display);
        assert!(rendered.contains("assignee \"Ana Ruiz\""), "{rendered}");
        // Only the assignee field is rewritten; a label that happens to spell
        // "assignee" is left alone.
        assert!(rendered.contains("labels \"assignee\""), "{rendered}");
        assert!(rendered.contains("status \"todo\""), "{rendered}");
    }

    #[test]
    fn frontmatter_without_a_known_user_is_unchanged() {
        let display = UserDisplay::new(Mailmap::default(), UserFormat::Name);
        let frontmatter = "---\ntask \"rn-abc\" {\n  assignee \"bo@example.com\"\n}\n---\n";
        assert_eq!(render_frontmatter_users(frontmatter, &display), frontmatter);
    }

    #[test]
    fn author_errors_without_any_identity() {
        let err = resolve_commit_author_env(&cfg_with_email(None), None, &env_of(&[]), &no_git)
            .unwrap_err();
        assert!(
            err.to_string().contains("No author configured"),
            "unexpected error: {err}"
        );
    }

    fn log_entry(revision: &str, files: &[&str]) -> LogEntry {
        LogEntry {
            revision: revision.to_string(),
            timestamp: 1_700_000_000,
            author: "test@runes.dev".to_string(),
            author_email: "test@runes.dev".to_string(),
            agent: None,
            verification: crate::authors::LazyVerification::known(
                crate::authors::Verification::Unsigned,
            ),
            description: "some change".to_string(),
            changed_files: files.iter().map(|f| f.to_string()).collect(),
        }
    }

    #[test]
    fn log_limit_counts_commits_not_rows() {
        // One commit touching 3 runes counts once against --limit, and still
        // prints all 3 rows - the same commit JSON would emit as one entry.
        let entries = vec![
            log_entry(
                "aaa",
                &["proj/aa--one.md", "proj/bb--two.md", "proj/cc--three.md"],
            ),
            log_entry("bbb", &["proj/dd--four.md"]),
        ];
        let matched = match_log_entries(&entries, None, Some("proj"), None, 2);
        assert_eq!(matched.len(), 2, "expected 2 commits");
        assert_eq!(matched[0].rune_ids.len(), 3, "expected 3 runes on commit 1");
        let out = format_log_entries(&matched, None, Some("proj"), &UserDisplay::default());
        assert_eq!(out.lines().count(), 4, "expected 4 rows: {out}");
    }

    #[test]
    fn log_limit_truncates_at_commit_boundary() {
        let entries = vec![
            log_entry("aaa", &["proj/aa--one.md", "proj/bb--two.md"]),
            log_entry("bbb", &["proj/cc--three.md"]),
        ];
        let matched = match_log_entries(&entries, None, Some("proj"), None, 1);
        assert_eq!(matched.len(), 1, "limit 1 keeps only the newest commit");
        let out = format_log_entries(&matched, None, Some("proj"), &UserDisplay::default());
        assert_eq!(out.lines().count(), 2, "both rune rows survive: {out}");
        assert!(!out.contains("proj-cc"), "second commit leaked: {out}");
    }

    #[test]
    fn log_filter_reaches_entries_beyond_limit() {
        let mut entries: Vec<LogEntry> = (0..10)
            .map(|i| log_entry(&format!("rev{i}"), &["other/zz--noise.md"]))
            .collect();
        entries.push(log_entry("target", &["proj/aa--one.md"]));
        let matched = match_log_entries(&entries, Some("proj-aa"), None, None, 5);
        let out = format_log_entries(&matched, Some("proj-aa"), None, &UserDisplay::default());
        assert_eq!(out.lines().count(), 1, "expected 1 row: {out}");
        assert!(out.contains("proj-aa"), "missing matched rune: {out}");
    }

    #[test]
    fn log_rune_filter_hides_sibling_rune_rows() {
        // A commit touching two runes shows only the filtered one in text mode.
        let entries = vec![log_entry("aaa", &["proj/aa--one.md", "proj/bb--two.md"])];
        let matched = match_log_entries(&entries, Some("proj-aa"), None, None, 5);
        assert_eq!(matched.len(), 1);
        let out = format_log_entries(&matched, Some("proj-aa"), None, &UserDisplay::default());
        assert_eq!(out.lines().count(), 1, "expected 1 row: {out}");
        assert!(!out.contains("proj-bb"), "sibling rune leaked: {out}");
    }

    /// Fake history: `total` commits, every `nth` of them touching proj-aa.
    fn fake_history(total: usize, nth: usize) -> Vec<LogEntry> {
        (0..total)
            .map(|i| {
                let files: &[&str] = if i % nth == 0 {
                    &["proj/aa--one.md"]
                } else {
                    &["other/zz--noise.md"]
                };
                log_entry(&format!("rev{i}"), files)
            })
            .collect()
    }

    #[test]
    fn walk_stops_early_when_matches_are_dense() {
        let history = fake_history(10_000, 1);
        let mut walked = Vec::new();
        let matched = collect_matching_entries(
            |n| {
                walked.push(n);
                Ok(history.iter().take(n).cloned().collect())
            },
            Some("proj-aa"),
            None,
            None,
            5,
        )
        .expect("collect");
        assert_eq!(matched.len(), 5);
        assert_eq!(walked, vec![5], "should not walk past the first batch");
    }

    #[test]
    fn walk_grows_until_enough_matches() {
        // Only every 10th commit matches, so 5 matches need ~50 commits walked.
        let history = fake_history(10_000, 10);
        let mut walked = Vec::new();
        let matched = collect_matching_entries(
            |n| {
                walked.push(n);
                Ok(history.iter().take(n).cloned().collect())
            },
            Some("proj-aa"),
            None,
            None,
            5,
        )
        .expect("collect");
        assert_eq!(matched.len(), 5);
        let deepest = *walked.last().expect("at least one walk");
        assert!(
            deepest >= 41,
            "walk too shallow to find 5 matches: {walked:?}"
        );
        assert!(
            deepest < 10_000,
            "walk should stop well short of full history: {walked:?}"
        );
    }

    #[test]
    fn walk_stops_at_history_root_when_matches_are_scarce() {
        // Nothing matches: the walk must terminate at the root, not loop forever.
        let history = fake_history(100, 1000);
        let mut walked = Vec::new();
        let matched = collect_matching_entries(
            |n| {
                walked.push(n);
                Ok(history.iter().take(n).cloned().collect())
            },
            Some("proj-nope"),
            None,
            None,
            5,
        )
        .expect("collect");
        assert!(matched.is_empty(), "nothing should match");
        assert!(
            *walked.last().expect("at least one walk") >= 100,
            "should have reached the root: {walked:?}"
        );
    }

    #[test]
    fn truncate_noop_when_within_width() {
        assert_eq!(table::truncate("short title", 20), "short title");
        assert_eq!(table::truncate("exact", 5), "exact");
    }

    #[test]
    fn truncate_long_ascii() {
        let out = table::truncate("a very long title that overflows", 12);
        assert_eq!(out, "a very long…");
        assert_eq!(out.width(), 12);
    }

    #[test]
    fn truncate_wide_chars_stays_within_width() {
        // CJK chars are 2 columns wide; truncation must count display width,
        // not chars or bytes, and must not split a wide char.
        let out = table::truncate("日本語のタイトルです", 10);
        assert!(out.ends_with('…'));
        assert!(out.width() <= 10);
    }

    #[test]
    fn strip_show_injections_removes_decorations() {
        let shown = concat!(
            "# Rune\n\n",
            "## Description\n",
            "Edited by Test User on Jul 24 at 3:40pm\n\n",
            "Body.\n\n",
            "## Notes\n",
            "pending uncommitted changes\n\n",
            "## Comments\n",
            "On Jul 24 at 3:40pm by Test User\n\n",
            "first\n",
            "---\n",
            "<not committed>\n\n",
            "second\n",
            "deps:\n",
            "  proj-abc (todo)\n",
            "child_total=1 child_done=0 child_in_progress=0 child_todo=1 complete_pct=0.0\n",
            "children:\n",
            "  proj-abc (todo)\n",
        );
        assert_eq!(
            strip_show_injections(shown),
            concat!(
                "# Rune\n\n",
                "## Description\n\n",
                "Body.\n\n",
                "## Notes\n\n",
                "## Comments\n\n",
                "first\n\n",
                "---\n\n",
                "second\n",
            )
        );
    }

    #[test]
    fn strip_show_injections_keeps_lookalike_body_text() {
        // Same words, wrong shape or wrong position — all of it is real body text
        let body = concat!(
            "# Rune\n\n",
            "## Description\n\n",
            "Edited by Test User on Tuesday\n",
            "Edited by Test User on Jul 24 at 3:40pm\n\n",
            "On Jul 24 at 3:40pm by Test User\n\n",
            "```\n",
            "## Fenced\n",
            "Edited by Test User on Jul 24 at 3:40pm\n",
            "```\n\n",
            "deps:\n",
            "  proj-abc (todo)\n\n",
            "Trailing prose keeps the deps list in the body.\n",
        );
        assert_eq!(strip_show_injections(body), body);
    }
}
