set dotenv-load
set positional-arguments

cli *args:
	cargo run -p runes -- {{args}}

fix:
	cargo clippy --fix
	cargo fmt

check:
    cargo check

# Local CI: format, lints, tests, and the small benchmark tier. Runs in a
# minimal environment, so neither the dotenv file nor the caller's shell
# (agent markers, RUNES_*, CARGO_TARGET_DIR) reaches the tests.
ci:
	env -i PATH="$PATH" HOME="$HOME" TMPDIR="${TMPDIR:-/tmp}" USER="${USER:-}" \
		CARGO_HOME="${CARGO_HOME:-$HOME/.cargo}" RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}" \
		sh -c 'cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test && cargo bench -p runes-bench -- --tier small'

# Benchmarks at a tier: small, standard, or smoke-1m.
bench tier="small":
	cargo bench -p runes-bench -- --tier {{tier}}
