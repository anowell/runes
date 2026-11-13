set dotenv-load
set positional-arguments

cli *args:
	cargo run -p runes -- {{args}}

fix:
	cargo clippy --fix
	cargo fmt

check:
    cargo check

# Local CI: format, lints, tests, and the small benchmark tier.
ci:
	cargo fmt --check
	cargo clippy --all-targets -- -D warnings
	cargo test
	cargo bench -p runes-bench -- --tier small

# Benchmarks at a tier: small, standard, or smoke-1m.
bench tier="small":
	cargo bench -p runes-bench -- --tier {{tier}}
