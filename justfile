doc-no-all-features:
	RUSTDOCFLAGS="--cfg docsrs" cargo +nightly doc --no-deps -p chilen_backend -p bg-atomic-writer

doc:
	RUSTDOCFLAGS="--cfg docsrs" cargo +nightly doc --no-deps -p chilen_backend -p bg-atomic-writer --all-features

open-doc:
	RUSTDOCFLAGS="--cfg docsrs" cargo +nightly doc --no-deps -p chilen_backend -p bg-atomic-writer --all-features --open

clippy:
	cargo clippy --workspace --all-targets --all-features -- -D warnings
	cargo clippy --workspace --all-targets --no-default-features -- -D warnings

test:
	cargo test --workspace --all-features
	cargo test --workspace --no-default-features --features codec-wav

check:
	cargo fmt --check --all
	just clippy
	just test
	just doc-no-all-features
	just doc
	cargo deny check

fmt:
	cargo fmt --all

loc:
	cloc src/
