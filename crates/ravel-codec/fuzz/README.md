# ravel-codec fuzzing

Coverage-guided (libFuzzer) fuzz target for the `.cidx` derived-index reader
(docs/adrs/5255-persistent-count-index.md decisions 3 and 4): the tail parser
(`didx::parse_tail`), the DICT block lookup and decode
(`ParsedTail::lookup_term`, `ParsedTail::dict_entries`, `decode_dict_block`)
and the payload decoder (`ParsedTail::decode_payload`, `decode_payload`). It
complements the stable-toolchain proptests in `crates/ravel-codec/tests/didx.rs`
(`cidx_mutation_never_gives_a_wrong_count` and the corrupt-range tests): those
replay a bounded catalog of mutations, while libFuzzer explores the input space
under coverage feedback. This is a separately-invoked check; it is **not** part
of `cargo test -p ravel-codec` or the repository gate sequence. The nightly
`fuzz-nightly` workflow runs it.

## Why this is a separate workspace

`cargo-fuzz` and `libfuzzer-sys` require a **nightly** toolchain and sanitizer
build flags. This crate declares its own `[workspace]` in `Cargo.toml`, which
detaches it from the root workspace, so the root build never needs nightly.
Run every command below from **inside this `fuzz/` directory**.

## One-time setup

```sh
rustup toolchain install nightly
cargo install cargo-fuzz
```

## Targets

| Target        | Entry point(s) fuzzed |
| ------------- | --------------------- |
| `decode_cidx` | `parse_tail` over the whole input and over a declared size, then every DICT block and payload a parsed tail names; `decode_dict_block` and `decode_payload` on raw input |

## Running a target

```sh
cargo +nightly fuzz run decode_cidx -- -max_total_time=60
```

The checked-in seed `corpus/decode_cidx/cidx_object` is a valid object bound to
the target's `BINDING`, so mutations start past every crc. The test
`fuzz_seed_object_still_decodes` keeps it readable. Crash reproducers under
`artifacts/` are git-ignored. Reproduce a crash with:

```sh
cargo +nightly fuzz run decode_cidx artifacts/decode_cidx/<crash-file>
```

A finding is any panic, timeout, or sanitizer report: every entry point must
reject malformed input with a typed `DidxError`.
