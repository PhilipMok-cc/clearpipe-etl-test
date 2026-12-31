# Contributing

Bug reports are the most useful thing right now, above all with a small pipeline and a few invented rows
that show the problem. Never attach real data.

For a larger change, open an issue first, so that nobody works for nothing.

## Build and test

You need Rust 1.95 or newer, a C and C++ compiler, CMake and Perl. On a Mac, `xcode-select --install` gives
you the compiler and Perl. Python 3 is used by one of the checks.

```bash
cd dev
cargo build -p cli
cargo test --workspace
../docs/ai/check.sh
```

`docs/ai/check.sh` runs every example of the guide. Tests that need a database, S3, SFTP or Kafka server are
skipped; the first lines of each test file say how to run them. Say in the pull request what you did not run.

[AGENTS.md](AGENTS.md) says which folder holds what.

## Rules

- Amounts never pass through floating-point numbers.
- The same input gives the same output, in the same order.
- An unknown setting is an error, not something to ignore.
- An error says what is wrong, where, and what to do.
- Nothing outside the work folder changes before all checks have passed.
- A new text on a page goes into English, Chinese and Japanese; see [docs/LANGUAGES.md](docs/LANGUAGES.md).
- Do not weaken a test to make it pass.

Contributions are accepted under the Apache License 2.0.
