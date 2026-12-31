# Change ClearPipe itself

For assistants that change the Rust code. You do not need this page to write a pipeline. Small models can only do very small changes that have an example to copy.

## Where is the code

| Want to modify | Location |
| --- | --- |
| Reading and writing `.pipe.md` | `dev/crates/pipemd` |
| node configuration, validation, parameter, `lint`, personal data tracking | `dev/crates/ir` |
| node execution | `dev/crates/engine/src/runner.rs` and `runner/` |
| Independent algorithms (SCD2, FSM, waterfall, etc.) | `dev/crates/operators` |
| File formats and databases | `dev/crates/connectors` |
| schedule | `dev/crates/scheduler` |
| Commands | `dev/crates/cli` |
| Web server; page | `dev/crates/ui`; `dev/web/` |
| Design history, baseline, installation packages | `dev/crates/versions` |
| account and login; new API addresses must specify roles in `access.rs` | `dev/crates/accounts`; `dev/crates/ui/src/signin.rs`, `access.rs` |
| Testing the entire pipeline | `dev/crates/devx/tests` |

## Rules

1. Read the page in `docs/` about the part you change first: it says how that part has to behave.
2. A run has two steps: `stage_pipeline` only calculates and writes temporary files; only `publish_run` changes anything outside. Code that modifies the database, `state/`, or production files must only be placed in `publish_run`.
3. Process data in batches; do not collect the entire input into memory.
4. Unknown configurations must throw an error using `known_keys`; they cannot be ignored. Use `one_of` for fixed options.
5. Identical inputs must produce identical outputs, including the order of rows.
6. Amounts must not use floating-point numbers.
7. Error messages must explain where the error occurred and how to fix it.
8. Work on a branch, not on `main`.

## Adding a node

Copy `transform.unpivot`. It is the simplest complete example. Use `grep -rn "TransformUnpivot\|transform.unpivot" dev/crates dev/web` to find every occurrence:

1. `dev/crates/ir/src/compiler.rs`: Add an item to `StageKind`; complete `type_name` and `inputs`; add a line in `parse_stage` writing `parse_…`.
2. `dev/crates/ir/src/lineage.rs`: Which columns each node's column is derived from; new nodes must be added here. Both personal data (`pii.rs`) and the data dictionary (`dictionary.rs`) use it.
3. `dev/crates/engine/src/runner/<name>.rs`: Execution. Add an item to both `run_stage` and `upstream_counts` in `runner.rs`.
4. `dev/crates/engine/src/testing.rs`: make `clearpipe test` support it.
5. `dev/crates/ui/src/model.rs`, `dev/crates/ui/src/server.rs`: the output columns, and the template of the new node.
6. `dev/web/index.html`, `dev/web/settings.js`: Page lists and settings tables; new text goes into `text.js`. `cargo test -p ui` fails when a setting is missing; put one that you leave out on purpose into `ELSEWHERE` in `dev/crates/ui/src/coverage.rs`, with the reason.
7. `dev/crates/devx/tests/nodes.rs`: Test normal, empty input, null values, and incorrect settings.
8. `docs/NODES.md` and `docs/ai/`: Explanations and executable examples.

If a `match` arm is missing, compilation will error and indicate the location.

## Check

```
cd dev
cargo test -p ir
cargo test -p devx --test nodes
cargo test --workspace
../docs/ai/check.sh
```

Run only the relevant one during development; run all four before completion. `docs/ai/check.sh` uses the newly compiled executable; run `cargo build -p cli` in `dev/` first.

Database tests are skipped by default and require a test database to run; the method is described at the beginning of `dev/crates/devx/tests/databases.rs`. If not run, an explanation must be provided.

## The build cache (`dev/target`)

Only the cache of `main` is kept; that of a branch is deleted when the branch is finished. Run these in a worktree of the repo:

| When | Command |
| --- | --- |
| After making a branch, before its first build | `dev/scripts/cache.sh start`: copies the compiled libraries from `main` |
| After the branch is merged into `main` | `dev/scripts/cache.sh done`: deletes the cache of this worktree. It refuses when the branch is not merged, or is being compiled |
| Then | `dev/scripts/cache.sh main`: refreshes the cache of `main`. Above 40 GB it is deleted and made again, because cargo never deletes old versions |
| To see what takes the space | `dev/scripts/cache.sh list` |

Do not leave a `CARGO_TARGET_DIR` in a temporary folder.

Measured on an M6 Mac on 2026-12-29, for compiling all tests: 112 seconds from nothing, 35 seconds after copying. A cache is about 15 GB, of which our own crates take about 12 GB. Cargo always compiles those again in another folder, so only the libraries are copied.
