# roboperp-engine

The Rust **Execution Plane** for a trading bot. Its goal is to reach verified
parity with the existing NestJS `sampleBot` (the reference oracle), measured by
the reproducible gap harness described in `ARCHITECTURE.md` §15.

This is a Cargo workspace. Two documents govern the work:

- `ARCHITECTURE.md` — architecture, safety invariants, paper model, and the
  reproducible gap-measurement harness.
- `AGENTS.md` — engineering rules (Never crash, pure Rust with confirmed
  exceptions, testing discipline) and the `This repository` layout/checks.

## Checks

```bash
cargo xtask ci          # fmt, clippy, test, roots, layers, gap
cargo xtask gap         # run the parity comparator (writes gap-report.json)
cargo xtask roots       # verify crate-root forbid/deny attributes
cargo xtask layers      # verify dependency layering
```

The trace schema (`trace/v1`) is defined as `serde` types in
`crates/domain/src/trace.rs` and as a committed JSON Schema in
`crates/domain/schema/trace-v1.schema.json`; a test keeps them in lockstep.

Sample golden traces live under `traces/v1/` and are regenerated with:

```bash
cargo run -p domain --example gen_fixture -- --engine samplebot > traces/v1/samplebot.ndjson
cargo run -p domain --example gen_fixture -- --engine roboperp  > traces/v1/roboperp.ndjson
```
