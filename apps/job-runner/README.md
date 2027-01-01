# Word-count jobs

From the repository root, with the Rust toolchain in `rust-toolchain.toml`, run

```sh
cargo run --locked --manifest-path apps/job-runner/Cargo.toml -- count these three
cargo test --locked --manifest-path apps/job-runner/Cargo.toml
```

The first command prints `3 words`. This directory is its own Cargo workspace.
It uses Stroma 0.1.2 from crates.io and needs no other Funga checkout.

Follow [the published guide](https://docs.rs/funga-stroma/0.1.2/funga_stroma/guide/)
from **A first plugin** to **Sending**. In [src/lib.rs](src/lib.rs), the
`Jobs` face exposes a submission handle and a read-only snapshot of the latest
completion. Submit a job with a caller-chosen ID. The first actor counts
whitespace-separated words and uses `hand_on` to pass the caller to the
private completion handler. That handler records the ID and count together,
then Stroma delivers the reply after commit.

Each caller gets its own answer. Another job can replace the snapshot at any
time. The queue has eight places of 1,024 encoded bytes each, including the
ID and string framing. An oversized request returns `TooLarge` before the
handler runs. A timeout is different. The job could already have started.

[The integration tests](tests/runner.rs) use the same plugin with a stepped
clock and with two native workers. They wait for the reply, check the
snapshot, verify a refusal leaves it unchanged, then submit an empty job.
