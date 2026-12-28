//! Compile-fail soundness test:
//! `Local<T>` must not be `Sync` when `T` is `Send + !Sync` (e.g. `Cell<u32>`),
//! preventing cross-thread data races via `&Local<Cell<u32>>` / `std::thread::scope`.
use std::cell::Cell;

fn assert_send<T: Send>() {}
fn assert_sync<T: Sync>() {}

fn main() {
    // `Local<Cell<u32>>` is `Send` (safe to move across threads when exclusively owned).
    assert_send::<funga_stroma::Local<Cell<u32>>>();
    // `Local<Cell<u32>>` must not be `Sync`.
    assert_sync::<funga_stroma::Local<Cell<u32>>>();
}
