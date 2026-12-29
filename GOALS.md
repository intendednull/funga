# Funga

Funga is a family of Rust libraries for building applications out of actors. Stroma runs the actors. Mycena builds interfaces from plugins. Other plugins provide storage, networking, processes and terminals. We develop these libraries together so a change to the runtime can travel with its callers and tests.

## What matters, in order

1. **Keep state correct when work fails.** The runtime owns state. One group writes each state, and plugins pass handles explicitly. A failed handler rolls back staged writes and sends. A local cache can disappear on a crash. A call already made or an outside effect cannot be rolled back. Make these boundaries visible.
2. **Make overload and lifetime visible.** A handler never waits for queue space. Tasks can wait. A successful send tells you about admission. When completion matters, ask or watch the result. A new run may reuse a name, so delayed work must still identify the run it belongs to.
3. **Make behavior testable.** Run the same assembly with a seeded, stepped runtime and with real workers. Compare native plugins with WebAssembly modules wherever they share a contract. Exercise refusal, replacement and failure as well as success.
4. **Let working applications drive the API.** Use the chat, desktop interfaces and other real workloads to find missing pieces. Keep application-specific features with their callers until another application needs them.

## Next and later

For **0.2.0**, first settle how sends meet a starting or missing family member and how a group updates two states together. Use those rules to supervise processes and terminals, recover network and UI state after failure, run the chat relay on Armillaria and keep window input ordered under pressure. The examples should teach the same practices the libraries support.

Later work includes narrowing differences between native and module queues, deciding how interrupted work can safely resume and letting applications supply custom UI surfaces.

The crates are early. We allow breaking changes at minor versions and explain migrations in [CHANGES.md](CHANGES.md). There is no stable API or production guarantee yet. Load only modules you trust.
