//! `chat-driver` — Long-lived flat JSONL test driver over stdin/stdout.
//!
//! Optional fault-injection mode (for checking test sensitivity): pass `--mutant <name>`
//! or set `CHAT_MUTANT=<name>` (for example `double-have`, `pres-to-left`,
//! `store-unverified`, `pending-stale`, `unread-own`, `rewrite-log`, or any crypto fault name).

use chat_harness::{DriverSession, load_crypto_sym_wasm, load_room_wasm, parse_crypto_mutant_name, parse_mutant_name};
use chat_proto::{CRYPTO_MUTANT_NONE, MUTANT_NONE};
use std::io::{self, BufRead, Write};
use std::process::ExitCode;

fn parse_cli_mutant() -> Result<String, String> {
    let mut mutant = std::env::var("CHAT_MUTANT").unwrap_or_default();
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--mutant" => {
                mutant = it.next().ok_or_else(|| "--mutant requires a value".to_string())?;
            }
            other => return Err(format!("unknown argument `{other}`")),
        }
    }
    Ok(mutant)
}

fn main() -> ExitCode {
    let mutant_name = match parse_cli_mutant() {
        Ok(m) => m,
        Err(e) => {
            let _ = writeln!(io::stderr(), "chat-driver argument error: {e}");
            return ExitCode::FAILURE;
        }
    };
    let (mutant_code, crypto_mutant_code) = if let Ok(c) = parse_mutant_name(&mutant_name) {
        (c, CRYPTO_MUTANT_NONE)
    } else if let Ok(c_enc) = parse_crypto_mutant_name(&mutant_name) {
        (MUTANT_NONE, c_enc)
    } else {
        let _ = writeln!(io::stderr(), "chat-driver mutant error: unknown mutant `{mutant_name}`");
        return ExitCode::FAILURE;
    };

    let (wasm_path, wasm_bytes) = match load_room_wasm() {
        Ok(loaded) => loaded,
        Err(e) => {
            let _ = writeln!(io::stderr(), "chat-driver startup error: {e}");
            return ExitCode::FAILURE;
        }
    };

    let crypto_sym_bytes = load_crypto_sym_wasm().ok().map(|(_, b)| b);
    let mut session =
        DriverSession::with_encrypted_crypto(wasm_bytes, crypto_sym_bytes, mutant_code, crypto_mutant_code);
    let _ = writeln!(
        io::stderr(),
        "chat-driver: loaded {} (sha256={}, mutant={})",
        wasm_path.display(),
        session.wasm_sha256(),
        if mutant_name.is_empty() { "none" } else { &mutant_name }
    );
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut out = stdout.lock();

    for line_res in stdin.lock().lines() {
        let line = match line_res {
            Ok(l) => l,
            Err(e) => {
                let _ = writeln!(io::stderr(), "chat-driver stdin read error: {e}");
                session.shutdown();
                return ExitCode::FAILURE;
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let resp = session.handle_line(trimmed);
        if writeln!(out, "{resp}").is_err() || out.flush().is_err() {
            break;
        }
    }

    session.shutdown();
    ExitCode::SUCCESS
}
