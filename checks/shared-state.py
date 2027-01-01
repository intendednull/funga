#!/usr/bin/env python3
"""Check apps, modules, examples, and doc code blocks for unlabelled shared state or lost sends.

Scans whole Rust tokens across lines (ignoring comments and string/char literals) in:
- apps/**/*.rs
- modules/**/*.rs
- crates/*/examples/**/*.rs
- Rust fenced code blocks inside `///` and `//!` doc comments across crates, apps, modules,
  and examples
- Rust fenced code blocks inside README.md files

Flags:
1. Discarded `try_send` / `try_send_dynamic` results (`let _ = ...`, `_ = ...`, `drop(...)`,
   `....ok();`, `....unwrap_or_default();`, and unused `let _name = ...` bindings) unless
   labelled with `// may be lost: <who makes up for the loss>`.
2. Shared mutable state, locks, OS threads, and non-Stroma channels (`Mutex`, `RwLock`,
   `Condvar`, `Barrier`, `Atomic*`, `OnceLock` holding a mutable type, `static mut`,
   `thread::spawn`, `thread::scope`, `spawn_scoped`, `thread::Builder`, `std::sync::mpsc`,
   `async_channel`, `crossbeam`, `flume`, `parking_lot`, and `use ... as ...` aliases of them)
   unless labelled with `// outside the runtime: <who owns it>`.

A reason on a `type` alias or `use ... as ...` import covers all of its later uses in the file.

Known blind spots (left out to keep the checker token-based without macro expansion or type
resolution):
- Items generated inside `macro_rules!` or procedural macros.
- Re-exported aliases (`pub type` / `pub use`) used under their alias in another file.
- Indirect discards through helper functions, pattern matches (`if let Ok(()) = ...`), or
  non-`_` bindings ignored after being moved elsewhere.
"""

from __future__ import annotations

import argparse
import os
import pathlib
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from typing import Sequence

# Internal test fixtures (modules/test-*) and integration test suites (*/tests/*) are excluded,
# matching crates/*/tests/ and checks/.
TEST_FIXTURE_PREFIXES = ("modules/test-",)

ATOMIC_RE = re.compile(r"^Atomic(Bool|I8|I16|I32|I64|Isize|U8|U16|U32|U64|Usize|Ptr)$")
LOCK_IDENTS = frozenset({"Mutex", "RwLock", "Condvar", "Barrier", "FairMutex", "ReentrantMutex"})
MUTABLE_IN_ONCELOCK = frozenset(
    {
        "Mutex",
        "RwLock",
        "Barrier",
        "FairMutex",
        "ReentrantMutex",
        "Cell",
        "RefCell",
        "UnsafeCell",
        "Sender",
        "SyncSender",
        "Receiver",
        "parking_lot",
        "flume",
    }
)
RUST_DOC_TAGS = frozenset(
    {
        "rust",
        "no_run",
        "ignore",
        "should_panic",
        "compile_fail",
        "edition2015",
        "edition2018",
        "edition2021",
        "edition2024",
        "standalone_crate",
        "custom",
    }
)
CHANNEL_MODULE_EXPORTS: dict[str, frozenset[str]] = {
    "mpsc": frozenset({"channel", "sync_channel", "Sender", "SyncSender", "Receiver"}),
    "async_channel": frozenset({"bounded", "unbounded", "Sender", "Receiver"}),
    "crossbeam_channel": frozenset({"bounded", "unbounded", "Sender", "Receiver", "tick", "after"}),
    "flume": frozenset({"bounded", "unbounded", "Sender", "Receiver", "Selector"}),
    "parking_lot": frozenset({"Mutex", "RwLock", "Condvar", "FairMutex", "ReentrantMutex", "Once"}),
}
THREAD_EXPORTS = frozenset({"spawn", "Builder", "scope"})
RESTRICTED_MODULES = frozenset({"mpsc", "async_channel", "crossbeam_channel", "flume", "parking_lot"})

MARK_OUTSIDE = "outside the runtime:"
MARK_LOST = "may be lost:"


@dataclass(frozen=True)
class Token:
    kind: str  # "IDENT", "PUNCT", "LIT"
    text: str
    line: int


@dataclass(frozen=True)
class Comment:
    start_line: int
    end_line: int
    text: str


@dataclass(frozen=True)
class Finding:
    path: str
    line: int
    category: str  # "lost-send" | "shared-state"
    what: str
    mark: str

    def format(self) -> str:
        return f"{self.path}:{self.line}: {self.what} (explain with `// {self.mark} ...`)"


def _is_ident_start(ch: str) -> bool:
    return ch.isalpha() or ch == "_"


def _is_ident_cont(ch: str) -> bool:
    return ch.isalnum() or ch == "_"


def tokenize_rust(source: str, line_numbers: Sequence[int] | None = None) -> tuple[list[Token], list[Comment]]:
    """Lex Rust source into whole tokens and comments, skipping string/char literal bodies."""
    tokens: list[Token] = []
    comments: list[Comment] = []
    n = len(source)
    i = 0
    raw_line = 1

    def map_line(idx: int) -> int:
        if line_numbers is None:
            return idx
        if 1 <= idx <= len(line_numbers):
            return line_numbers[idx - 1]
        return line_numbers[-1] if line_numbers else idx

    while i < n:
        ch = source[i]

        # Whitespace
        if ch in " \t\r\n":
            if ch == "\n":
                raw_line += 1
            i += 1
            continue

        # Line comment
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            start_line = map_line(raw_line)
            j = i + 2
            while j < n and source[j] != "\n":
                j += 1
            comments.append(Comment(start_line, start_line, source[i + 2 : j]))
            i = j
            continue

        # Nested block comment
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            start_line = map_line(raw_line)
            depth = 1
            j = i + 2
            while j < n and depth > 0:
                if source[j] == "\n":
                    raw_line += 1
                    j += 1
                elif source[j] == "/" and j + 1 < n and source[j + 1] == "*":
                    depth += 1
                    j += 2
                elif source[j] == "*" and j + 1 < n and source[j + 1] == "/":
                    depth -= 1
                    j += 2
                else:
                    j += 1
            end_line = map_line(raw_line)
            comments.append(Comment(start_line, end_line, source[i + 2 : max(i + 2, j - 2)]))
            i = j
            continue

        # Raw string literal: r"...", r#"..."#, br#"..."#, cr#"..."#
        raw_prefix = None
        if ch == "r":
            raw_prefix = 1
        elif ch in ("b", "c") and i + 1 < n and source[i + 1] == "r":
            raw_prefix = 2
        if raw_prefix is not None:
            k = i + raw_prefix
            hashes = 0
            while k < n and source[k] == "#":
                hashes += 1
                k += 1
            if k < n and source[k] == '"':
                start_line = map_line(raw_line)
                k += 1
                closing = '"' + ("#" * hashes)
                while k < n:
                    if source[k] == "\n":
                        raw_line += 1
                        k += 1
                    elif source.startswith(closing, k):
                        k += len(closing)
                        break
                    else:
                        k += 1
                tokens.append(Token("LIT", '""', start_line))
                i = k
                continue

        # Normal / byte / C string literal
        str_prefix = None
        if ch == '"':
            str_prefix = 0
        elif ch in ("b", "c") and i + 1 < n and source[i + 1] == '"':
            str_prefix = 1
        if str_prefix is not None:
            start_line = map_line(raw_line)
            k = i + str_prefix + 1
            while k < n:
                if source[k] == "\\":
                    if k + 1 < n and source[k + 1] == "\n":
                        raw_line += 1
                    k += 2
                elif source[k] == '"':
                    k += 1
                    break
                else:
                    if source[k] == "\n":
                        raw_line += 1
                    k += 1
            tokens.append(Token("LIT", '""', start_line))
            i = k
            continue

        # Byte char literal b'...'
        if ch == "b" and i + 1 < n and source[i + 1] == "'":
            start_line = map_line(raw_line)
            k = i + 2
            while k < n:
                if source[k] == "\\":
                    k += 2
                elif source[k] == "'":
                    k += 1
                    break
                else:
                    if source[k] == "\n":
                        raw_line += 1
                    k += 1
            tokens.append(Token("LIT", "''", start_line))
            i = k
            continue

        # Char literal vs lifetime ('a)
        if ch == "'":
            start_line = map_line(raw_line)
            if i + 1 < n and source[i + 1] == "\\":
                k = i + 2
                while k < n and source[k] != "'" and source[k] != "\n":
                    if source[k] == "\\":
                        k += 2
                    else:
                        k += 1
                if k < n and source[k] == "'":
                    k += 1
                tokens.append(Token("LIT", "''", start_line))
                i = k
                continue
            if i + 2 < n and source[i + 2] == "'" and source[i + 1] != "\n":
                tokens.append(Token("LIT", "''", start_line))
                i += 3
                continue
            # Lifetime token: consume 'ident as a single PUNCT/LIT so it never looks like an ident
            k = i + 1
            if k < n and _is_ident_start(source[k]):
                k += 1
                while k < n and _is_ident_cont(source[k]):
                    k += 1
                tokens.append(Token("LIFETIME", source[i:k], start_line))
                i = k
                continue
            tokens.append(Token("PUNCT", "'", start_line))
            i += 1
            continue

        # Raw identifier r#ident
        if ch == "r" and i + 2 < n and source[i + 1] == "#" and _is_ident_start(source[i + 2]):
            k = i + 3
            while k < n and _is_ident_cont(source[k]):
                k += 1
            tokens.append(Token("IDENT", source[i + 2 : k], map_line(raw_line)))
            i = k
            continue

        # Identifier / keyword
        if _is_ident_start(ch):
            k = i + 1
            while k < n and _is_ident_cont(source[k]):
                k += 1
            tokens.append(Token("IDENT", source[i:k], map_line(raw_line)))
            i = k
            continue

        # Number literal
        if ch.isdigit():
            k = i + 1
            while k < n and (source[k].isalnum() or source[k] == "_"):
                k += 1
            tokens.append(Token("LIT", source[i:k], map_line(raw_line)))
            i = k
            continue

        # Two-char punctuation we care about
        if i + 1 < n and source[i : i + 2] in ("::", "->", "=>", "..", "==", "!=", "<=", ">=", "&&", "||"):
            tokens.append(Token("PUNCT", source[i : i + 2], map_line(raw_line)))
            i += 2
            continue

        tokens.append(Token("PUNCT", ch, map_line(raw_line)))
        i += 1

    return tokens, comments


def _has_valid_reason(comment_text: str, mark: str) -> bool:
    """Require the exact mark followed by a concrete explanation (at least 2 words / 8 chars)."""
    low = comment_text.lower()
    idx = low.find(mark)
    if idx == -1:
        return False
    reason = comment_text[idx + len(mark) :].strip()
    # Strip trailing punctuation/markers and check for at least two meaningful words.
    words = [w for w in re.split(r"\s+", reason) if any(c.isalnum() for c in w)]
    return len(words) >= 2 and len("".join(words)) >= 6


def _is_labelled(
    hit_line: int,
    stmt_start_line: int,
    mark: str,
    comments_by_line: dict[int, list[str]],
    attr_lines: set[int],
) -> bool:
    """Check same line as hit/statement, or contiguous comment block directly above statement."""
    # Check any comment on the hit line or statement start line (or lines between them).
    for ln in range(stmt_start_line, hit_line + 1):
        for txt in comments_by_line.get(ln, ()):
            if _has_valid_reason(txt, mark):
                return True
    # Walk upwards from stmt_start_line - 1 across contiguous comments and #[...] attributes.
    ln = stmt_start_line - 1
    while ln >= 1:
        if ln in comments_by_line:
            for txt in comments_by_line[ln]:
                if _has_valid_reason(txt, mark):
                    return True
            ln -= 1
        elif ln in attr_lines:
            ln -= 1
        else:
            break
    return False


def _attribute_lines(tokens: Sequence[Token]) -> set[int]:
    """Return line numbers belonging to `#[...]` / `#![...]` attributes so comments above them apply."""
    lines: set[int] = set()
    i = 0
    n = len(tokens)
    while i < n:
        if tokens[i].kind == "PUNCT" and tokens[i].text == "#":
            j = i + 1
            if j < n and tokens[j].kind == "PUNCT" and tokens[j].text == "!":
                j += 1
            if j < n and tokens[j].kind == "PUNCT" and tokens[j].text == "[":
                depth = 0
                while j < n:
                    lines.add(tokens[j].line)
                    if tokens[j].kind == "PUNCT":
                        if tokens[j].text == "[":
                            depth += 1
                        elif tokens[j].text == "]":
                            depth -= 1
                            if depth == 0:
                                j += 1
                                break
                    j += 1
                i = j
                continue
        i += 1
    return lines


def _collect_use_statements(
    tokens: Sequence[Token],
) -> tuple[set[int], dict[str, str], list[tuple[int, int, str]]]:
    """Return `use` token indices, bare imported restricted names, and aliased restricted imports.

    Maps bare imported identifier -> origin module ("mpsc", "async_channel", "crossbeam_channel",
    "flume", "parking_lot", "thread") so bare calls like `bounded(1)` or `scope(...)` are caught
    without double-flagging the `use` line itself. Aliased imports of restricted items (such as
    `use std::sync::Mutex as Lock;`) are returned as `(alias_tok_idx, use_start_idx, desc)` so
    the import line itself requires an `// outside the runtime:` reason.
    """
    use_indices: set[int] = set()
    imported: dict[str, str] = {}
    aliased: list[tuple[int, int, str]] = []
    i = 0
    n = len(tokens)
    while i < n:
        if tokens[i].kind == "IDENT" and tokens[i].text == "use":
            start = i
            j = i + 1
            while j < n and not (tokens[j].kind == "PUNCT" and tokens[j].text == ";"):
                j += 1
            end = min(j + 1, n)
            for k in range(start, end):
                use_indices.add(k)
            _walk_use_tree(tokens, start + 1, j, (), start, imported, aliased)
            i = end
            continue
        i += 1
    return use_indices, imported, aliased


def _use_origin(path: Sequence[str]) -> str | None:
    for mod in ("async_channel", "crossbeam_channel", "flume", "parking_lot", "mpsc"):
        if mod in path:
            return mod
    if "crossbeam" in path and "channel" in path:
        return "crossbeam_channel"
    if "thread" in path and ("std" in path or path[0] == "thread"):
        return "thread"
    return None


def _is_restricted_use_leaf(full_path: Sequence[str], origin: str | None) -> bool:
    if not full_path:
        return False
    leaf = full_path[-1]
    if leaf in LOCK_IDENTS or ATOMIC_RE.match(leaf):
        return True
    if leaf in RESTRICTED_MODULES:
        return True
    if len(full_path) >= 2 and full_path[-2] == "crossbeam" and leaf == "channel":
        return True
    if leaf == "thread" and origin == "thread":
        return True
    if origin == "thread" and leaf in THREAD_EXPORTS:
        return True
    if origin in CHANNEL_MODULE_EXPORTS and leaf in CHANNEL_MODULE_EXPORTS[origin]:
        return True
    return False


def _walk_use_tree(
    tokens: Sequence[Token],
    start: int,
    end: int,
    prefix: tuple[str, ...],
    use_start: int,
    imported: dict[str, str],
    aliased: list[tuple[int, int, str]],
) -> None:
    """Recursively parse a Rust `use` tree into bare restricted imports and `as` aliases."""
    segments: list[tuple[int, int]] = []
    depth = 0
    seg_start = start
    for k in range(start, end):
        t = tokens[k]
        if t.kind == "PUNCT":
            if t.text == "{":
                depth += 1
            elif t.text == "}":
                depth = max(0, depth - 1)
            elif t.text == "," and depth == 0:
                if seg_start < k:
                    segments.append((seg_start, k))
                seg_start = k + 1
    if seg_start < end:
        segments.append((seg_start, end))

    for s, e in segments:
        brace = None
        for k in range(s, e):
            if tokens[k].kind == "PUNCT" and tokens[k].text == "{":
                brace = k
                break
        if brace is not None:
            close = _find_matching(tokens, brace, "{", "}")
            if close is not None and close < e:
                sub = tuple(tokens[k].text for k in range(s, brace) if tokens[k].kind == "IDENT")
                _walk_use_tree(tokens, brace + 1, close, prefix + sub, use_start, imported, aliased)
            continue

        as_pos = None
        for k in range(s, e):
            if tokens[k].kind == "IDENT" and tokens[k].text == "as":
                as_pos = k
                break
        path_end = as_pos if as_pos is not None else e
        leaf_idents = [tokens[k].text for k in range(s, path_end) if tokens[k].kind == "IDENT"]
        full_path = list(prefix) + leaf_idents
        while full_path and full_path[-1] == "self":
            full_path.pop()
        if not full_path:
            continue
        origin = _use_origin(full_path)

        if as_pos is not None:
            alias_idx = None
            for k in range(as_pos + 1, e):
                if tokens[k].kind == "IDENT":
                    alias_idx = k
                    break
            if alias_idx is not None and tokens[alias_idx].text != "_" and _is_restricted_use_leaf(full_path, origin):
                aliased.append((alias_idx, use_start, f"{full_path[-1]} as {tokens[alias_idx].text}"))
            continue

        leaf = full_path[-1]
        if origin == "thread" and leaf in THREAD_EXPORTS:
            imported[leaf] = "thread"
        elif origin in CHANNEL_MODULE_EXPORTS and leaf in CHANNEL_MODULE_EXPORTS[origin]:
            imported[leaf] = origin


def _find_matching(tokens: Sequence[Token], open_idx: int, open_ch: str, close_ch: str) -> int | None:
    depth = 0
    for i in range(open_idx, len(tokens)):
        if tokens[i].kind == "PUNCT":
            if tokens[i].text == open_ch:
                depth += 1
            elif tokens[i].text == close_ch:
                depth -= 1
                if depth == 0:
                    return i
    return None


def _expr_tail_is_discarded_try_send(tokens: Sequence[Token], start: int, end: int) -> int | None:
    """Return index of `.try_send`/`.try_send_dynamic` if tokens[start:end] directly evaluates to it."""
    depth = 0
    i = start
    while i < end:
        t = tokens[i]
        if t.kind == "PUNCT":
            if t.text in ("(", "[", "{"):
                depth += 1
            elif t.text in (")", "]", "}"):
                depth -= 1
        if (
            depth == 0
            and t.kind == "IDENT"
            and t.text in ("try_send", "try_send_dynamic")
            and i > start
            and tokens[i - 1].kind == "PUNCT"
            and tokens[i - 1].text == "."
            and i + 1 < end
            and tokens[i + 1].kind == "PUNCT"
            and tokens[i + 1].text == "("
        ):
            close = _find_matching(tokens, i + 1, "(", ")")
            if close is not None and close < end:
                # Allow trailing `.await` and/or `.ok()` / `.unwrap_or_default()` only before `end`.
                k = close + 1
                while k < end:
                    if (
                        k + 1 < end
                        and tokens[k].kind == "PUNCT"
                        and tokens[k].text == "."
                        and tokens[k + 1].kind == "IDENT"
                        and tokens[k + 1].text == "await"
                    ):
                        k += 2
                    elif (
                        k + 3 < end
                        and tokens[k].kind == "PUNCT"
                        and tokens[k].text == "."
                        and tokens[k + 1].kind == "IDENT"
                        and tokens[k + 1].text in ("ok", "unwrap_or_default")
                        and tokens[k + 2].kind == "PUNCT"
                        and tokens[k + 2].text == "("
                        and tokens[k + 3].kind == "PUNCT"
                        and tokens[k + 3].text == ")"
                    ):
                        k += 4
                    else:
                        break
                if k == end:
                    return i
        i += 1
    return None


def _is_type_or_fn_definition_name(tokens: Sequence[Token], idx: int) -> bool:
    if idx > 0 and tokens[idx - 1].kind == "IDENT" and tokens[idx - 1].text in ("fn", "struct", "enum", "trait", "mod"):
        return True
    return False


def _oncelock_holds_mutable(tokens: Sequence[Token], idx: int) -> bool:
    """Check whether `OnceLock` at `idx` has a mutable inner type (`Mutex`, `Atomic*`, `Cell`, etc.)."""
    n = len(tokens)
    # Case 1: `OnceLock<...>` directly after `OnceLock` (or `OnceLock::<...>`)
    j = idx + 1
    if j < n and tokens[j].kind == "PUNCT" and tokens[j].text == "::":
        j += 1
    if j < n and tokens[j].kind == "PUNCT" and tokens[j].text == "<":
        depth = 0
        k = j
        while k < n:
            t = tokens[k]
            if t.kind == "PUNCT" and t.text == "<":
                depth += 1
            elif t.kind == "PUNCT" and t.text == ">":
                depth -= 1
                if depth == 0:
                    break
            elif t.kind == "IDENT" and (t.text in MUTABLE_IN_ONCELOCK or ATOMIC_RE.match(t.text)):
                return True
            k += 1
        return False
    # Case 2: `static FOO: OnceLock<Mutex<...>> = OnceLock::new();` -> handled at the type's `OnceLock<...>`.
    return False


def _binding_unused_in_block(tokens: Sequence[Token], name: str, after_idx: int) -> bool:
    """Return True if local `_name` bound before `after_idx` is never referenced in its block."""
    depth = 0
    n = len(tokens)
    k = after_idx
    while k < n:
        t = tokens[k]
        if t.kind == "PUNCT":
            if t.text == "{":
                depth += 1
            elif t.text == "}":
                if depth == 0:
                    return True
                depth -= 1
        elif t.kind == "IDENT" and t.text == name:
            prev = tokens[k - 1] if k > 0 else None
            if prev is not None and prev.kind == "PUNCT" and prev.text in (".", "::"):
                k += 1
                continue
            # A shadowing `let [mut] _name` at the same block depth ends this binding's scope.
            if depth == 0 and prev is not None and prev.kind == "IDENT":
                if prev.text == "let" or (
                    prev.text == "mut" and k >= 2 and tokens[k - 2].kind == "IDENT" and tokens[k - 2].text == "let"
                ):
                    return True
            return False
        k += 1
    return True


def _find_rhs_end(tokens: Sequence[Token], rhs_start: int) -> int:
    """Find the `;` (or enclosing delimiter) terminating an assignment RHS."""
    depth = 0
    end = rhs_start
    n = len(tokens)
    while end < n:
        if tokens[end].kind == "PUNCT":
            if tokens[end].text in ("(", "[", "{"):
                depth += 1
            elif tokens[end].text in (")", "]", "}"):
                if depth == 0:
                    break
                depth -= 1
            elif depth == 0 and tokens[end].text == ";":
                break
        end += 1
    return end


def check_rust_snippet(
    path: str,
    source: str,
    line_numbers: Sequence[int] | None = None,
) -> list[Finding]:
    """Run all token-based checks on one Rust source snippet."""
    tokens, comments = tokenize_rust(source, line_numbers)
    if not tokens:
        return []

    comments_by_line: dict[int, list[str]] = {}
    for c in comments:
        for ln in range(c.start_line, c.end_line + 1):
            comments_by_line.setdefault(ln, []).append(c.text)

    attr_lines = _attribute_lines(tokens)
    use_indices, imported, aliased = _collect_use_statements(tokens)

    findings: list[Finding] = []
    seen: set[tuple[int, str]] = set()

    def record(hit_idx: int, stmt_start_idx: int, category: str, what: str, mark: str) -> None:
        hit_line = tokens[hit_idx].line
        stmt_line = tokens[stmt_start_idx].line
        key = (hit_line, category)
        if key in seen:
            return
        if _is_labelled(hit_line, stmt_line, mark, comments_by_line, attr_lines):
            return
        seen.add(key)
        findings.append(Finding(path=path, line=hit_line, category=category, what=what, mark=mark))

    for alias_idx, use_start, desc in aliased:
        record(alias_idx, use_start, "shared-state", f"aliased shared-state import `{desc}`", MARK_OUTSIDE)

    n = len(tokens)
    i = 0
    while i < n:
        if i in use_indices:
            i += 1
            continue
        t = tokens[i]

        # --- `let _ = <try_send>` and unused `let _name = <try_send>` ---
        if t.kind == "IDENT" and t.text == "let" and i + 2 < n:
            name_idx = i + 1
            if tokens[name_idx].kind == "IDENT" and tokens[name_idx].text == "mut" and name_idx + 1 < n:
                name_idx += 1
            if tokens[name_idx].kind == "IDENT" and tokens[name_idx].text.startswith("_"):
                binding = tokens[name_idx].text
                k = name_idx + 1
                # Optional type annotation `let _: Result<...> = ...;`
                if k < n and tokens[k].kind == "PUNCT" and tokens[k].text == ":":
                    k += 1
                    depth = 0
                    while k < n:
                        if tokens[k].kind == "PUNCT":
                            if tokens[k].text in ("(", "[", "{", "<"):
                                depth += 1
                            elif tokens[k].text in (")", "]", "}", ">"):
                                depth = max(0, depth - 1)
                            elif depth == 0 and tokens[k].text == "=":
                                break
                        k += 1
                if k < n and tokens[k].kind == "PUNCT" and tokens[k].text == "=":
                    rhs_start = k + 1
                    end = _find_rhs_end(tokens, rhs_start)
                    hit = _expr_tail_is_discarded_try_send(tokens, rhs_start, end)
                    if hit is not None and (binding == "_" or _binding_unused_in_block(tokens, binding, end + 1)):
                        record(
                            hit,
                            i,
                            "lost-send",
                            f"discarded `{tokens[hit].text}` result (`let {binding} = ...`)",
                            MARK_LOST,
                        )

        # --- `_ = <try_send>;` (discard assignment without `let`) ---
        if (
            t.kind == "IDENT"
            and t.text == "_"
            and i + 1 < n
            and tokens[i + 1].kind == "PUNCT"
            and tokens[i + 1].text == "="
            and (i == 0 or (tokens[i - 1].kind == "PUNCT" and tokens[i - 1].text in (";", "{", "=>")))
        ):
            rhs_start = i + 2
            end = _find_rhs_end(tokens, rhs_start)
            hit = _expr_tail_is_discarded_try_send(tokens, rhs_start, end)
            if hit is not None:
                record(hit, i, "lost-send", f"discarded `{tokens[hit].text}` result (`_ = ...`)", MARK_LOST)

        # --- `drop(<expr with try_send(...)>)` ---
        if (
            t.kind == "IDENT"
            and t.text == "drop"
            and not _is_type_or_fn_definition_name(tokens, i)
            and (i == 0 or not (tokens[i - 1].kind == "PUNCT" and tokens[i - 1].text == "."))
            and i + 1 < n
            and tokens[i + 1].kind == "PUNCT"
            and tokens[i + 1].text == "("
        ):
            close = _find_matching(tokens, i + 1, "(", ")")
            if close is not None:
                hit = _expr_tail_is_discarded_try_send(tokens, i + 2, close)
                if hit is not None:
                    record(hit, i, "lost-send", f"discarded `{tokens[hit].text}` result (`drop(...)`)", MARK_LOST)

        # --- `<expr>.try_send(...).ok();` or `.unwrap_or_default();` ---
        if (
            t.kind == "IDENT"
            and t.text in ("try_send", "try_send_dynamic")
            and i > 0
            and tokens[i - 1].kind == "PUNCT"
            and tokens[i - 1].text == "."
            and i + 1 < n
            and tokens[i + 1].kind == "PUNCT"
            and tokens[i + 1].text == "("
        ):
            close = _find_matching(tokens, i + 1, "(", ")")
            if close is not None:
                k = close + 1
                if (
                    k + 1 < n
                    and tokens[k].kind == "PUNCT"
                    and tokens[k].text == "."
                    and tokens[k + 1].kind == "IDENT"
                    and tokens[k + 1].text == "await"
                ):
                    k += 2
                if (
                    k + 4 < n
                    and tokens[k].kind == "PUNCT"
                    and tokens[k].text == "."
                    and tokens[k + 1].kind == "IDENT"
                    and tokens[k + 1].text in ("ok", "unwrap_or_default")
                    and tokens[k + 2].kind == "PUNCT"
                    and tokens[k + 2].text == "("
                    and tokens[k + 3].kind == "PUNCT"
                    and tokens[k + 3].text == ")"
                    and tokens[k + 4].kind == "PUNCT"
                    and tokens[k + 4].text == ";"
                ):
                    method = tokens[k + 1].text
                    # Verify this statement isn't assigning/returning the value.
                    stmt_start = i
                    d = 0
                    while stmt_start > 0:
                        prev = tokens[stmt_start - 1]
                        if prev.kind == "PUNCT":
                            if prev.text in (")", "]", "}"):
                                d += 1
                            elif prev.text in ("(", "[", "{"):
                                if d == 0:
                                    break
                                d -= 1
                            elif d == 0 and prev.text in (";", "=>"):
                                break
                        stmt_start -= 1
                    is_assigned = any(
                        (tokens[m].kind == "PUNCT" and tokens[m].text == "=")
                        or (tokens[m].kind == "IDENT" and tokens[m].text in ("return", "let", "Some", "Ok", "Err"))
                        for m in range(stmt_start, i)
                    )
                    if not is_assigned:
                        record(i, stmt_start, "lost-send", f"discarded `{t.text}` result (`.{method}();`)", MARK_LOST)

        # --- Locks, Condvar & Barrier ---
        if t.kind == "IDENT" and t.text in LOCK_IDENTS and not _is_type_or_fn_definition_name(tokens, i):
            stmt_ln_idx = _find_stmt_idx(tokens, i)
            record(i, stmt_ln_idx, "shared-state", f"shared lock/sync `{t.text}`", MARK_OUTSIDE)

        # --- Atomics ---
        if t.kind == "IDENT" and ATOMIC_RE.match(t.text) and not _is_type_or_fn_definition_name(tokens, i):
            stmt_ln_idx = _find_stmt_idx(tokens, i)
            record(i, stmt_ln_idx, "shared-state", f"shared atomic `{t.text}`", MARK_OUTSIDE)

        # --- OnceLock with something mutable in it ---
        if t.kind == "IDENT" and t.text in ("OnceLock", "OnceCell") and _oncelock_holds_mutable(tokens, i):
            stmt_ln_idx = _find_stmt_idx(tokens, i)
            record(i, stmt_ln_idx, "shared-state", f"`{t.text}` holding mutable state", MARK_OUTSIDE)

        # --- `static mut` ---
        if (
            t.kind == "IDENT"
            and t.text == "static"
            and i + 1 < n
            and tokens[i + 1].kind == "IDENT"
            and tokens[i + 1].text == "mut"
        ):
            record(i, i, "shared-state", "`static mut` global state", MARK_OUTSIDE)

        # --- OS threads (`thread::spawn`, `thread::Builder`, `thread::scope`, `spawn_scoped`, bare imports) ---
        if (
            t.kind == "IDENT"
            and t.text == "thread"
            and i + 2 < n
            and tokens[i + 1].kind == "PUNCT"
            and tokens[i + 1].text == "::"
            and tokens[i + 2].kind == "IDENT"
            and tokens[i + 2].text in ("spawn", "Builder", "scope")
        ):
            stmt_ln_idx = _find_stmt_idx(tokens, i)
            record(i, stmt_ln_idx, "shared-state", f"OS thread `thread::{tokens[i + 2].text}`", MARK_OUTSIDE)

        if t.kind == "IDENT" and t.text == "spawn_scoped" and not _is_type_or_fn_definition_name(tokens, i):
            stmt_ln_idx = _find_stmt_idx(tokens, i)
            record(i, stmt_ln_idx, "shared-state", "OS thread `spawn_scoped`", MARK_OUTSIDE)

        if (
            t.kind == "IDENT"
            and imported.get(t.text) == "thread"
            and not _is_type_or_fn_definition_name(tokens, i)
            and (i == 0 or not (tokens[i - 1].kind == "PUNCT" and tokens[i - 1].text in (".", "::")))
        ):
            stmt_ln_idx = _find_stmt_idx(tokens, i)
            record(i, stmt_ln_idx, "shared-state", f"OS thread `std::thread::{t.text}`", MARK_OUTSIDE)

        # --- Non-Stroma channels & parking_lot ---
        if (
            t.kind == "IDENT"
            and t.text in RESTRICTED_MODULES
            and i + 2 < n
            and tokens[i + 1].kind == "PUNCT"
            and tokens[i + 1].text == "::"
            and tokens[i + 2].kind == "IDENT"
        ):
            stmt_ln_idx = _find_stmt_idx(tokens, i)
            kind_label = "parking_lot primitive" if t.text == "parking_lot" else "channel"
            record(i, stmt_ln_idx, "shared-state", f"{kind_label} `{t.text}::{tokens[i + 2].text}`", MARK_OUTSIDE)

        if (
            t.kind == "IDENT"
            and t.text == "crossbeam"
            and i + 2 < n
            and tokens[i + 1].kind == "PUNCT"
            and tokens[i + 1].text == "::"
            and tokens[i + 2].kind == "IDENT"
            and tokens[i + 2].text == "channel"
        ):
            stmt_ln_idx = _find_stmt_idx(tokens, i)
            record(i, stmt_ln_idx, "shared-state", "channel `crossbeam::channel`", MARK_OUTSIDE)

        if (
            t.kind == "IDENT"
            and imported.get(t.text) in RESTRICTED_MODULES
            and not _is_type_or_fn_definition_name(tokens, i)
            and (i == 0 or not (tokens[i - 1].kind == "PUNCT" and tokens[i - 1].text in (".", "::")))
        ):
            origin = imported[t.text]
            stmt_ln_idx = _find_stmt_idx(tokens, i)
            kind_label = "parking_lot primitive" if origin == "parking_lot" else "channel"
            record(i, stmt_ln_idx, "shared-state", f"{kind_label} `{origin}::{t.text}`", MARK_OUTSIDE)

        i += 1

    return findings


def _find_stmt_idx(tokens: Sequence[Token], idx: int) -> int:
    """Return token index at the start of the statement, field, parameter, or item containing `idx`."""
    depth = 0
    angle_depth = 0
    j = idx
    while j > 0:
        prev = tokens[j - 1]
        if prev.kind == "PUNCT":
            if prev.text in (")", "]", "}"):
                depth += 1
            elif prev.text in ("(", "[", "{"):
                if depth == 0:
                    return j
                depth -= 1
            elif prev.text == ">":
                angle_depth += 1
            elif prev.text == "<":
                angle_depth = max(0, angle_depth - 1)
            elif depth == 0 and prev.text in (";", "=>"):
                return j
            elif depth == 0 and angle_depth == 0 and prev.text == ",":
                return j
        j -= 1
    return 0


def _is_rust_fence(info: str, default_rust: bool) -> bool:
    info = info.strip()
    if not info:
        return default_rust
    parts = [p.strip().lower() for p in re.split(r"[\s,]+", info) if p.strip()]
    if not parts:
        return default_rust
    if parts[0] == "rust":
        return True
    if default_rust:
        return all(p in RUST_DOC_TAGS or p.startswith("ignore=") for p in parts)
    return False


def extract_fenced_rust(
    lines: Sequence[tuple[int, str]],
    default_rust: bool,
    strip_doctest_hash: bool,
) -> list[tuple[str, list[int]]]:
    """Extract Rust fenced code blocks from `(orig_line_no, text)` lines."""
    blocks: list[tuple[str, list[int]]] = []
    in_fence = False
    fence_char = ""
    fence_len = 0
    fence_is_rust = False
    cur_lines: list[str] = []
    cur_nums: list[int] = []

    for orig_no, line in lines:
        stripped = line.lstrip()
        if not in_fence:
            m = re.match(r"^(`{3,}|~{3,})(.*)$", stripped)
            if m:
                fence_char = m.group(1)[0]
                fence_len = len(m.group(1))
                fence_is_rust = _is_rust_fence(m.group(2), default_rust)
                in_fence = True
                cur_lines = []
                cur_nums = []
        else:
            if stripped.startswith(fence_char * fence_len) and stripped.strip(fence_char).strip() == "":
                if fence_is_rust and cur_lines:
                    blocks.append(("\n".join(cur_lines), cur_nums))
                in_fence = False
                cur_lines = []
                cur_nums = []
            elif fence_is_rust:
                code_line = line
                if strip_doctest_hash:
                    ls = code_line.lstrip()
                    if ls == "#":
                        code_line = ""
                    elif ls.startswith("# "):
                        code_line = ls[2:]
                cur_lines.append(code_line)
                cur_nums.append(orig_no)

    return blocks


def extract_doc_comment_blocks(source: str) -> list[tuple[str, list[int]]]:
    """Extract Rust fenced code blocks from `///` and `//!` doc comments in a Rust file."""
    blocks: list[tuple[str, list[int]]] = []
    raw_lines = source.splitlines()
    group: list[tuple[int, str]] = []
    group_prefix: str | None = None

    def flush() -> None:
        nonlocal group, group_prefix
        if group:
            blocks.extend(extract_fenced_rust(group, default_rust=True, strip_doctest_hash=True))
            group = []
            group_prefix = None

    for idx, line in enumerate(raw_lines, start=1):
        s = line.lstrip()
        prefix = None
        if s.startswith("///") and not s.startswith("////"):
            prefix = "///"
        elif s.startswith("//!") and not s.startswith("////"):
            prefix = "//!"

        if prefix is not None:
            if group_prefix is not None and group_prefix != prefix:
                flush()
            group_prefix = prefix
            rest = s[3:]
            if rest.startswith(" "):
                rest = rest[1:]
            group.append((idx, rest))
        else:
            flush()
    flush()
    return blocks


def check_file(root: pathlib.Path, rel: str, scan_code: bool, scan_docs: bool) -> list[Finding]:
    full = root / rel
    try:
        text = full.read_text(encoding="utf-8")
    except OSError:
        return []

    findings: list[Finding] = []
    if rel.endswith(".md"):
        md_lines = list(enumerate(text.splitlines(), start=1))
        for code, nums in extract_fenced_rust(md_lines, default_rust=False, strip_doctest_hash=False):
            findings.extend(check_rust_snippet(rel, code, nums))
        return findings

    if scan_code:
        findings.extend(check_rust_snippet(rel, text, None))
    if scan_docs:
        for code, nums in extract_doc_comment_blocks(text):
            findings.extend(check_rust_snippet(rel, code, nums))
    return findings


def git_repo_files(root: pathlib.Path) -> list[str]:
    """List tracked and untracked non-ignored files so hand runs catch new files before `git add`."""
    res = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        check=True,
        capture_output=True,
    )
    return [entry.decode("utf-8", errors="surrogateescape") for entry in res.stdout.split(b"\0") if entry]


def classify_target(rel: str) -> tuple[bool, bool]:
    """Return `(scan_code, scan_docs)` for a repo-relative path."""
    if (
        rel.startswith("in/")
        or any(rel.startswith(p) for p in TEST_FIXTURE_PREFIXES)
        or "/tests/" in f"/{rel}"
    ):
        return (False, False)
    if rel.endswith("README.md"):
        return (False, True)
    if not rel.endswith(".rs"):
        return (False, False)
    if rel.startswith("apps/") or rel.startswith("modules/"):
        return (True, True)
    if re.match(r"^crates/[^/]+/examples/", rel):
        return (True, True)
    if re.match(r"^crates/[^/]+/src/", rel):
        return (False, True)
    return (False, False)


def scan_repo(root: pathlib.Path) -> list[Finding]:
    findings: list[Finding] = []
    for rel in sorted(set(git_repo_files(root))):
        scan_code, scan_docs = classify_target(rel)
        if scan_code or scan_docs:
            findings.extend(check_file(root, rel, scan_code, scan_docs))
    findings.sort(key=lambda f: (f.path, f.line, f.category))
    return findings


def run_self_tests() -> int:
    """Self-test the checker against synthetic positive and negative fixtures."""
    with tempfile.TemporaryDirectory(prefix="shared-state-test-") as td:
        tmp = pathlib.Path(td)

        def write(rel: str, content: str) -> str:
            p = tmp / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(content, encoding="utf-8")
            return rel

        # 1. Positive fixtures: lost sends & unlabelled locks/threads/channels/atomics/static mut/OnceLock/aliases
        pos_rs = write(
            "apps/demo/src/bad.rs",
            """
use std::sync::{Arc, Barrier, Condvar, Mutex, Mutex as Lock, OnceLock, RwLock};
use std::sync::atomic::AtomicU64;
use std::sync::mpsc::sync_channel;
use async_channel::bounded;
use flume::unbounded as make_flume;

// Comments and strings must never trigger:
// let _ = tx.try_send(x); Mutex::new(0); thread::spawn(|| {});
const NOTE: &str = "let _ = tx.try_send(x); Mutex::new(0); AtomicBool::new(false)";
const RAW: &str = r#"drop(tx.try_send(x)); RwLock::new(1); static mut X: u8 = 0;"#;

static IMMUTABLE_OK: OnceLock<String> = OnceLock::new();

static MUTABLE_BAD: OnceLock<Mutex<Vec<u8>>> = OnceLock::new();
static mut GLOBAL_BAD: u64 = 0;

fn bad_sends(tx: &Sender) {
    let _ = tx.try_send(1);
    let _ = tx
        .try_send(
            2,
        );
    drop(tx.try_send(3));
    tx.try_send(4).ok();
    // Bare mark with no reason must still fail:
    // may be lost:
    let _ = tx.try_send(5);
    _ = tx.try_send(6);
    tx.try_send(7).unwrap_or_default();
    let _r = tx.try_send(8);
}

fn bad_state() {
    // outside the runtime:
    let _a = Arc::new(Mutex::new(Vec::<u8>::new()));
    let _b = RwLock::new(0);
    let _c = Condvar::new();
    let _d = AtomicU64::new(0);
    let _e = std::thread::spawn(|| {});
    let _f = std::thread::Builder::new();
    scope.spawn_scoped(|| {});
    let _g = sync_channel::<u8>(4);
    let _h = bounded::<u8>(4);
    let _i = std::thread::scope(|s| s.spawn(|| {}));
    let _j = Barrier::new(2);
    let _k = flume::bounded::<u8>(4);
    let _l = Lock::new(0);
    let _m = make_flume::<u8>();
}
""",
        )
        pos_findings = check_file(tmp, pos_rs, scan_code=True, scan_docs=True)
        pos_lines = {(f.line, f.category) for f in pos_findings}
        expected_pos = {
            (2, "shared-state"),   # use ... Mutex as Lock
            (6, "shared-state"),   # use flume::unbounded as make_flume
            (15, "shared-state"),  # OnceLock<Mutex<...>>
            (16, "shared-state"),  # static mut
            (19, "lost-send"),     # let _ = tx.try_send(1)
            (21, "lost-send"),     # multiline let _ = tx.try_send(2)
            (24, "lost-send"),     # drop(tx.try_send(3))
            (25, "lost-send"),     # tx.try_send(4).ok();
            (28, "lost-send"),     # empty reason mark
            (29, "lost-send"),     # _ = tx.try_send(6)
            (30, "lost-send"),     # tx.try_send(7).unwrap_or_default();
            (31, "lost-send"),     # unused let _r = tx.try_send(8)
            (36, "shared-state"),  # Mutex with empty reason
            (37, "shared-state"),  # RwLock
            (38, "shared-state"),  # Condvar
            (39, "shared-state"),  # AtomicU64
            (40, "shared-state"),  # thread::spawn
            (41, "shared-state"),  # thread::Builder
            (42, "shared-state"),  # spawn_scoped
            (43, "shared-state"),  # imported sync_channel
            (44, "shared-state"),  # imported bounded
            (45, "shared-state"),  # thread::scope
            (46, "shared-state"),  # Barrier
            (47, "shared-state"),  # flume::bounded
        }
        assert pos_lines == expected_pos, f"positive mismatch:\n  got:      {sorted(pos_lines)}\n  expected: {sorted(expected_pos)}"

        # 2. Negative fixtures: labelled fake disk, commit probe, coalesced wake, labelled alias, used _r
        neg_rs = write(
            "apps/demo/src/good.rs",
            """
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::sync::atomic::{AtomicBool, Ordering};
// outside the runtime: test driver shares aliased lock outside Stroma
use std::sync::Mutex as DriverLock;

// Immutable OnceLock needs no label.
static CONFIG: OnceLock<String> = OnceLock::new();

// outside the runtime: fake disk owned by the test harness to inspect writes after drop
struct FakeDisk(Arc<Mutex<BTreeMap<String, Vec<u8>>>>);

struct ClusterHarness {
    name: String,
    // outside the runtime: fake network state owned by the test driver across runtimes
    net: Arc<Mutex<Vec<u8>>>,
    extra: DriverLock<u8>,
}

fn commit_probe_and_wake(wake: &Sender) {
    // outside the runtime: test probe observes whether at_commit ran on the host thread
    let probe = Arc::new(AtomicBool::new(false));
    let _ = probe;

    // Handled try_send is always fine:
    if let Err(e) = wake.try_send(1) {
        let _ = e;
    }

    // Used _r binding is not a discard:
    let _r = wake.try_send(10);
    if _r.is_err() {
        return;
    }

    // may be lost: pending work stays in state and the next flush coalesces and wakes again
    let _ = wake.try_send(2);

    wake.try_send(3).ok(); // may be lost: coalesced wake superseded by a later state watch

    // may be lost: coalesced wake retried on next timer tick
    _ = wake.try_send(5);
}

fn propagated_send_is_fine(wake: &Sender) -> Result<(), Error> {
    let _ = wake.try_send(4)?;
    Ok(())
}
""",
        )
        neg_findings = check_file(tmp, neg_rs, scan_code=True, scan_docs=True)
        assert not neg_findings, f"unexpected findings on negative fixtures: {neg_findings}"

        # 3. Doc-fence fixture (lib file: library body ignored, doc fence checked)
        doc_rs = write(
            "crates/example/src/lib.rs",
            """
//! ```
//! let _ = tx.try_send(1);
//! let lock = std::sync::Mutex::new(0);
//! // outside the runtime: test harness witness outside Stroma rollback
//! let ok_lock = std::sync::Mutex::new(1);
//! ```
//! ```sh
//! echo "Mutex::new(0); let _ = tx.try_send(1);"
//! ```
use std::sync::Mutex;
pub fn library_internal_lock() {
    let _internal = Mutex::new(0);
}
""",
        )
        doc_findings = check_file(tmp, doc_rs, scan_code=False, scan_docs=True)
        doc_lines = {(f.line, f.category) for f in doc_findings}
        assert doc_lines == {(3, "lost-send"), (4, "shared-state")}, f"doc fence mismatch: {doc_findings}"

        # 4. README.md fixture
        readme = write(
            "README.md",
            """
# Demo

```rust
let _ = to.try_send(Msg);
```

```
let _ = to.try_send(Msg);
```
""",
        )
        md_findings = check_file(tmp, readme, scan_code=False, scan_docs=True)
        assert [(f.line, f.category) for f in md_findings] == [(5, "lost-send")], f"README mismatch: {md_findings}"

        # 5. Non-ASCII paths via `git ls-files -z` and annotation escaping
        subprocess.run(["git", "init", "-q", str(tmp)], check=True)
        write("apps/demo/src/caf\u00e9.rs", "fn f(tx: &S) { _ = tx.try_send(1); }\n")
        non_ascii_findings = scan_repo(tmp)
        assert any(f.path == "apps/demo/src/caf\u00e9.rs" and f.category == "lost-send" for f in non_ascii_findings), (
            f"non-ASCII path missed: {non_ascii_findings}"
        )
        assert _escape_gha_prop("a,b:c%d.rs") == "a%2Cb%3Ac%25d.rs"

        # 6. Exercise repository discovery, including the former relay exclusions.
        paths = [
            "apps/chat/relay/src/lib.rs",
            "apps/chat/relay-server/src/main.rs",
            "apps/chat/harness/src/client.rs",
            "crates/example/examples/window.rs",
        ]
        for path in paths:
            write(path, "fn send() { let _ = wake.try_send(Notice); }\n")
        flagged = {f.path for f in scan_repo(tmp) if f.category == "lost-send"}
        assert set(paths) <= flagged, f"missing targets: {set(paths) - flagged}"
        for path in paths:
            write(path, "fn send() {\n    // may be lost: work stays queued for the next wake\n    let _ = wake.try_send(Notice);\n}\n")
        assert not any(f.path in paths for f in scan_repo(tmp)), "explained wake flagged"

    print("shared-state self-tests: 6/6 suites passed")
    return 0


def _escape_gha_prop(value: str) -> str:
    return (
        value.replace("%", "%25")
        .replace("\r", "%0D")
        .replace("\n", "%0A")
        .replace(":", "%3A")
        .replace(",", "%2C")
    )


def _escape_gha_data(value: str) -> str:
    return value.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def write_ci_summary(findings: Sequence[Finding], warn: bool) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if os.environ.get("GITHUB_ACTIONS") == "true":
        level = "warning" if warn else "error"
        for f in findings:
            escaped_path = _escape_gha_prop(f.path)
            escaped_msg = _escape_gha_data(f"{f.what} (explain with `// {f.mark} ...`)")
            print(f"::{level} file={escaped_path},line={f.line}::{escaped_msg}")
    if not summary_path:
        return
    with open(summary_path, "a", encoding="utf-8") as fh:
        fh.write("## Shared state and discarded sends\n\n")
        if not findings:
            fh.write("No unlabelled shared state, threads, channels, or discarded `try_send` calls found.\n")
            return
        fh.write(
            f"Found **{len(findings)}** unlabelled place(s). Add `// {MARK_OUTSIDE} <owner>` or "
            f"`// {MARK_LOST} <who recovers>` if intentional, or move the state into Stroma.\n\n"
        )
        for f in findings:
            fh.write(f"- `{f.path}:{f.line}` — {f.what}\n")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check apps, modules, examples, and doc fences for shared state or lost sends.")
    parser.add_argument("--warn", action="store_true", help="Report findings and CI summary without failing (exit 0).")
    parser.add_argument("--self-test", action="store_true", help="Run built-in self-tests on synthetic fixtures.")
    parser.add_argument("--root", type=pathlib.Path, default=None, help="Repository root (defaults to parent of checks/).")
    args = parser.parse_args(argv)

    if args.self_test:
        return run_self_tests()

    root = args.root or pathlib.Path(__file__).resolve().parent.parent
    findings = scan_repo(root)

    for f in findings:
        print(f.format())

    write_ci_summary(findings, warn=args.warn)
    if args.warn:
        if findings:
            print(f"shared-state: {len(findings)} unlabelled place(s) (warning mode)", file=sys.stderr)
        return 0

    if findings:
        print(f"shared-state: {len(findings)} unlabelled place(s) found", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
