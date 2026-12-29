// Transparent overlaid DOM <textarea> / <input type="password"> host for funga-mycena.
// Mirrors DisplayList.focused_input_rect and emits exact InputEvent JSON shapes matching
// crates/funga-mycena/src/proto.rs with a strict IME isComposing guard.

export const MOD_SHIFT = 1;
export const MOD_CTRL = 2;
export const MOD_ALT = 4;
export const MOD_META = 8;

/** Maps Rust `CursorShape` JSON enum names from `DisplayList.cursor` to CSS cursor strings. */
export const CSS_CURSOR_MAP = {
  Default: "default",
  Pointer: "pointer",
  Text: "text",
  ColResize: "col-resize",
  RowResize: "row-resize",
  Grab: "grab",
  Grabbing: "grabbing",
  Move: "move",
  NotAllowed: "not-allowed",
};

export function applyCursor(element, cursorShape) {
  if (!element) return "default";
  const css = CSS_CURSOR_MAP[cursorShape] ?? "default";
  element.style.cursor = css;
  return css;
}

/** Detect the browser's prefers-color-scheme as Mycena's `ColorScheme` enum string. */
export function detectColorScheme(matchMediaFn) {
  const mm =
    typeof matchMediaFn === "function"
      ? matchMediaFn
      : typeof window !== "undefined" && typeof window.matchMedia === "function"
        ? window.matchMedia.bind(window)
        : null;
  if (!mm) return "Unknown";
  try {
    if (mm("(prefers-color-scheme: dark)")?.matches) return "Dark";
    if (mm("(prefers-color-scheme: light)")?.matches) return "Light";
  } catch {
    return "Unknown";
  }
  return "Unknown";
}

const IME_GUARDED_KEYS = new Set(["Enter", "Escape", "Backspace"]);
const MAX_PASTE_BYTES = 64 * 1024;
export const MAX_PASTE_IMAGE_BYTES = 50 * 1024 * 1024;

function eventModifiers(e) {
  let mods = 0;
  if (e.shiftKey) mods |= MOD_SHIFT;
  if (e.ctrlKey) mods |= MOD_CTRL;
  if (e.altKey) mods |= MOD_ALT;
  if (e.metaKey) mods |= MOD_META;
  return mods;
}

function nowNs() {
  if (typeof performance !== "undefined" && typeof performance.now === "function") {
    return Math.round(performance.now() * 1e6);
  }
  return Date.now() * 1e6;
}

function clampUtf8(str, maxBytes) {
  if (typeof str !== "string" || str.length === 0 || maxBytes <= 0) return "";
  const encoder = new TextEncoder();
  const bytes = encoder.encode(str);
  if (bytes.length <= maxBytes) return str;
  let end = maxBytes;
  // Back up past any UTF-8 continuation bytes (10xxxxxx) to the start of a split scalar.
  while (end > 0 && (bytes[end] & 0xc0) === 0x80) {
    end--;
  }
  return new TextDecoder("utf-8").decode(bytes.subarray(0, end));
}

function isPasteShortcut(e) {
  if ((e.ctrlKey || e.metaKey) && !e.altKey && (e.key === "v" || e.key === "V")) {
    return true;
  }
  return Boolean(e.shiftKey && !e.ctrlKey && !e.metaKey && !e.altKey && e.key === "Insert");
}

export class InputSequence {
  constructor(start = 0) {
    this.seq = start;
  }

  next() {
    this.seq += 1;
    return this.seq;
  }
}

const defaultInputSequence = new InputSequence();

export class DomInputOverlay {
  /**
   * @param {HTMLElement} container Positioned ancestor element wrapping the <canvas>.
   * @param {(event: { seq: number, ts_ns: number, kind: object | string }) => void} onEvent
   * @param {{ sequence?: InputSequence }} [opts]
   */
  constructor(container, onEvent = () => {}, opts = {}) {
    this.container = container;
    this.onEvent = onEvent;
    this.sequence = opts?.sequence ?? defaultInputSequence;
    this.composing = false;
    this.suppressedDuringComposition = 0;
    this._handledNormalDeleteKeydown = false;
    this.activeElement = null;
    this.currentRect = null;
    this.disposed = false;

    this.textarea = document.createElement("textarea");
    this.textarea.setAttribute("autocomplete", "off");
    this.textarea.setAttribute("autocorrect", "off");
    this.textarea.setAttribute("autocapitalize", "off");
    this.textarea.setAttribute("spellcheck", "false");
    this.textarea.setAttribute("aria-label", "Mycena text input");

    this.passwordInput = document.createElement("input");
    this.passwordInput.type = "password";
    this.passwordInput.setAttribute("autocomplete", "off");
    this.passwordInput.setAttribute("aria-label", "Mycena password input");

    for (const el of [this.textarea, this.passwordInput]) {
      Object.assign(el.style, {
        position: "absolute",
        display: "none",
        background: "transparent",
        color: "transparent",
        caretColor: "transparent",
        border: "none",
        outline: "none",
        resize: "none",
        overflow: "hidden",
        padding: "0",
        margin: "0",
        boxSizing: "border-box",
        zIndex: "10",
        lineHeight: "1.35",
      });
      this._bindListeners(el);
      this.container.appendChild(el);
    }
  }

  ownsTarget(node) {
    return node === this.textarea || node === this.passwordInput;
  }

  _emit(kind) {
    if (this.disposed) return null;
    const evt = {
      seq: this.sequence.next(),
      ts_ns: nowNs(),
      kind,
    };
    this.onEvent(evt);
    return evt;
  }

  _isComposingEvent(e) {
    return Boolean(e?.isComposing) || this.composing || e?.keyCode === 229;
  }

  _bindListeners(el) {
    el.addEventListener("compositionstart", (e) => {
      this.composing = true;
      this._handledNormalDeleteKeydown = false;
      this._emit({ CompositionUpdate: { text: e.data ?? "" } });
    });

    el.addEventListener("compositionupdate", (e) => {
      this.composing = true;
      this._emit({ CompositionUpdate: { text: e.data ?? "" } });
    });

    el.addEventListener("compositionend", (e) => {
      this.composing = false;
      this._handledNormalDeleteKeydown = false;
      this._emit({ CompositionEnd: { text: e.data ?? "" } });
    });

    el.addEventListener("keydown", (e) => {
      if (this._isComposingEvent(e)) {
        this._handledNormalDeleteKeydown = false;
        if (IME_GUARDED_KEYS.has(e.key)) {
          this.suppressedDuringComposition++;
        }
        return;
      }
      // Browser paste shortcuts fire a native `paste` event carrying the system clipboard;
      // suppressing KeyDown here avoids pasting stale host clipboard contents first.
      if (isPasteShortcut(e)) {
        this._handledNormalDeleteKeydown = false;
        return;
      }
      this._handledNormalDeleteKeydown = e.key === "Backspace" || e.key === "Delete";
      this._emit({
        KeyDown: {
          key: e.key,
          modifiers: eventModifiers(e),
          repeat: Boolean(e.repeat),
        },
      });
    });

    el.addEventListener("keyup", (e) => {
      this._handledNormalDeleteKeydown = false;
      if (this._isComposingEvent(e) && IME_GUARDED_KEYS.has(e.key)) {
        return;
      }
      this._emit({
        KeyUp: {
          key: e.key,
          modifiers: eventModifiers(e),
        },
      });
    });

    el.addEventListener("input", (e) => {
      if (e.isComposing || this.composing) return;
      if (e.inputType === "insertFromPaste") return;
      if (e.inputType === "insertFromComposition" || e.inputType === "insertCompositionText") {
        return;
      }
      // Android soft keyboards deliver Backspace/Delete with keydown keyCode 229 followed by
      // an input event with deleteContentBackward / deleteContentForward.
      if (e.inputType === "deleteContentBackward") {
        if (this._handledNormalDeleteKeydown) {
          this._handledNormalDeleteKeydown = false;
          return;
        }
        this._emit({
          KeyDown: { key: "Backspace", modifiers: 0, repeat: false },
        });
        return;
      }
      if (e.inputType === "deleteContentForward") {
        if (this._handledNormalDeleteKeydown) {
          this._handledNormalDeleteKeydown = false;
          return;
        }
        this._emit({
          KeyDown: { key: "Delete", modifiers: 0, repeat: false },
        });
        return;
      }
      this._handledNormalDeleteKeydown = false;
      if (typeof e.data === "string" && e.data.length > 0) {
        this._emit({ TextInsert: { text: e.data } });
      }
    });

    el.addEventListener("paste", (e) => {
      if (this.currentRect?.read_only) {
        e.preventDefault();
        return;
      }
      const targetId = this.currentRect?.id ?? null;
      const items = e.clipboardData?.items;
      if (items && items.length > 0) {
        for (const item of items) {
          if (typeof item?.type === "string" && item.type.toLowerCase().startsWith("image/")) {
            const file = item.getAsFile?.();
            if (file) {
              const width = Number(file.__mycenaWidth ?? 0);
              const height = Number(file.__mycenaHeight ?? 0);
              const emitImage = (raw) => {
                // Refuse oversized pictures whole (empty bytes) rather than sending a truncated prefix.
                const bytes = raw && raw.byteLength <= MAX_PASTE_IMAGE_BYTES ? Array.from(raw) : [];
                this._emit({
                  PasteImage: {
                    target_id: targetId,
                    mime: item.type,
                    bytes,
                    width,
                    height,
                  },
                });
              };
              if (file.__mycenaBytes instanceof Uint8Array) {
                emitImage(file.__mycenaBytes);
              } else if (typeof file.size === "number" && file.size > MAX_PASTE_IMAGE_BYTES) {
                emitImage(null);
              } else if (typeof file.arrayBuffer === "function") {
                file.arrayBuffer().then((buf) => emitImage(new Uint8Array(buf)));
              }
              return;
            }
          }
        }
      }
      const raw = e.clipboardData?.getData("text/plain") ?? "";
      const text = clampUtf8(raw, MAX_PASTE_BYTES);
      this._emit({ Paste: { text } });
    });

    el.addEventListener("blur", () => {
      this.composing = false;
      this._emit("FocusLost");
    });

    el.addEventListener("focus", () => {
      this._emit("FocusGained");
    });
  }

  /**
   * Synchronize the overlaid DOM input with `displayList.focused_input_rect`.
   * Switches seamlessly between `<textarea>` and `<input type="password">` when `masked` changes.
   */
  update(focusedInputRect, { focus = false } = {}) {
    this.currentRect = focusedInputRect ?? null;
    if (!focusedInputRect || !focusedInputRect.rect) {
      this.textarea.style.display = "none";
      this.passwordInput.style.display = "none";
      this.activeElement = null;
      this.composing = false;
      return null;
    }

    const wantMasked = Boolean(focusedInputRect.masked);
    const nextEl = wantMasked ? this.passwordInput : this.textarea;
    const otherEl = wantMasked ? this.textarea : this.passwordInput;
    otherEl.style.display = "none";

    const { x, y, w, h } = focusedInputRect.rect;
    const family = focusedInputRect.family === "Mono" ? '"MycenaMono"' : '"MycenaSans"';
    const fontSize = Number.isFinite(focusedInputRect.font_size) && focusedInputRect.font_size > 0
      ? focusedInputRect.font_size
      : 14;

    nextEl.dataset.mycenaInputId = focusedInputRect.id ?? "";
    nextEl.readOnly = Boolean(focusedInputRect.read_only);
    Object.assign(nextEl.style, {
      display: "block",
      left: `${x}px`,
      top: `${y}px`,
      width: `${Math.max(1, w)}px`,
      height: `${Math.max(1, h)}px`,
      fontSize: `${fontSize}px`,
      fontFamily: family,
      whiteSpace: focusedInputRect.multiline ? "pre-wrap" : "nowrap",
    });

    this.activeElement = nextEl;
    if (focus) nextEl.focus({ preventScroll: true });
    return nextEl;
  }

  /** Return the currently active DOM input element (<textarea> or <input type="password">). */
  getElement() {
    return this.activeElement;
  }

  dispose() {
    this.disposed = true;
    this.composing = false;
    this.textarea.remove();
    this.passwordInput.remove();
    this.activeElement = null;
  }
}

/**
 * Pointer-capture + per-frame move-coalescing controller for a Mycena `<canvas>`.
 * Keeps the pointer captured outside the window during drags, coalesces moves to the newest per
 * animation frame, and emits `"PointerCancel"` / `"FocusLost"` when capture is lost.
 */
export class PointerInputController {
  constructor(target, onEvent = () => {}, opts = {}) {
    this.target = target;
    this.onEvent = onEvent;
    this.sequence = opts?.sequence ?? defaultInputSequence;
    this.domOverlay = opts?.domOverlay ?? null;
    this.keyTarget = opts?.keyTarget ?? window;
    this.capturedPointerId = null;
    this.pendingMove = null;
    this.rafHandle = null;
    this.disposed = false;
    this._matchMedia =
      typeof opts?.matchMedia === "function"
        ? opts.matchMedia
        : typeof window !== "undefined" && typeof window.matchMedia === "function"
          ? window.matchMedia.bind(window)
          : null;
    this.lastColorScheme = null;
    this.lastWindowSize = null;
    this._darkMql = null;
    this._lightMql = null;
    this._observeEnvironment = opts?.observeEnvironment !== false;

    this._onPointerDown = (e) => {
      if (this.disposed) return;
      const pt = this._coords(e);
      if (e.button === 0 && typeof e.pointerId === "number") {
        this.capturedPointerId = e.pointerId;
        try {
          this.target.setPointerCapture?.(e.pointerId);
        } catch {
          // Synthetic PointerEvents without an active browser pointerId ignore setPointerCapture.
        }
      }
      this._emit({
        PointerDown: {
          x: pt.x,
          y: pt.y,
          button: Number(e.button ?? 0),
          modifiers: eventModifiers(e),
        },
      });
    };

    this._onPointerMove = (e) => {
      if (this.disposed) return;
      this.pendingMove = this._coords(e);
      if (this.rafHandle === null) {
        this.rafHandle = requestAnimationFrame(() => {
          this.rafHandle = null;
          this.flushPendingMove();
        });
      }
    };

    this._onPointerUp = (e) => {
      if (this.disposed) return;
      this.flushPendingMove();
      const pt = this._coords(e);
      this._releaseCapture(e.pointerId);
      this._emit({
        PointerUp: {
          x: pt.x,
          y: pt.y,
          button: Number(e.button ?? 0),
          modifiers: eventModifiers(e),
        },
      });
      if (e.pointerType === "touch") {
        this._emit("PointerLeave");
      }
    };

    this._onPointerLeave = () => {
      if (this.disposed) return;
      this._cancelPendingMove();
      this._emit("PointerLeave");
    };

    this._onPointerCancel = (e) => {
      if (this.disposed) return;
      this._cancelPendingMove();
      this._releaseCapture(e.pointerId);
      this._emit("PointerCancel");
      if (e.pointerType === "touch") {
        this._emit("PointerLeave");
      }
    };

    this._onWheel = (e) => {
      if (this.disposed) return;
      this.flushPendingMove();
      e.preventDefault?.();
      const pt = this._coords(e);
      const mult = e.deltaMode === 1 ? 40 : e.deltaMode === 2 ? 400 : 1;
      const dx = Number(e.deltaX ?? 0) * mult;
      const dy = Number(e.deltaY ?? 0) * mult;
      this._emit({
        Wheel: {
          x: pt.x,
          y: pt.y,
          delta_x: Number.isFinite(dx) ? dx : 0,
          delta_y: Number.isFinite(dy) ? dy : 0,
        },
      });
    };

    this._isTextFieldTarget = (node) => {
      if (!node) return false;
      if (this.domOverlay?.ownsTarget?.(node)) return true;
      const tag = node.tagName;
      return tag === "TEXTAREA" || tag === "INPUT" || Boolean(node.isContentEditable);
    };

    this._onKeyDown = (e) => {
      if (this.disposed) return;
      if (this._isTextFieldTarget(e.target)) return;
      if (Boolean(e?.isComposing) || e?.keyCode === 229) return;
      if (e.key === "Tab") {
        e.preventDefault?.();
      }
      this._emit({
        KeyDown: {
          key: e.key,
          modifiers: eventModifiers(e),
          repeat: Boolean(e.repeat),
        },
      });
    };

    this._onKeyUp = (e) => {
      if (this.disposed) return;
      if (this._isTextFieldTarget(e.target)) return;
      if (Boolean(e?.isComposing) || e?.keyCode === 229) return;
      this._emit({
        KeyUp: {
          key: e.key,
          modifiers: eventModifiers(e),
        },
      });
    };

    this._onWindowBlur = () => {
      if (this.disposed) return;
      this._cancelPendingMove();
      this._releaseCapture(this.capturedPointerId);
      this._emit("FocusLost");
    };

    this._onWindowFocus = () => {
      if (!this.disposed) this._emit("FocusGained");
    };

    this._onVisibilityChange = () => {
      if (this.disposed) return;
      this._emit({
        WindowVisibility: { visible: !document.hidden },
      });
    };

    this._onColorSchemeChange = () => {
      if (this.disposed) return;
      this.syncColorScheme();
    };

    this._onWindowResize = () => {
      if (this.disposed) return;
      this.syncWindowSize();
    };

    this.target.addEventListener("pointerdown", this._onPointerDown);
    this.target.addEventListener("pointermove", this._onPointerMove);
    this.target.addEventListener("pointerup", this._onPointerUp);
    this.target.addEventListener("pointerleave", this._onPointerLeave);
    this.target.addEventListener("pointercancel", this._onPointerCancel);
    this.target.addEventListener("wheel", this._onWheel, { passive: false });
    this.keyTarget?.addEventListener("keydown", this._onKeyDown);
    this.keyTarget?.addEventListener("keyup", this._onKeyUp);
    window.addEventListener("blur", this._onWindowBlur);
    window.addEventListener("focus", this._onWindowFocus);
    document.addEventListener("visibilitychange", this._onVisibilityChange);

    if (this._observeEnvironment) {
      window.addEventListener("resize", this._onWindowResize);
      if (this._matchMedia) {
        try {
          this._darkMql = this._matchMedia("(prefers-color-scheme: dark)");
          this._lightMql = this._matchMedia("(prefers-color-scheme: light)");
          this._darkMql?.addEventListener?.("change", this._onColorSchemeChange);
          this._lightMql?.addEventListener?.("change", this._onColorSchemeChange);
        } catch {
          this._darkMql = null;
          this._lightMql = null;
        }
      }
      this.syncColorScheme();
    }
  }

  /** Emit `ColorSchemeChanged` only if the resolved browser colour scheme changed. */
  syncColorScheme() {
    if (this.disposed) return false;
    const scheme = detectColorScheme(this._matchMedia);
    if (scheme === this.lastColorScheme) return false;
    this.lastColorScheme = scheme;
    this._emit({ ColorSchemeChanged: { scheme } });
    return true;
  }

  /** Emit `Resize` only if logical width, height, or devicePixelRatio actually changed. */
  syncWindowSize() {
    if (this.disposed) return false;
    const rect = this.target.getBoundingClientRect?.() ?? { width: 0, height: 0 };
    const width = Math.round(Number(this.target.clientWidth || rect.width || 0));
    const height = Math.round(Number(this.target.clientHeight || rect.height || 0));
    const dpr =
      typeof window !== "undefined" && Number.isFinite(window.devicePixelRatio) && window.devicePixelRatio > 0
        ? window.devicePixelRatio
        : 1;
    const prev = this.lastWindowSize;
    if (prev && prev.width === width && prev.height === height && prev.scale_factor === dpr) {
      return false;
    }
    this.lastWindowSize = { width, height, scale_factor: dpr };
    this._emit({ Resize: { width, height, scale_factor: dpr } });
    return true;
  }

  _coords(e) {
    const rect = this.target.getBoundingClientRect();
    return {
      x: (e.clientX ?? 0) - rect.left,
      y: (e.clientY ?? 0) - rect.top,
    };
  }

  _emit(kind) {
    if (this.disposed) return null;
    const evt = { seq: this.sequence.next(), ts_ns: nowNs(), kind };
    this.onEvent(evt);
    return evt;
  }

  _releaseCapture(pointerId) {
    if (this.capturedPointerId === null) return;
    const pid = typeof pointerId === "number" ? pointerId : this.capturedPointerId;
    this.capturedPointerId = null;
    try {
      this.target.releasePointerCapture?.(pid);
    } catch {
      // Ignore if pointer was already released.
    }
  }

  _cancelPendingMove() {
    if (this.rafHandle !== null) {
      cancelAnimationFrame(this.rafHandle);
      this.rafHandle = null;
    }
    this.pendingMove = null;
  }

  flushPendingMove() {
    if (!this.pendingMove) return;
    const pt = this.pendingMove;
    this.pendingMove = null;
    this._emit({ PointerMove: { x: pt.x, y: pt.y } });
  }

  dispose() {
    this.disposed = true;
    this._cancelPendingMove();
    this._releaseCapture(this.capturedPointerId);
    this.target.removeEventListener("pointerdown", this._onPointerDown);
    this.target.removeEventListener("pointermove", this._onPointerMove);
    this.target.removeEventListener("pointerup", this._onPointerUp);
    this.target.removeEventListener("pointerleave", this._onPointerLeave);
    this.target.removeEventListener("pointercancel", this._onPointerCancel);
    this.target.removeEventListener("wheel", this._onWheel);
    this.keyTarget?.removeEventListener("keydown", this._onKeyDown);
    this.keyTarget?.removeEventListener("keyup", this._onKeyUp);
    window.removeEventListener("blur", this._onWindowBlur);
    window.removeEventListener("resize", this._onWindowResize);
    window.removeEventListener("focus", this._onWindowFocus);
    document.removeEventListener("visibilitychange", this._onVisibilityChange);
    this._darkMql?.removeEventListener?.("change", this._onColorSchemeChange);
    this._lightMql?.removeEventListener?.("change", this._onColorSchemeChange);
    this._darkMql = null;
    this._lightMql = null;
  }
}
