#!/usr/bin/env bash
# Runs the `counter` and `todo` window examples under a private Xvfb display with real X11
# pointer, keyboard, resize, and ICCCM WM_DELETE_WINDOW close events (plus a headless Weston
# Wayland smoke start when `weston` is installed). Never touches the caller's desktop display.
set -euo pipefail
cd "$(dirname "$0")/.."

for tool in Xvfb xdotool import python3; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "missing required tool: $tool" >&2
        exit 1
    fi
done

KEEP_OUT=0
if [[ -n "${WINDOW_CHECK_DIR:-}" ]]; then
    OUT="$WINDOW_CHECK_DIR"
    mkdir -p "$OUT"
    KEEP_OUT=1
else
    OUT=$(mktemp -d /tmp/funga-win-XXXXXX)
fi

WL_DIR=""
PIDS=()
cleanup() {
    for p in "${PIDS[@]}"; do
        kill "$p" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    if [[ -n "$WL_DIR" ]]; then
        rm -rf "$WL_DIR"
    fi
    if [[ "$KEEP_OUT" = 0 ]]; then
        rm -rf "$OUT"
    fi
}
trap cleanup EXIT

now_ms() {
    python3 -c 'import time; print(int(time.monotonic() * 1000))'
}

png_info() {
    # Prints "<width> <height> <unique_sample_bytes>" from a PNG using stdlib only.
    python3 - "$1" <<'PY'
import struct, sys, zlib
data = open(sys.argv[1], "rb").read()
assert data[:8] == b"\x89PNG\r\n\x1a\n", "not a PNG"
pos, w, h, idat = 8, 0, 0, bytearray()
while pos < len(data):
    ln, ctype = struct.unpack(">I4s", data[pos:pos+8])
    chunk = data[pos+8:pos+8+ln]
    pos += 12 + ln
    if ctype == b"IHDR":
        w, h = struct.unpack(">II", chunk[:8])
    elif ctype == b"IDAT":
        idat.extend(chunk)
raw = zlib.decompress(bytes(idat))
# Sample up to 4096 pixels to check non-uniformity quickly.
step = max(1, len(raw) // 4096)
uniq = len(set(raw[::step]))
print(w, h, uniq)
PY
}

assert_png_changed() {
    local a="$1" b="$2" label="$3"
    if cmp -s "$a" "$b"; then
        echo "FAIL [$label]: screenshot unchanged ($a == $b)" >&2
        exit 1
    fi
}

wait_for_window() {
    local pid="$1"
    local wid=""
    for _ in $(seq 1 120); do
        if ! kill -0 "$pid" 2>/dev/null; then
            return 1
        fi
        wid=$(xdotool search --onlyvisible --pid "$pid" 2>/dev/null | head -n1 || true)
        if [[ -n "$wid" ]]; then
            echo "$wid"
            return 0
        fi
        sleep 0.05
    done
    return 1
}

wait_for_painted() {
    local wid="$1" out="$2"
    for _ in $(seq 1 120); do
        if import -window "$wid" "$out" 2>/dev/null; then
            read -r _w _h uniq < <(png_info "$out")
            if [[ "${uniq:-0}" -gt 2 ]]; then
                return 0
            fi
        fi
        sleep 0.05
    done
    return 1
}

send_wm_delete() {
    local wid="$1"
    python3 - "$wid" <<'PY'
import ctypes, sys

class ClientMessageData(ctypes.Union):
    _fields_ = [("b", ctypes.c_char * 20), ("s", ctypes.c_short * 10), ("l", ctypes.c_long * 5)]

class XClientMessageEvent(ctypes.Structure):
    _fields_ = [
        ("type", ctypes.c_int),
        ("serial", ctypes.c_ulong),
        ("send_event", ctypes.c_int),
        ("display", ctypes.c_void_p),
        ("window", ctypes.c_ulong),
        ("message_type", ctypes.c_ulong),
        ("format", ctypes.c_int),
        ("data", ClientMessageData),
    ]

class XEvent(ctypes.Union):
    _fields_ = [("xclient", XClientMessageEvent), ("pad", ctypes.c_long * 24)]

lib = ctypes.CDLL("libX11.so.6")
lib.XOpenDisplay.restype = ctypes.c_void_p
lib.XInternAtom.restype = ctypes.c_ulong
lib.XInternAtom.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int]
lib.XSendEvent.argtypes = [ctypes.c_void_p, ctypes.c_ulong, ctypes.c_int, ctypes.c_long, ctypes.POINTER(XEvent)]
lib.XFlush.argtypes = [ctypes.c_void_p]
lib.XCloseDisplay.argtypes = [ctypes.c_void_p]

dpy = lib.XOpenDisplay(None)
if not dpy:
    sys.exit("XOpenDisplay failed")
wid = int(sys.argv[1], 0)
wm_protocols = lib.XInternAtom(dpy, b"WM_PROTOCOLS", 0)
wm_delete = lib.XInternAtom(dpy, b"WM_DELETE_WINDOW", 0)
ev = XEvent()
ev.xclient.type = 33
ev.xclient.display = dpy
ev.xclient.window = wid
ev.xclient.message_type = wm_protocols
ev.xclient.format = 32
ev.xclient.data.l[0] = wm_delete
ev.xclient.data.l[1] = 0
lib.XSendEvent(dpy, wid, 0, 0, ctypes.byref(ev))
lib.XFlush(dpy)
lib.XCloseDisplay(dpy)
PY
}

check_view_warnings() {
    local log="$1"
    if grep -F 'mycena: view `' "$log" >&2; then
        echo "FAIL [$(basename "$log")]: Mycena reported a view warning" >&2
        exit 1
    fi
}

close_and_check() {
    local pid="$1" wid="$2" label="$3" limit_ms="${4:-1000}"
    local t0 t1 rc=0
    t0=$(now_ms)
    send_wm_delete "$wid"
    for _ in $(seq 1 $((limit_ms/20 + 50))); do
        if ! kill -0 "$pid" 2>/dev/null; then
            break
        fi
        sleep 0.02
    done
    t1=$(now_ms)
    if kill -0 "$pid" 2>/dev/null; then
        echo "FAIL [$label]: still running after $((t1 - t0))ms" >&2
        kill -9 "$pid" 2>/dev/null || true
        return 1
    fi
    wait "$pid" || rc=$?
    echo "close [$label]: $((t1 - t0))ms (status $rc)"
    test "$rc" -eq 0
    test $((t1 - t0)) -lt "$limit_ms"
    check_view_warnings "$OUT/$label.log"
}

echo "building counter and todo examples..."
cargo build --locked -p funga-mycena --example counter --example todo --features window
TARGET_DIR="${CARGO_TARGET_DIR:-$(cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')}"
COUNTER="$TARGET_DIR/debug/examples/counter"
TODO="$TARGET_DIR/debug/examples/todo"

if [[ "$(uname -s)" == Linux ]]; then
    cargo build --locked -p window-check
fi

# Check missing-font error when system font dirs are absent (e.g. NixOS with empty fontconfig).
if [[ ! -d /usr/share/fonts && ! -d /usr/local/share/fonts && ! -d /run/current-system/sw/share/fonts ]]; then
    EMPTY_FC="$OUT/empty-fonts.conf"
    EMPTY_HOME="$OUT/empty-home"
    mkdir -p "$EMPTY_HOME"
    printf '<?xml version="1.0"?><fontconfig></fontconfig>\n' > "$EMPTY_FC"
    set +e
    NOFONT_OUT=$(env -i PATH="$PATH" HOME="$EMPTY_HOME" XDG_DATA_HOME="$EMPTY_HOME" XDG_DATA_DIRS="$EMPTY_HOME" FONTCONFIG_FILE="$EMPTY_FC" "$COUNTER" 2>&1)
    NOFONT_RC=$?
    set -e
    echo "no-fonts check: status=$NOFONT_RC msg=$NOFONT_OUT"
    test "$NOFONT_RC" -ne 0
    grep -q "no system" <<<"$NOFONT_OUT"
    grep -q "\.fonts(" <<<"$NOFONT_OUT"
fi

# Start private Xvfb on an unused display number.
unset WAYLAND_DISPLAY WAYLAND_SOCKET
DISP_FILE="$OUT/xvfb-disp"
exec 3>"$DISP_FILE"
Xvfb -displayfd 3 -screen 0 1280x900x24 -nolisten tcp >"$OUT/xvfb.log" 2>&1 &
XVFB_PID=$!
PIDS+=("$XVFB_PID")
for _ in $(seq 1 50); do
    [[ -s "$DISP_FILE" ]] && break
    sleep 0.05
done
exec 3>&-
export DISPLAY=":$(cat "$DISP_FILE")"
echo "xvfb display: $DISPLAY"

# On Linux, make both names of the X11 keyboard library unavailable to this process only.
# The example should return a useful error before winit tries to use the library.
if [[ "$(uname -s)" == Linux ]]; then
    MISSING_XKB=$(mktemp -d "$OUT/missing-xkb-XXXXXX")
    touch "$MISSING_XKB/libxkbcommon-x11.so.0" "$MISSING_XKB/libxkbcommon-x11.so"
    rc=0
    LD_LIBRARY_PATH="$MISSING_XKB${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" timeout 5 "$COUNTER" >"$OUT/missing-xkb.log" 2>&1 || rc=$?
    if [[ "$rc" != 1 ]] || ! grep -q 'install libxkbcommon-x11' "$OUT/missing-xkb.log"; then
        cat "$OUT/missing-xkb.log" >&2
        echo "FAIL [missing X11 keyboard library]: expected an installation hint (status $rc)" >&2
        exit 1
    fi
    echo "X11 without libxkbcommon-x11: installation hint shown"
fi

# --- counter ---
T0=$(now_ms)
"$COUNTER" >"$OUT/counter.log" 2>&1 &
CPID=$!
PIDS+=("$CPID")
CWID=$(wait_for_window "$CPID") || { cat "$OUT/counter.log" >&2; exit 1; }
wait_for_painted "$CWID" "$OUT/counter_01_initial.png"
T1=$(now_ms)
echo "counter first frame: $((T1 - T0))ms"
read -r w h _ < <(png_info "$OUT/counter_01_initial.png")
test "$w" -eq 320 && test "$h" -eq 220

xdotool windowfocus --sync "$CWID" 2>/dev/null || true
xdotool mousemove --window "$CWID" 184 146 click 1
sleep 0.15
xdotool mousemove --window "$CWID" 184 146 click 1
sleep 0.2
import -window "$CWID" "$OUT/counter_02_plus2.png"
assert_png_changed "$OUT/counter_01_initial.png" "$OUT/counter_02_plus2.png" "counter +2"

xdotool mousemove --window "$CWID" 136 146 click 1
sleep 0.2
import -window "$CWID" "$OUT/counter_03_minus1.png"
assert_png_changed "$OUT/counter_02_plus2.png" "$OUT/counter_03_minus1.png" "counter -1"
assert_png_changed "$OUT/counter_01_initial.png" "$OUT/counter_03_minus1.png" "counter 1 != 0"

xdotool windowsize "$CWID" 520 340
sleep 0.3
import -window "$CWID" "$OUT/counter_04_resized.png"
read -r w h _ < <(png_info "$OUT/counter_04_resized.png")
test "$w" -eq 520 && test "$h" -eq 340

close_and_check "$CPID" "$CWID" "counter"

# --- todo ---
T0=$(now_ms)
"$TODO" >"$OUT/todo.log" 2>&1 &
TPID=$!
PIDS+=("$TPID")
TWID=$(wait_for_window "$TPID") || { cat "$OUT/todo.log" >&2; exit 1; }
wait_for_painted "$TWID" "$OUT/todo_01_initial.png"
T1=$(now_ms)
echo "todo first frame: $((T1 - T0))ms"
read -r w h _ < <(png_info "$OUT/todo_01_initial.png")
test "$w" -eq 480 && test "$h" -eq 560

xdotool windowfocus --sync "$TWID" 2>/dev/null || true
xdotool mousemove --window "$TWID" 140 72 click 1
sleep 0.2
import -window "$TWID" "$OUT/todo_02_focused.png"
assert_png_changed "$OUT/todo_01_initial.png" "$OUT/todo_02_focused.png" "todo focus"

xdotool type --window "$TWID" --delay 25 "Buy milk"
sleep 0.2
import -window "$TWID" "$OUT/todo_03_typed.png"
assert_png_changed "$OUT/todo_02_focused.png" "$OUT/todo_03_typed.png" "todo type"

xdotool key --window "$TWID" Return
sleep 0.25
import -window "$TWID" "$OUT/todo_04_after_enter.png"
assert_png_changed "$OUT/todo_03_typed.png" "$OUT/todo_04_after_enter.png" "todo enter"

xdotool type --window "$TWID" --delay 25 "Walk dog"
sleep 0.15
import -window "$TWID" "$OUT/todo_04b_walk_typed.png"
# Exercise real keyboard shortcuts and X11 clipboard copy/paste (Ctrl+A, Ctrl+C, BackSpace, Ctrl+V).
xdotool key --window "$TWID" ctrl+a
sleep 0.1
xdotool key --window "$TWID" ctrl+c
sleep 0.15
xdotool key --window "$TWID" BackSpace
sleep 0.15
import -window "$TWID" "$OUT/todo_04c_cleared_draft.png"
assert_png_changed "$OUT/todo_04b_walk_typed.png" "$OUT/todo_04c_cleared_draft.png" "todo ctrl+a/backspace"
xdotool key --window "$TWID" ctrl+v
sleep 0.2
import -window "$TWID" "$OUT/todo_04d_pasted_draft.png"
assert_png_changed "$OUT/todo_04c_cleared_draft.png" "$OUT/todo_04d_pasted_draft.png" "todo ctrl+c/ctrl+v"
xdotool mousemove --window "$TWID" 435 72 click 1
sleep 0.25
import -window "$TWID" "$OUT/todo_05_two_tasks.png"
assert_png_changed "$OUT/todo_04_after_enter.png" "$OUT/todo_05_two_tasks.png" "todo add second"

# Toggle first task row ("Buy milk")
xdotool mousemove --window "$TWID" 140 144 click 1
sleep 0.25
import -window "$TWID" "$OUT/todo_06_toggled.png"
assert_png_changed "$OUT/todo_05_two_tasks.png" "$OUT/todo_06_toggled.png" "todo toggle"

# Click "Clear done" button on the right side of the header row
xdotool mousemove --window "$TWID" 420 34 click 1
sleep 0.25
import -window "$TWID" "$OUT/todo_07_cleared.png"
assert_png_changed "$OUT/todo_06_toggled.png" "$OUT/todo_07_cleared.png" "todo clear done"

xdotool windowsize "$TWID" 640 420
sleep 0.3
import -window "$TWID" "$OUT/todo_08_resized.png"
read -r w h _ < <(png_info "$OUT/todo_08_resized.png")
test "$w" -eq 640 && test "$h" -eq 420

close_and_check "$TPID" "$TWID" "todo"

# Observe the committed edit before sending the window-manager close request.
wait_for_line() {
    local pattern="$1" log="$2"
    for _ in $(seq 1 100); do
        if grep -Eq "$pattern" "$log"; then return 0; fi
        sleep 0.02
    done
    cat "$log" >&2
    return 1
}

check_runtime_close() {
    local mode="$1" limit="$2" pid wid helper
    local log="$OUT/$mode.log" store n
    store=$(mktemp -d "$OUT/$mode-store-XXXXXX")
    "$TARGET_DIR/debug/window-check" "$store" "$mode" >"$log" 2>&1 &
    pid=$!
    PIDS+=("$pid")
    wid=$(wait_for_window "$pid") || { cat "$log" >&2; return 1; }
    wait_for_painted "$wid" "$OUT/$mode.png"
    wait_for_line '^started [0-9]+$' "$log"
    helper=$(awk '/^started / {print $2; exit}' "$log")
    xdotool windowfocus --sync "$wid"
    for n in 1 2; do
        xdotool mousemove --window "$wid" 160 110 click 1
        wait_for_line "^edit $n$" "$log"
    done
    kill -0 "$helper"
    close_and_check "$pid" "$wid" "$mode" "$limit"
    if kill -0 "$helper" 2>/dev/null; then
        echo "FAIL [$mode]: helper survived closing" >&2
        return 1
    fi
    test "$(grep -c '^saved 2$' "$log")" -eq 1
    timeout 5 "$TARGET_DIR/debug/window-check" "$store" verify
}

if [[ "$(uname -s)" == Linux ]]; then
    check_runtime_close normal 4000
    check_runtime_close stall 2600
fi

# --- Optional headless Wayland smoke start ---
if command -v weston >/dev/null 2>&1; then
    WL_DIR=$(mktemp -d /tmp/funga-wl-XXXXXX)
    chmod 700 "$WL_DIR"
    unset DISPLAY
    export XDG_RUNTIME_DIR="$WL_DIR"
    export WAYLAND_DISPLAY="wayland-funga"
    weston --backend=headless --renderer=pixman --no-config --socket="$WAYLAND_DISPLAY" \
        --idle-time=0 --width=800 --height=600 --log="$OUT/weston.log" >"$OUT/weston.out" 2>&1 &
    WPID=$!
    PIDS+=("$WPID")
    for _ in $(seq 1 50); do
        [[ -S "$WL_DIR/$WAYLAND_DISPLAY" ]] && break
        sleep 0.05
    done
    if [[ ! -S "$WL_DIR/$WAYLAND_DISPLAY" ]]; then
        echo "FAIL [wayland]: weston socket did not appear" >&2
        cat "$OUT/weston.log" "$OUT/weston.out" >&2 || true
        exit 1
    fi
    "$COUNTER" >"$OUT/counter-wl.log" 2>&1 &
    WCPID=$!
    PIDS+=("$WCPID")
    sleep 1.0
    if ! kill -0 "$WCPID" 2>/dev/null; then
        echo "FAIL [wayland]: counter exited early" >&2
        cat "$OUT/counter-wl.log" >&2 || true
        exit 1
    fi
    echo "wayland headless: counter running cleanly on $WAYLAND_DISPLAY"
    kill -TERM "$WCPID" 2>/dev/null || true
    wait "$WCPID" 2>/dev/null || true
    check_view_warnings "$OUT/counter-wl.log"
fi

echo "window check passed"
