#!/usr/bin/env node
// Chrome + Firefox <canvas> rendering and DOM <textarea> + IME parity verifier.
// Zero npm dependencies — plain ES module + Node built-ins + Node global WebSocket/fetch.
//
// Usage:
//   node browser/verify-browsers.mjs \
//     [--display-list <path.json>] \
//     [--font-dir <path>] \
//     [--out-dir <path>] \
//     [--native-png <path.png>] \
//     [--max-mae <float>]
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { DomInputOverlay, MAX_PASTE_IMAGE_BYTES } from "./dom-input.js";
import { renderDisplayList } from "./mycena-canvas.js";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { inflateSync } from "node:zlib";

const HERE = dirname(fileURLToPath(import.meta.url));

const STATIC_FONTS = [
  "DejaVuSans.ttf",
  "DejaVuSans-Bold.ttf",
  "DejaVuSansMono.ttf",
  "DejaVuSansMono-Bold.ttf",
];

const FONT_DIR_CANDIDATES = [
  "/usr/share/fonts/truetype/dejavu",
  "/usr/share/fonts/dejavu",
  "/usr/share/fonts/TTF",
];

// Original geometric icon shapes drawn on a 24x24 grid for the parity harness.
const ICON_SHAPES = {
  ChevronRight: { stroke_width: 2, paths: [{ d: "M9 6L15 12L9 18", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  ChevronDown: { stroke_width: 2, paths: [{ d: "M6 9L12 15L18 9", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  Sun: { stroke_width: 2, paths: [{ d: "M12 8L15 12L12 16L9 12ZM12 3V6M12 18V21M3 12H6M18 12H21", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  Star: { stroke_width: 2, paths: [{ d: "M12 3L14.5 9.5L21 10L16 14.5L17.5 21L12 17.5L6.5 21L8 14.5L3 10L9.5 9.5Z", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  Play: { stroke_width: 2, paths: [{ d: "M7 5L19 12L7 19Z", fill: true, stroke: false, even_odd: false, opacity: 1 }] },
  StopSquare: { stroke_width: 2, paths: [{ d: "M6 6H18V18H6Z", fill: true, stroke: false, even_odd: false, opacity: 1 }] },
  Envelope: { stroke_width: 2, paths: [{ d: "M3 6H21V18H3ZM3 6L12 13L21 6", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  ArrowUp: { stroke_width: 2, paths: [{ d: "M6 12L12 6L18 12M12 6V19", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  ArrowDown: { stroke_width: 2, paths: [{ d: "M6 12L12 18L18 12M12 5V18", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  Check: { stroke_width: 2, paths: [{ d: "M5 12L10 17L19 7", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  Diamond: { stroke_width: 2, paths: [{ d: "M12 3L21 12L12 21L3 12Z", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  Plus: { stroke_width: 2, paths: [{ d: "M5 12H19M12 5V19", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  Close: { stroke_width: 2, paths: [{ d: "M6 6L18 18M18 6L6 18", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  Folder: { stroke_width: 2, paths: [{ d: "M3 6H10L12 8H21V18H3Z", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  Badge: { stroke_width: 2, paths: [{ d: "M12 3L19 7V15L12 21L5 15V7Z", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  Tag: { stroke_width: 2, paths: [{ d: "M4 4H12L20 12L12 20L4 12ZM8 8H9V9H8Z", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
  List: { stroke_width: 2, paths: [{ d: "M4 7H20M4 12H20M4 17H14", fill: false, stroke: true, even_odd: false, opacity: 1 }] },
};
const ALL_ICONS = Object.keys(ICON_SHAPES);
const iconCmd = (x, y, size, name, color, rotate_deg = 0) => ({
  Icon: { x, y, size, shape: ICON_SHAPES[name], stroke_width: ICON_SHAPES[name].stroke_width, rotate_deg, color },
});

const rgb = (r, g, b, a = 255) => ({ r, g, b, a });
const hex = (h, a = 255) => {
  const s = h.replace(/^#/, "");
  return rgb(
    parseInt(s.slice(0, 2), 16),
    parseInt(s.slice(2, 4), 16),
    parseInt(s.slice(4, 6), 16),
    a,
  );
};

/** Rich built-in Mycena DisplayList fixture covering every DrawCmd variant. */
export function buildDefaultDisplayList() {
  const W = 1280;
  const H = 800;

  const surfaceSidebar = hex("#101216");
  const surfaceSelected = hex("#1E2430");
  const surface0 = hex("#14161A");
  const surface1 = hex("#1C1F26");
  const surface2 = hex("#242830");
  const surface3 = hex("#363C48");
  const border = hex("#2A2F3A");
  const borderStrong = hex("#363C48");
  const fg = hex("#ECEFF4");
  const fgMuted = hex("#A6B0C0");
  const fgSubtle = hex("#909CAE");
  const accent = hex("#2563EB");
  const accentBright = hex("#60A5FA");
  const dotRunning = hex("#38BDF8");
  const dotRunningHalo = hex("#38BDF8", 56);
  const dotIdle = hex("#22C55E");
  const dotWarning = hex("#F59E0B");
  const overflowMagenta = rgb(255, 0, 255, 255);

  const cmds = [
    // Main layout regions
    { Rect: { x: 0, y: 0, w: 272, h: H, fill: surfaceSidebar } },
    { Rect: { x: 272, y: 0, w: 708, h: 56, fill: surface0 } },
    { Rect: { x: 980, y: 0, w: 300, h: H, fill: surface1 } },
    // Structural +0.5 1px hairlines
    { Line: { x1: 272.5, y1: 0, x2: 272.5, y2: H, width: 1, color: border } },
    { Line: { x1: 980.5, y1: 0, x2: 980.5, y2: H, width: 1, color: border } },
    { Line: { x1: 272, y1: 56.5, x2: 980, y2: 56.5, width: 1, color: border } },
    { Line: { x1: 272, y1: 688.5, x2: 980, y2: 688.5, width: 1, color: border } },

    // Sidebar header & selected mailbox row with concentric unread halo
    {
      RoundedRect: {
        x: 16,
        y: 16,
        w: 240,
        h: 36,
        radius: { tl: 8, tr: 8, br: 8, bl: 8 },
        fill: surface2,
        border_width: 1,
        border_color: borderStrong,
      },
    },
    { ...iconCmd(28, 26, 16, "Folder", accentBright) },
    { Text: { x: 52, y: 26, baseline_y: 39, size: 13, weight: "Bold", family: "Sans", color: fg, text: "mailboxes · synced" } },
    { ...iconCmd(230, 26, 16, "ChevronDown", fgMuted) },

    { Text: { x: 18, y: 74, baseline_y: 85, size: 11, weight: "Bold", family: "Sans", color: fgSubtle, text: "INBOX · 3" } },
    {
      RoundedRect: {
        x: 12,
        y: 96,
        w: 248,
        h: 56,
        radius: { tl: 8, tr: 8, br: 8, bl: 8 },
        fill: surfaceSelected,
        border_width: 1,
        border_color: border,
      },
    },
    // 2.5px active accent bar
    { Rect: { x: 12, y: 106, w: 3, h: 36, fill: accent } },
    // Concentric status halo
    { Circle: { cx: 34, cy: 124, r: 9, fill: dotRunningHalo, border_width: 0, border_color: rgb(0, 0, 0, 0) } },
    { Circle: { cx: 34, cy: 124, r: 4.5, fill: dotRunning, border_width: 0, border_color: rgb(0, 0, 0, 0) } },
    { Text: { x: 52, y: 108, baseline_y: 121, size: 13.5, weight: "Bold", family: "Sans", color: fg, text: "Weekly digest" } },
    { Text: { x: 52, y: 127, baseline_y: 139, size: 11.5, weight: "Regular", family: "Sans", color: fgMuted, text: "Unread · 42 items" } },

    // Second sidebar item
    { Circle: { cx: 34, cy: 182, r: 4.5, fill: dotIdle, border_width: 0, border_color: rgb(0, 0, 0, 0) } },
    { Text: { x: 52, y: 168, baseline_y: 181, size: 13.5, weight: "Regular", family: "Sans", color: fg, text: "Order #4082" } },
    { Text: { x: 52, y: 187, baseline_y: 199, size: 11.5, weight: "Regular", family: "Sans", color: fgSubtle, text: "Delivered · 2 days ago" } },

    // Third sidebar item
    { Circle: { cx: 34, cy: 238, r: 4.5, fill: dotWarning, border_width: 1, border_color: surfaceSidebar } },
    { Text: { x: 52, y: 224, baseline_y: 237, size: 13.5, weight: "Regular", family: "Sans", color: fg, text: "Drafts" } },
    { Text: { x: 52, y: 243, baseline_y: 255, size: 11.5, weight: "Regular", family: "Sans", color: dotWarning, text: "Unsaved note" } },

    // Header bar
    { Text: { x: 296, y: 18, baseline_y: 33, size: 16, weight: "Bold", family: "Sans", color: fg, text: "Mycena Browser Parity Harness" } },
    {
      RoundedRect: {
        x: 842,
        y: 14,
        w: 112,
        h: 28,
        radius: { tl: 6, tr: 6, br: 6, bl: 6 },
        fill: surface2,
        border_width: 1,
        border_color: borderStrong,
      },
    },
    { ...iconCmd(854, 20, 16, "Sun", fgMuted) },
    { Text: { x: 878, y: 21, baseline_y: 32, size: 12, weight: "Bold", family: "Sans", color: fg, text: "Dark" } },

    // Highlighted mail summary card
    {
      RoundedRect: {
        x: 420,
        y: 80,
        w: 520,
        h: 64,
        radius: { tl: 12, tr: 12, br: 2, bl: 12 },
        fill: surface2,
        border_width: 1,
        border_color: borderStrong,
      },
    },
    { Text: { x: 440, y: 98, baseline_y: 112, size: 14, weight: "Regular", family: "Sans", color: fg, text: "Verify static DejaVu rendering, per-corner radii, and clip rects." } },
    { Text: { x: 440, y: 119, baseline_y: 132, size: 11.5, weight: "Regular", family: "Sans", color: fgSubtle, text: "Inbox · 12:04" } },

    // Body prose + inline badge (shared baseline)
    { Text: { x: 296, y: 168, baseline_y: 182, size: 14, weight: "Regular", family: "Sans", color: fg, text: "Rendered with" } },
    {
      RoundedRect: {
        x: 404,
        y: 167,
        w: 170,
        h: 22,
        radius: { tl: 4, tr: 4, br: 4, bl: 4 },
        fill: surface2,
        border_width: 1,
        border_color: borderStrong,
      },
    },
    { Text: { x: 412, y: 169, baseline_y: 182, size: 12.5, weight: "Regular", family: "Mono", color: accentBright, text: "fontKerning = \"normal\"" } },
    { Text: { x: 582, y: 168, baseline_y: 182, size: 14, weight: "Regular", family: "Sans", color: fg, text: "on a shared baseline." } },

    // Per-corner RoundedRect snippet card (top radius 8 / bottom radius 8)
    {
      RoundedRect: {
        x: 296,
        y: 204,
        w: 644,
        h: 34,
        radius: { tl: 8, tr: 8, br: 0, bl: 0 },
        fill: surface2,
        border_width: 1,
        border_color: borderStrong,
      },
    },
    { ...iconCmd(310, 213, 16, "List", fgMuted) },
    { Text: { x: 334, y: 214, baseline_y: 226, size: 11.5, weight: "Bold", family: "Mono", color: fgMuted, text: "rust · DrawCmd::RoundedRect" } },
    {
      RoundedRect: {
        x: 296,
        y: 237,
        w: 644,
        h: 64,
        radius: { tl: 0, tr: 0, br: 8, bl: 8 },
        fill: surface1,
        border_width: 1,
        border_color: borderStrong,
      },
    },
    { Text: { x: 314, y: 254, baseline_y: 266, size: 12.5, weight: "Regular", family: "Mono", color: fg, text: "Radius { tl: 8.0, tr: 8.0, br: 0.0, bl: 0.0 }" } },
    { Text: { x: 314, y: 274, baseline_y: 286, size: 12.5, weight: "Regular", family: "Mono", color: accentBright, text: "ctx.textBaseline = \"alphabetic\";" } },

    // Clipped PluginSlot card with host-owned header OUTSIDE clip
    {
      RoundedRect: {
        x: 296,
        y: 320,
        w: 644,
        h: 30,
        radius: { tl: 8, tr: 8, br: 0, bl: 0 },
        fill: surface2,
        border_width: 1,
        border_color: borderStrong,
      },
    },
    { ...iconCmd(308, 327, 16, "Badge", accentBright) },
    { Text: { x: 330, y: 328, baseline_y: 339, size: 11, weight: "Bold", family: "Sans", color: accentBright, text: "Embedded · sample-widget" } },
    {
      RoundedRect: {
        x: 296,
        y: 349,
        w: 644,
        h: 82,
        radius: { tl: 0, tr: 0, br: 8, bl: 8 },
        fill: surface1,
        border_width: 1,
        border_color: borderStrong,
      },
    },
    // PushClip strictly inside PluginSlot body; magenta bar attempts overflow past x=940 and y=431
    { PushClip: { x: 297, y: 350, w: 642, h: 80 } },
    { Rect: { x: 312, y: 368, w: 180, h: 24, fill: accent } },
    { Rect: { x: 910, y: 368, w: 60, h: 24, fill: overflowMagenta } },
    { Text: { x: 324, y: 374, baseline_y: 385, size: 11.5, weight: "Bold", family: "Sans", color: rgb(255, 255, 255), text: "Metric Card (clipped)" } },
    { Text: { x: 312, y: 404, baseline_y: 416, size: 12, weight: "Regular", family: "Mono", color: fgMuted, text: "frames_rendered = 1 · clip_overflow_blocked = true" } },
    "PopClip",

    // Vector icon gallery card
    {
      RoundedRect: {
        x: 296,
        y: 452,
        w: 644,
        h: 112,
        radius: { tl: 8, tr: 8, br: 8, bl: 8 },
        fill: surface1,
        border_width: 1,
        border_color: border,
      },
    },
    { Text: { x: 312, y: 468, baseline_y: 479, size: 11, weight: "Bold", family: "Sans", color: fgSubtle, text: "VECTOR ICON GALLERY (ROUNDED CAPS)" } },

    // Visible scrollbar thumb
    {
      RoundedRect: {
        x: 966,
        y: 120,
        w: 6,
        h: 140,
        radius: { tl: 3, tr: 3, br: 3, bl: 3 },
        fill: surface3,
        border_width: 0,
        border_color: rgb(0, 0, 0, 0),
      },
    },

    // Search/filter input with focused_input_rect and action button
    {
      RoundedRect: {
        x: 296,
        y: 706,
        w: 660,
        h: 74,
        radius: { tl: 10, tr: 10, br: 10, bl: 10 },
        fill: surface1,
        border_width: 1.5,
        border_color: accent,
      },
    },
    { Text: { x: 316, y: 726, baseline_y: 740, size: 14, weight: "Regular", family: "Sans", color: fgSubtle, text: "Filter messages… (Ctrl+Enter to apply)" } },
    {
      RoundedRect: {
        x: 866,
        y: 728,
        w: 74,
        h: 34,
        radius: { tl: 8, tr: 8, br: 8, bl: 8 },
        fill: accent,
        border_width: 0,
        border_color: rgb(0, 0, 0, 0),
      },
    },
    { ...iconCmd(878, 737, 16, "Envelope", rgb(255, 255, 255)) },
    { Text: { x: 898, y: 738, baseline_y: 750, size: 12.5, weight: "Bold", family: "Sans", color: rgb(255, 255, 255), text: "Filter" } },

    // Inspector panel solid swatches for RGB spot checks + effects coverage
    { Text: { x: 1004, y: 24, baseline_y: 36, size: 11, weight: "Bold", family: "Sans", color: fgSubtle, text: "INSPECTOR" } },
    { Rect: { x: 1004, y: 56, w: 252, h: 40, fill: accent } },
    { Rect: { x: 1004, y: 110, w: 120, h: 40, fill: dotRunning } },
    { Rect: { x: 1136, y: 110, w: 120, h: 40, fill: dotIdle } },
    { Rect: { x: 1004, y: 164, w: 252, h: 40, fill: surface2 } },
    { Text: { x: 1004, y: 230, baseline_y: 242, size: 12, weight: "Regular", family: "Mono", color: fgMuted, text: "scale_factor: 1.0" } },
    { Text: { x: 1004, y: 252, baseline_y: 264, size: 12, weight: "Regular", family: "Mono", color: fgMuted, text: "viewport: 1280x800" } },

    // Effects coverage in lower inspector: BoxShadow, LinearGradient, BorderSides, Outline, StyledLine, Image, EdgeFade, Opacity
    {
      BoxShadow: {
        x: 1004,
        y: 290,
        w: 252,
        h: 44,
        radius: { tl: 8, tr: 8, br: 8, bl: 8 },
        shadow: { offset_x: 0, offset_y: 4, blur: 10, spread: 0, color: rgb(0, 0, 0, 120) },
      },
    },
    {
      LinearGradient: {
        x: 1004,
        y: 290,
        w: 252,
        h: 44,
        radius: { tl: 8, tr: 8, br: 8, bl: 8 },
        gradient: {
          angle_deg: 90,
          stops: [
            { offset: 0, color: accent },
            { offset: 1, color: dotRunning },
          ],
        },
      },
    },
    {
      BorderSides: {
        x: 1004,
        y: 352,
        w: 252,
        h: 36,
        radius: { tl: 6, tr: 6, br: 6, bl: 6 },
        top: { width: 2, color: accentBright, style: "Dashed" },
        right: { width: 1, color: borderStrong, style: "Solid" },
        bottom: { width: 2, color: dotIdle, style: "Dotted" },
        left: { width: 1, color: borderStrong, style: "Solid" },
      },
    },
    {
      Outline: {
        x: 1008,
        y: 404,
        w: 244,
        h: 32,
        radius: { tl: 6, tr: 6, br: 6, bl: 6 },
        outline: { width: 2, offset: 2, color: accentBright, style: "Solid" },
      },
    },
    { StyledLine: { x1: 1004, y1: 454, x2: 1256, y2: 454, width: 2, color: dotWarning, style: "Dashed" } },
    {
      Image: {
        x: 1004,
        y: 468,
        w: 48,
        h: 32,
        image_id: "sample-cover",
        fit: "Cover",
        radius: { tl: 4, tr: 4, br: 4, bl: 4 },
      },
    },
    { PushEdgeFade: { x: 1004, y: 516, w: 252, h: 32, fade: { top: 0, right: 24, bottom: 0, left: 0, solid_fraction: 0 } } },
    { Text: { x: 1008, y: 524, baseline_y: 536, size: 12, weight: "Regular", family: "Sans", color: fg, text: "Faded trailing track title" } },
    "PopEdgeFade",
    { PushOpacity: { alpha: 0.6 } },
    { Rect: { x: 1004, y: 562, w: 252, h: 24, fill: surface3 } },
    "PopOpacity",
  ];

  // Append all vector icons into two clean rows inside the gallery card.
  for (let i = 0; i < ALL_ICONS.length; i++) {
    const col = i < 9 ? i : i - 9;
    const row = i < 9 ? 0 : 1;
    const ix = 318 + col * 68;
    const iy = 492 + row * 36;
    cmds.push(iconCmd(ix, iy, 18, ALL_ICONS[i], i === 6 ? accentBright : fg));
  }

  return {
    frame_seq: 1,
    last_input_seq: 0,
    last_input_ts_ns: 0,
    width: W,
    height: H,
    scale_factor: 1.0,
    bg: surface0,
    cmds,
    semantics: [
      { id: "sidebar", role: "region", rect: { x: 0, y: 0, w: 272, h: H }, label: "Sidebar", paint_order: 1, disabled: false, owner_plugin_id: null },
      { id: "filter-input", role: "textbox", rect: { x: 310, y: 718, w: 540, h: 48 }, label: "Filter", paint_order: 50, disabled: false, owner_plugin_id: null },
    ],
    hit_boxes: [],
    scroll_metrics: [
      { scroll_id: "items", visible_rows_hint: 12, content_height: 1800, viewport_height: 620, max_scroll_px: 1180, scroll_offset_px: 120, thumb_rect: { x: 966, y: 120, w: 6, h: 140 } },
    ],
    focused_input_rect: {
      id: "filter-input",
      rect: { x: 312, y: 720, w: 536, h: 44 },
      multiline: true,
      masked: false,
      font_size: 14,
      family: "Sans",
      caret_rect: { x: 316, y: 724, w: 2, h: 18 },
    },
  };
}

// ========================================================================= Pure-Node PNG decoder

const PNG_SIG = Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]);

function paethPredictor(a, b, c) {
  const p = a + b - c;
  const pa = Math.abs(p - a);
  const pb = Math.abs(p - b);
  const pc = Math.abs(p - c);
  if (pa <= pb && pa <= pc) return a;
  if (pb <= pc) return b;
  return c;
}

/** Decode an 8-bit non-interlaced RGB or RGBA PNG buffer into `{ width, height, data (RGBA Uint8Array) }`. */
export function decodePng(buf) {
  if (buf.length < 8 || !buf.subarray(0, 8).equals(PNG_SIG)) {
    throw new Error("invalid PNG signature");
  }
  let offset = 8;
  let width = 0;
  let height = 0;
  let bitDepth = 0;
  let colorType = 0;
  let interlace = 0;
  const idatChunks = [];

  while (offset + 8 <= buf.length) {
    const length = buf.readUInt32BE(offset);
    const type = buf.subarray(offset + 4, offset + 8).toString("ascii");
    const dataStart = offset + 8;
    const dataEnd = dataStart + length;
    if (dataEnd + 4 > buf.length) throw new Error(`truncated PNG chunk ${type}`);
    const data = buf.subarray(dataStart, dataEnd);
    if (type === "IHDR") {
      width = data.readUInt32BE(0);
      height = data.readUInt32BE(4);
      bitDepth = data[8];
      colorType = data[9];
      interlace = data[12];
    } else if (type === "IDAT") {
      idatChunks.push(data);
    } else if (type === "IEND") {
      break;
    }
    offset = dataEnd + 4;
  }

  if (bitDepth !== 8) throw new Error(`unsupported PNG bit depth ${bitDepth} (expected 8)`);
  if (interlace !== 0) throw new Error(`unsupported PNG interlace method ${interlace}`);
  let bpp;
  if (colorType === 6) bpp = 4; // RGBA
  else if (colorType === 2) bpp = 3; // RGB
  else throw new Error(`unsupported PNG color type ${colorType} (expected 2 RGB or 6 RGBA)`);

  const raw = inflateSync(Buffer.concat(idatChunks));
  const stride = width * bpp;
  const expected = height * (1 + stride);
  if (raw.length < expected) {
    throw new Error(`inflated PNG too short: got ${raw.length}, need ${expected}`);
  }

  const recon = new Uint8Array(height * stride);
  for (let y = 0; y < height; y++) {
    const filter = raw[y * (1 + stride)];
    const rowIn = y * (1 + stride) + 1;
    const rowOut = y * stride;
    const prevOut = (y - 1) * stride;
    for (let x = 0; x < stride; x++) {
      const val = raw[rowIn + x];
      const a = x >= bpp ? recon[rowOut + x - bpp] : 0;
      const b = y > 0 ? recon[prevOut + x] : 0;
      const c = x >= bpp && y > 0 ? recon[prevOut + x - bpp] : 0;
      let out;
      switch (filter) {
        case 0: out = val; break;
        case 1: out = (val + a) & 0xff; break;
        case 2: out = (val + b) & 0xff; break;
        case 3: out = (val + Math.floor((a + b) / 2)) & 0xff; break;
        case 4: out = (val + paethPredictor(a, b, c)) & 0xff; break;
        default: throw new Error(`unknown PNG filter type ${filter} at row ${y}`);
      }
      recon[rowOut + x] = out;
    }
  }

  const rgbaOut = new Uint8Array(width * height * 4);
  if (bpp === 4) {
    rgbaOut.set(recon);
  } else {
    for (let i = 0, j = 0; i < recon.length; i += 3, j += 4) {
      rgbaOut[j] = recon[i];
      rgbaOut[j + 1] = recon[i + 1];
      rgbaOut[j + 2] = recon[i + 2];
      rgbaOut[j + 3] = 255;
    }
  }
  return { width, height, data: rgbaOut };
}

function getPixel(img, x, y) {
  const idx = (y * img.width + x) * 4;
  return [img.data[idx], img.data[idx + 1], img.data[idx + 2], img.data[idx + 3]];
}

function buildTextMask(displayList, width, height) {
  const mask = new Uint8Array(width * height);
  const scale = displayList.scale_factor > 0 ? displayList.scale_factor : 1;
  for (const cmd of displayList.cmds || []) {
    if (!cmd || typeof cmd !== "object" || !("Text" in cmd)) continue;
    const t = cmd.Text;
    const estW = Math.max(t.size, (t.text?.length || 0) * t.size * 0.72) + 8;
    const x0 = Math.max(0, Math.floor((t.x - 2) * scale));
    const x1 = Math.min(width, Math.ceil((t.x + estW) * scale));
    const y0 = Math.max(0, Math.floor((t.y - 4) * scale));
    const y1 = Math.min(height, Math.ceil((t.baseline_y + t.size * 0.4 + 2) * scale));
    for (let y = y0; y < y1; y++) {
      for (let x = x0; x < x1; x++) mask[y * width + x] = 1;
    }
  }
  return mask;
}

function buildSolidInteriorMask(displayList, width, height, textMask) {
  const mask = new Uint8Array(width * height);
  const scale = displayList.scale_factor > 0 ? displayList.scale_factor : 1;
  const clearBox = (bx0, by0, bx1, by1) => {
    const x0 = Math.max(0, Math.floor(bx0 * scale));
    const y0 = Math.max(0, Math.floor(by0 * scale));
    const x1 = Math.min(width, Math.ceil(bx1 * scale));
    const y1 = Math.min(height, Math.ceil(by1 * scale));
    for (let y = y0; y < y1; y++) {
      for (let x = x0; x < x1; x++) mask[y * width + x] = 0;
    }
  };
  // Painter's-order unobstructed interior mask: opaque unclipped Rect interiors (inset 4px)
  // set mask = 1, and any subsequent non-Rect primitive clears mask = 0 where it draws on top.
  let clipDepth = 0;
  for (const cmd of displayList.cmds || []) {
    if (cmd === "PopClip") { clipDepth = Math.max(0, clipDepth - 1); continue; }
    if (!cmd || typeof cmd !== "object") continue;
    if ("PushClip" in cmd) {
      const c = cmd.PushClip;
      clearBox(c.x - 2, c.y - 2, c.x + c.w + 2, c.y + c.h + 2);
      clipDepth++;
      continue;
    }
    if ("Rect" in cmd) {
      const r = cmd.Rect;
      if (clipDepth === 0 && r.w >= 16 && r.h >= 16 && r.fill?.a === 255) {
        const x0 = Math.max(0, Math.ceil((r.x + 4) * scale));
        const y0 = Math.max(0, Math.ceil((r.y + 4) * scale));
        const x1 = Math.min(width, Math.floor((r.x + r.w - 4) * scale));
        const y1 = Math.min(height, Math.floor((r.y + r.h - 4) * scale));
        for (let y = y0; y < y1; y++) {
          for (let x = x0; x < x1; x++) {
            const idx = y * width + x;
            if (!textMask[idx]) mask[idx] = 1;
          }
        }
      } else if (clipDepth === 0) {
        clearBox(r.x - 2, r.y - 2, r.x + r.w + 2, r.y + r.h + 2);
      }
    } else if ("RoundedRect" in cmd) {
      const r = cmd.RoundedRect;
      clearBox(r.x - 2, r.y - 2, r.x + r.w + 2, r.y + r.h + 2);
    } else if ("Circle" in cmd) {
      const c = cmd.Circle;
      clearBox(c.cx - c.r - 2, c.cy - c.r - 2, c.cx + c.r + 2, c.cy + c.r + 2);
    } else if ("Line" in cmd) {
      const l = cmd.Line;
      const pad = Math.max(2, (l.width || 1) + 1);
      clearBox(Math.min(l.x1, l.x2) - pad, Math.min(l.y1, l.y2) - pad, Math.max(l.x1, l.x2) + pad, Math.max(l.y1, l.y2) + pad);
    } else if ("Icon" in cmd) {
      const ic = cmd.Icon;
      clearBox(ic.x - 2, ic.y - 2, ic.x + ic.size + 2, ic.y + ic.size + 2);
    }
  }
  return mask;
}

function compareImages(imgA, imgB, textMask, solidMask) {
  if (imgA.width !== imgB.width || imgA.height !== imgB.height) {
    throw new Error(
      `dimension mismatch: ${imgA.width}x${imgA.height} vs ${imgB.width}x${imgB.height}`,
    );
  }
  const n = imgA.width * imgA.height;
  let totalAbs = 0;
  let maxDiff = 0;
  let diffPixels = 0;
  let nonTextAbs = 0;
  let nonTextCount = 0;
  let solidAbs = 0;
  let solidCount = 0;

  for (let i = 0; i < n; i++) {
    const p = i * 4;
    const dr = Math.abs(imgA.data[p] - imgB.data[p]);
    const dg = Math.abs(imgA.data[p + 1] - imgB.data[p + 1]);
    const db = Math.abs(imgA.data[p + 2] - imgB.data[p + 2]);
    const sum = dr + dg + db;
    totalAbs += sum;
    if (sum > 0) diffPixels++;
    if (dr > maxDiff) maxDiff = dr;
    if (dg > maxDiff) maxDiff = dg;
    if (db > maxDiff) maxDiff = db;
    if (!textMask[i]) {
      nonTextAbs += sum;
      nonTextCount++;
    }
    if (solidMask[i]) {
      solidAbs += sum;
      solidCount++;
    }
  }

  return {
    overallMae: Number((totalAbs / (n * 3)).toFixed(4)),
    nonTextMae: nonTextCount > 0 ? Number((nonTextAbs / (nonTextCount * 3)).toFixed(4)) : 0,
    solidInteriorMae: solidCount > 0 ? Number((solidAbs / (solidCount * 3)).toFixed(4)) : 0,
    maxChannelDiff: maxDiff,
    diffPixels,
    totalPixels: n,
    nonTextPixels: nonTextCount,
    solidInteriorPixels: solidCount,
  };
}

function nonBgCoverage(img, bg) {
  const n = img.width * img.height;
  let nonBg = 0;
  for (let i = 0; i < n; i++) {
    const p = i * 4;
    if (
      Math.abs(img.data[p] - bg.r) > 2 ||
      Math.abs(img.data[p + 1] - bg.g) > 2 ||
      Math.abs(img.data[p + 2] - bg.b) > 2
    ) {
      nonBg++;
    }
  }
  return Number((nonBg / n).toFixed(4));
}

function runSpotChecks(img, displayList, isBuiltInFixture) {
  const checks = [];
  const scale = displayList.scale_factor > 0 ? displayList.scale_factor : 1;
  const checkPoint = (name, x, y, want, tol = 2) => {
    const px = Math.min(img.width - 1, Math.max(0, Math.round(x * scale)));
    const py = Math.min(img.height - 1, Math.max(0, Math.round(y * scale)));
    const got = getPixel(img, px, py);
    const ok =
      Math.abs(got[0] - want[0]) <= tol &&
      Math.abs(got[1] - want[1]) <= tol &&
      Math.abs(got[2] - want[2]) <= tol;
    checks.push({ name, x: px, y: py, want, got: got.slice(0, 3), ok });
  };

  if (isBuiltInFixture) {
    checkPoint("sidebar-bg", 100, 600, [0x10, 0x12, 0x16]);
    checkPoint("main-bg", 600, 620, [0x14, 0x16, 0x1a]);
    checkPoint("inspector-accent-swatch", 1100, 76, [0x25, 0x63, 0xeb]);
    checkPoint("inspector-running-swatch", 1060, 130, [0x38, 0xbd, 0xf8]);
    checkPoint("inspector-idle-swatch", 1190, 130, [0x22, 0xc5, 0x5e]);
    // Proof that PushClip/PopClip clipped the overflowing magenta bar at x=939.
    checkPoint("plugin-clip-blocked-overflow", 950, 380, [0x14, 0x16, 0x1a]);
    checkPoint("plugin-clip-inside-bar", 920, 380, [0xff, 0x00, 0xff]);
  }
  return checks;
}

// ========================================================================= Ephemeral HTTP server

function discoverFontDir() {
  for (const dir of FONT_DIR_CANDIDATES) {
    if (STATIC_FONTS.every((f) => existsSync(join(dir, f)))) return dir;
  }
  return null;
}

function startStaticServer({ fontDir, displayListJson }) {
  const files = new Map([
    ["/", { body: readFileSync(join(HERE, "index.html")), type: "text/html; charset=utf-8" }],
    ["/index.html", { body: readFileSync(join(HERE, "index.html")), type: "text/html; charset=utf-8" }],
    ["/mycena-canvas.js", { body: readFileSync(join(HERE, "mycena-canvas.js")), type: "application/javascript; charset=utf-8" }],
    ["/dom-input.js", { body: readFileSync(join(HERE, "dom-input.js")), type: "application/javascript; charset=utf-8" }],
    ["/display-list.json", { body: Buffer.from(displayListJson, "utf8"), type: "application/json; charset=utf-8" }],
  ]);
  for (const f of STATIC_FONTS) {
    files.set(`/fonts/${f}`, { body: readFileSync(join(fontDir, f)), type: "font/ttf" });
  }
  const extraDirs = [
    fontDir,
    "/usr/share/fonts/truetype/liberation",
    "/usr/share/fonts/liberation",
  ];
  const extraFonts = [
    "DejaVuSans-ExtraLight.ttf",
    "DejaVuSans-Oblique.ttf",
    "DejaVuSans-BoldOblique.ttf",
    "DejaVuSansMono-Oblique.ttf",
    "DejaVuSansMono-BoldOblique.ttf",
    "LiberationSans-Regular.ttf",
    "LiberationSans-Bold.ttf",
    "LiberationSans-Italic.ttf",
    "LiberationSans-BoldItalic.ttf",
    "LiberationMono-Regular.ttf",
    "LiberationMono-Bold.ttf",
    "LiberationMono-Italic.ttf",
    "LiberationMono-BoldItalic.ttf",
  ];
  for (const f of extraFonts) {
    for (const d of extraDirs) {
      const p = join(d, f);
      if (existsSync(p)) {
        files.set(`/fonts/${f}`, { body: readFileSync(p), type: "font/ttf" });
        break;
      }
    }
  }

  const server = http.createServer((req, res) => {
    const urlPath = (req.url || "/").split("?")[0];
    if (urlPath === "/favicon.ico") {
      res.writeHead(204);
      res.end();
      return;
    }
    const entry = files.get(urlPath);
    if (!entry) {
      res.writeHead(404);
      res.end("not found");
      return;
    }
    res.writeHead(200, { "content-type": entry.type, "cache-control": "no-store" });
    res.end(entry.body);
  });

  return new Promise((resolveServer, reject) => {
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      resolveServer({
        url: `http://127.0.0.1:${addr.port}/index.html`,
        close: () => new Promise((r) => server.close(() => r())),
      });
    });
  });
}

// ========================================================================= Minimal WebSocket RPC helper

function createJsonWsClient(wsUrl) {
  return new Promise((resolveClient, rejectClient) => {
    const ws = new WebSocket(wsUrl);
    let nextId = 1;
    const pending = new Map();
    const listeners = new Map();

    const failAll = (err) => {
      for (const { reject } of pending.values()) reject(err);
      pending.clear();
    };

    ws.addEventListener("open", () => {
      resolveClient({
        send(method, params = {}) {
          const id = nextId++;
          return new Promise((resolve, reject) => {
            pending.set(id, { resolve, reject });
            ws.send(JSON.stringify({ id, method, params }));
          });
        },
        on(method, cb) {
          if (!listeners.has(method)) listeners.set(method, []);
          listeners.get(method).push(cb);
        },
        close() {
          try { ws.close(); } catch { /* ignore */ }
        },
      });
    });

    ws.addEventListener("message", (event) => {
      const msg = JSON.parse(String(event.data));
      if (msg.id !== undefined && pending.has(msg.id)) {
        const { resolve, reject } = pending.get(msg.id);
        pending.delete(msg.id);
        if (msg.error) reject(new Error(JSON.stringify(msg.error)));
        else resolve(msg.result);
      } else if (msg.method && listeners.has(msg.method)) {
        for (const cb of listeners.get(msg.method)) cb(msg.params);
      }
    });

    ws.addEventListener("error", (err) => {
      const e = err instanceof Error ? err : new Error(err?.message || "WebSocket error");
      failAll(e);
      rejectClient(e);
    });
    ws.addEventListener("close", () => {
      failAll(new Error("WebSocket closed"));
    });
  });
}

function stopProcess(child) {
  return new Promise((resolveStop) => {
    if (!child || child.exitCode !== null || child.signalCode !== null) {
      resolveStop();
      return;
    }
    const timer = setTimeout(() => child.kill("SIGKILL"), 3000);
    timer.unref();
    child.once("exit", () => {
      clearTimeout(timer);
      resolveStop();
    });
    child.kill("SIGTERM");
  });
}

async function waitForFile(path, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (existsSync(path)) {
      const text = readFileSync(path, "utf8").trim();
      if (text.length > 0) return text;
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`timed out waiting for ${path}`);
}

// ========================================================================= Chrome (CDP)

async function runChrome({ url, width, height, scale, outPng }) {
  const profileDir = mkdtempSync(join(tmpdir(), "mycena-chrome-"));
  const proc = spawn(
    "google-chrome",
    [
      "--headless=new",
      "--disable-gpu",
      "--no-sandbox",
      "--disable-dev-shm-usage",
      "--disable-extensions",
      "--no-first-run",
      "--no-default-browser-check",
      "--disable-background-networking",
      `--user-data-dir=${profileDir}`,
      "--remote-debugging-port=0",
      `--window-size=${width},${height}`,
      "about:blank",
    ],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
  let stderr = "";
  proc.stderr.on("data", (d) => { stderr += d.toString("utf8"); });

  let client = null;
  try {
    const portText = await waitForFile(join(profileDir, "DevToolsActivePort"));
    const port = Number(portText.split("\n")[0].trim());
    const targetsResp = await fetch(`http://127.0.0.1:${port}/json/list`);
    const targets = await targetsResp.json();
    const pageTarget = targets.find((t) => t.type === "page") || targets[0];
    if (!pageTarget?.webSocketDebuggerUrl) {
      throw new Error(`Chrome CDP page target missing: ${JSON.stringify(targets)}`);
    }

    client = await createJsonWsClient(pageTarget.webSocketDebuggerUrl);
    await client.send("Page.enable");
    await client.send("Runtime.enable");
    await client.send("Emulation.setDeviceMetricsOverride", {
      width,
      height,
      deviceScaleFactor: scale,
      mobile: false,
    });
    await client.send("Page.navigate", { url });

    const readyEval = await client.send("Runtime.evaluate", {
      expression: `(async () => {
        const deadline = Date.now() + 15000;
        while (!window.__mycenaReady && Date.now() < deadline) {
          await new Promise((r) => setTimeout(r, 25));
        }
        if (!window.__mycenaReady) throw new Error("window.__mycenaReady missing");
        return await window.__mycenaReady;
      })()`,
      awaitPromise: true,
      returnByValue: true,
    });
    if (readyEval.exceptionDetails) {
      throw new Error(`Chrome page error: ${JSON.stringify(readyEval.exceptionDetails)}`);
    }
    const ready = readyEval.result?.value;

    const domInputEval = await client.send("Runtime.evaluate", {
      expression: "window.__mycenaTestDomInput()",
      returnByValue: true,
    });
    if (domInputEval.exceptionDetails) {
      throw new Error(`Chrome DOM input test threw: ${JSON.stringify(domInputEval.exceptionDetails)}`);
    }
    const domInput = domInputEval.result?.value;

    const shot = await client.send("Page.captureScreenshot", {
      format: "png",
      captureBeyondViewport: false,
    });
    const pngBuf = Buffer.from(shot.data, "base64");
    writeFileSync(outPng, pngBuf);

    return { browser: "google-chrome", ready, domInput, pngBuf };
  } catch (err) {
    throw new Error(`${err.message}\nchrome stderr: ${stderr.slice(-1000)}`);
  } finally {
    client?.close();
    await stopProcess(proc);
    rmSync(profileDir, { recursive: true, force: true });
  }
}

// ========================================================================= Firefox (WebDriver BiDi)

function waitForBidiUrl(proc, timeoutMs = 20000) {
  return new Promise((resolveUrl, rejectUrl) => {
    let combined = "";
    let settled = false;
    const onData = (chunk) => {
      combined += chunk.toString("utf8");
      const m = combined.match(/WebDriver BiDi listening on (ws:\/\/127\.0\.0\.1:\d+)/);
      if (m && !settled) {
        settled = true;
        clearTimeout(timer);
        resolveUrl(m[1] + "/session");
      }
    };
    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        rejectUrl(new Error(`Firefox BiDi timed out: ${combined.slice(-1000)}`));
      }
    }, timeoutMs);
    proc.stdout.on("data", onData);
    proc.stderr.on("data", onData);
    proc.on("exit", (code, sig) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        rejectUrl(new Error(`Firefox exited early (code=${code}, sig=${sig}): ${combined.slice(-1000)}`));
      }
    });
  });
}

async function runFirefox({ url, width, height, scale, outPng }) {
  const profileDir = mkdtempSync(join(tmpdir(), "mycena-firefox-"));
  const proc = spawn(
    "firefox",
    [
      "--headless",
      "--no-remote",
      "--profile",
      profileDir,
      "--remote-debugging-port=0",
      `--window-size=${width},${height}`,
      "about:blank",
    ],
    { stdio: ["ignore", "pipe", "pipe"] },
  );

  let client = null;
  try {
    const wsUrl = await waitForBidiUrl(proc);
    client = await createJsonWsClient(wsUrl);
    await client.send("session.new", { capabilities: {} });
    const tree = await client.send("browsingContext.getTree", {});
    const context = tree.contexts?.[0]?.context;
    if (!context) throw new Error(`Firefox BiDi returned no browsing context: ${JSON.stringify(tree)}`);

    await client.send("browsingContext.setViewport", {
      context,
      viewport: { width, height },
      devicePixelRatio: scale,
    });

    await client.send("browsingContext.navigate", {
      context,
      url,
      wait: "complete",
    });

    const readyEval = await client.send("script.evaluate", {
      expression: `(async () => {
        const deadline = Date.now() + 15000;
        while (!window.__mycenaReady && Date.now() < deadline) {
          await new Promise((r) => setTimeout(r, 25));
        }
        if (!window.__mycenaReady) throw new Error("window.__mycenaReady missing");
        return JSON.stringify(await window.__mycenaReady);
      })()`,
      target: { context },
      awaitPromise: true,
      resultOwnership: "none",
    });
    if (readyEval.type === "exception") {
      throw new Error(`Firefox page error: ${JSON.stringify(readyEval.exceptionDetails)}`);
    }
    const ready = JSON.parse(readyEval.result.value);

    const domInputEval = await client.send("script.evaluate", {
      expression: "JSON.stringify(window.__mycenaTestDomInput())",
      target: { context },
      awaitPromise: false,
      resultOwnership: "none",
    });
    if (domInputEval.type === "exception") {
      throw new Error(`Firefox DOM input test threw: ${JSON.stringify(domInputEval.exceptionDetails)}`);
    }
    const domInput = JSON.parse(domInputEval.result.value);

    const shot = await client.send("browsingContext.captureScreenshot", {
      context,
      origin: "viewport",
    });
    const pngBuf = Buffer.from(shot.data, "base64");
    writeFileSync(outPng, pngBuf);

    return { browser: "firefox", ready, domInput, pngBuf };
  } finally {
    client?.close();
    await stopProcess(proc);
    rmSync(profileDir, { recursive: true, force: true });
  }
}

// ========================================================================= Headless unit checks

/** Run headless Node unit checks for DomInputOverlay, renderDisplayList, and the default fixture. */
export async function runHeadlessChecks() {
  const prevDocument = globalThis.document;
  try {
    const field = () => {
      globalThis.document = {
        createElement() {
          return Object.assign(new EventTarget(), { style: {}, dataset: {}, setAttribute() {} });
        },
      };
      const sent = [];
      const overlay = new DomInputOverlay({ appendChild() {} }, (e) => sent.push(e.kind));
      const focus = (id) => overlay.update({ id, rect: { x: 0, y: 0, w: 100, h: 40 } });
      focus("first");
      const emit = (type, attrs) => overlay.textarea.dispatchEvent(Object.assign(new Event(type), attrs));
      const picture = (file) =>
        emit("paste", { clipboardData: { items: [{ type: "image/png", getAsFile: () => file }] } });
      return { sent, emit, focus, picture };
    };

    // All declared browser paste shortcuts emit only the native Paste event without a duplicate KeyDown.
    for (const attrs of [
      { key: "v", ctrlKey: true },
      { key: "V", metaKey: true },
      { key: "Insert", shiftKey: true },
    ]) {
      const { sent, emit } = field();
      emit("keydown", attrs);
      emit("paste", { clipboardData: { getData: () => "new" } });
      assert.deepEqual(sent, [{ Paste: { text: "new" } }]);
    }

    // Async image read finishing after Tab still targets the field that had focus at paste time.
    {
      const { sent, focus, picture, emit } = field();
      picture({ arrayBuffer: async () => new Uint8Array([1, 2]).buffer });
      emit("keydown", { key: "Tab" });
      focus("second");
      await Promise.resolve();
      const pasted = sent.find((k) => k.PasteImage);
      assert.ok(pasted, JSON.stringify(sent));
      assert.equal(pasted.PasteImage.target_id, "first");
      assert.deepEqual(pasted.PasteImage.bytes, [1, 2]);
    }

    // Images up to MAX_PASTE_IMAGE_BYTES (50 MiB, matching native) pass intact; larger ones are
    // refused whole (empty bytes) rather than truncated to a damaged prefix.
    {
      const { sent, picture } = field();
      const aboveOldLimit = 4 * 1024 * 1024 + 1;
      picture({ arrayBuffer: async () => new ArrayBuffer(aboveOldLimit) });
      await Promise.resolve();
      assert.equal(sent[0].PasteImage.bytes.length, aboveOldLimit);
    }
    {
      const { sent, picture } = field();
      picture({
        size: MAX_PASTE_IMAGE_BYTES + 1,
        arrayBuffer: async () => {
          throw new Error("oversized file should be refused before reading");
        },
      });
      await Promise.resolve();
      assert.deepEqual(sent[0].PasteImage.bytes, []);
    }
    {
      const { sent, picture } = field();
      picture({ __mycenaBytes: new Uint8Array(MAX_PASTE_IMAGE_BYTES + 1) });
      assert.deepEqual(sent[0].PasteImage.bytes, []);
    }

    // UTF-8 paste truncation stops before an incomplete multi-byte scalar.
    {
      const { sent, emit } = field();
      const prefix = "a".repeat(65535);
      emit("paste", { clipboardData: { getData: () => prefix + "😀" } });
      assert.equal(Buffer.byteLength(sent[0].Paste.text), prefix.length);
    }

    // IME compositionend followed by final insertFromComposition input inserts once,
    // while a subsequent ordinary insertText with the same text is preserved.
    {
      const { sent, emit } = field();
      emit("compositionstart", {});
      emit("compositionend", { data: "あ" });
      emit("input", { inputType: "insertFromComposition", data: "あ", isComposing: false });
      assert.equal(sent.filter((e) => e.TextInsert || e.CompositionEnd).length, 1);
      emit("input", { inputType: "insertText", data: "あ", isComposing: false });
      assert.equal(sent.filter((e) => e.TextInsert || e.CompositionEnd).length, 2);
    }

    const paint = (scale_factor, cmds, opts = {}) => {
      const drawn = [];
      let imagesPainted = 0;
      const noop = () => {};
      const ctx = {
        canvas: {},
        setTransform: noop,
        clearRect: noop,
        save: noop,
        restore: noop,
        beginPath: noop,
        moveTo: noop,
        lineTo: noop,
        quadraticCurveTo: noop,
        closePath: noop,
        clip: noop,
        drawImage: () => {
          imagesPainted++;
        },
        measureText: () => ({ width: 1 }),
        fillText: (s) => drawn.push(s),
      };
      const result = renderDisplayList(ctx, { width: 10, height: 10, scale_factor, cmds }, opts);
      return { drawn, imagesPainted, ...result };
    };

    // Scale factor limit matches native rasterizer cap of 8x.
    assert.equal(paint(10, []).physW, 80);

    // Image commands report painted vs missing images explicitly instead of silently skipping.
    {
      const imgCmd = {
        Image: {
          x: 0,
          y: 0,
          w: 10,
          h: 10,
          image_id: "sample-cover",
          fit: "Cover",
          radius: { tl: 0, tr: 0, br: 0, bl: 0 },
        },
      };
      const withoutMap = paint(1, [imgCmd]);
      assert.equal(withoutMap.imagesDrawn, 0);
      assert.deepEqual(withoutMap.missingImages, ["sample-cover"]);

      const withMap = paint(1, [imgCmd], {
        images: new Map([["sample-cover", { width: 48, height: 32 }]]),
      });
      assert.equal(withMap.imagesDrawn, 1);
      assert.equal(withMap.imagesPainted, 1);
      assert.deepEqual(withMap.missingImages, []);
    }

    // Letter spacing keeps ZWJ emoji grapheme clusters in a single draw call.
    {
      const text = "👩‍💻";
      const { drawn } = paint(1, [{
        Text: {
          x: 0,
          baseline_y: 8,
          size: 8,
          text,
          letter_spacing: 1,
          weight: "Regular",
          family: "Sans",
          color: { r: 0, g: 0, b: 0, a: 255 },
        },
      }]);
      assert.deepEqual(drawn, [text]);
    }

    // Default DisplayList fixture covers every DrawCmd variant.
    {
      const kinds = new Set(
        buildDefaultDisplayList().cmds.map((c) => (typeof c === "string" ? c : Object.keys(c)[0])),
      );
      const missing = [
        "Rect", "RoundedRect", "Line", "Circle", "Icon", "Text", "PushClip", "PopClip", "Image",
        "BorderSides", "Outline", "StyledLine", "BoxShadow", "LinearGradient", "PushEdgeFade",
        "PopEdgeFade", "PushOpacity", "PopOpacity",
      ].filter((k) => !kinds.has(k));
      assert.deepEqual(missing, []);
    }
  } finally {
    if (prevDocument === undefined) delete globalThis.document;
    else globalThis.document = prevDocument;
  }
}

// ========================================================================= CLI & main

function parseArgs(argv) {
  const opts = {
    displayListPath: null,
    fontDir: null,
    outDir: join(tmpdir(), "mycena-browser-verify"),
    nativePngPath: null,
    maxMae: 2.5,
    unitOnly: false,
  };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`missing value for ${arg}`);
      return argv[++i];
    };
    switch (arg) {
      case "--display-list": opts.displayListPath = next(); break;
      case "--font-dir": opts.fontDir = next(); break;
      case "--out-dir": opts.outDir = next(); break;
      case "--native-png": opts.nativePngPath = next(); break;
      case "--max-mae": opts.maxMae = Number(next()); break;
      case "--unit": opts.unitOnly = true; break;
      case "-h":
      case "--help":
        return { help: true };
      default:
        throw new Error(`unexpected argument: ${arg}`);
    }
  }
  return opts;
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.help) {
    console.log(
      "usage: node browser/verify-browsers.mjs [--unit] [--display-list <path.json>] [--font-dir <path>] [--out-dir <path>] [--native-png <path.png>] [--max-mae <float>]",
    );
    return;
  }

  await runHeadlessChecks();
  if (opts.unitOnly) {
    console.log("browser headless unit checks: ok");
    return;
  }

  const fontDir = opts.fontDir ? resolve(opts.fontDir) : discoverFontDir();
  if (!fontDir) {
    throw new Error("could not locate static DejaVu fonts; pass --font-dir <path>");
  }
  for (const f of STATIC_FONTS) {
    if (!existsSync(join(fontDir, f))) {
      throw new Error(`missing static font ${f} in ${fontDir}`);
    }
  }

  const isBuiltInFixture = !opts.displayListPath;
  const displayList = isBuiltInFixture
    ? buildDefaultDisplayList()
    : JSON.parse(readFileSync(opts.displayListPath, "utf8"));
  const width = Math.round(displayList.width);
  const height = Math.round(displayList.height);
  const scale = Number.isFinite(displayList.scale_factor) && displayList.scale_factor > 0
    ? displayList.scale_factor
    : 1;
  const physW = Math.round(displayList.width * scale);
  const physH = Math.round(displayList.height * scale);

  const outDir = resolve(opts.outDir);
  mkdirSync(outDir, { recursive: true });
  const displayListJson = JSON.stringify(displayList);
  writeFileSync(join(outDir, "display-list.json"), displayListJson + "\n");

  const server = await startStaticServer({ fontDir, displayListJson });
  let chromeRes;
  let firefoxRes;
  try {
    chromeRes = await runChrome({
      url: server.url,
      width,
      height,
      scale,
      outPng: join(outDir, "chrome.png"),
    });
    firefoxRes = await runFirefox({
      url: server.url,
      width,
      height,
      scale,
      outPng: join(outDir, "firefox.png"),
    });
  } finally {
    await server.close();
  }

  const chromeImg = decodePng(chromeRes.pngBuf);
  const firefoxImg = decodePng(firefoxRes.pngBuf);
  const textMask = buildTextMask(displayList, physW, physH);
  const solidMask = buildSolidInteriorMask(displayList, physW, physH, textMask);

  const chromeCov = nonBgCoverage(chromeImg, displayList.bg);
  const firefoxCov = nonBgCoverage(firefoxImg, displayList.bg);
  const chromeSpots = runSpotChecks(chromeImg, displayList, isBuiltInFixture);
  const firefoxSpots = runSpotChecks(firefoxImg, displayList, isBuiltInFixture);
  const chromeVsFirefox = compareImages(chromeImg, firefoxImg, textMask, solidMask);

  if (!Number.isFinite(opts.maxMae) || opts.maxMae < 0) {
    throw new Error(`--max-mae must be a finite non-negative number, got ${opts.maxMae}`);
  }

  let nativeComparison = null;
  let nativeDimMismatch = null;
  if (opts.nativePngPath) {
    const nativeImg = decodePng(readFileSync(opts.nativePngPath));
    if (nativeImg.width !== physW || nativeImg.height !== physH) {
      nativeDimMismatch = `Native PNG size ${nativeImg.width}x${nativeImg.height} != ${physW}x${physH}`;
    } else {
      nativeComparison = {
        nativePng: opts.nativePngPath,
        dimensions: `${nativeImg.width}x${nativeImg.height}`,
        chromeVsNative: compareImages(chromeImg, nativeImg, textMask, solidMask),
        firefoxVsNative: compareImages(firefoxImg, nativeImg, textMask, solidMask),
      };
    }
  }

  const failures = [];
  if (nativeDimMismatch) failures.push(nativeDimMismatch);
  if (nativeComparison) {
    if (nativeComparison.chromeVsNative.solidInteriorMae > 2.0) {
      failures.push(`Chrome-vs-Native solid interior MAE ${nativeComparison.chromeVsNative.solidInteriorMae} > 2.0`);
    }
    if (nativeComparison.firefoxVsNative.solidInteriorMae > 2.0) {
      failures.push(`Firefox-vs-Native solid interior MAE ${nativeComparison.firefoxVsNative.solidInteriorMae} > 2.0`);
    }
  }
  if (!chromeRes.ready?.fontStatus?.allLoaded) failures.push("Chrome failed to load all 4 static DejaVu fonts");
  if (!firefoxRes.ready?.fontStatus?.allLoaded) failures.push("Firefox failed to load all 4 static DejaVu fonts");
  if (chromeRes.ready?.renderResult?.unknownCmds?.length > 0) failures.push("Chrome encountered unknown DrawCmd");
  if (firefoxRes.ready?.renderResult?.unknownCmds?.length > 0) failures.push("Firefox encountered unknown DrawCmd");
  if (chromeRes.ready?.renderResult?.clipWarnings?.length > 0) failures.push("Chrome had clip stack warnings");
  if (firefoxRes.ready?.renderResult?.clipWarnings?.length > 0) failures.push("Firefox had clip stack warnings");
  if (chromeRes.ready?.renderResult?.missingImages?.length > 0) {
    failures.push(`Chrome skipped missing images: ${JSON.stringify(chromeRes.ready.renderResult.missingImages)}`);
  }
  if (firefoxRes.ready?.renderResult?.missingImages?.length > 0) {
    failures.push(`Firefox skipped missing images: ${JSON.stringify(firefoxRes.ready.renderResult.missingImages)}`);
  }
  if (!chromeRes.domInput?.ok) failures.push(`Chrome DOM input checks failed: ${JSON.stringify(chromeRes.domInput?.checks)}`);
  if (!firefoxRes.domInput?.ok) failures.push(`Firefox DOM input checks failed: ${JSON.stringify(firefoxRes.domInput?.checks)}`);
  if (chromeImg.width !== physW || chromeImg.height !== physH) failures.push(`Chrome PNG size ${chromeImg.width}x${chromeImg.height} != ${physW}x${physH}`);
  if (firefoxImg.width !== physW || firefoxImg.height !== physH) failures.push(`Firefox PNG size ${firefoxImg.width}x${firefoxImg.height} != ${physW}x${physH}`);
  if (chromeCov <= 0.05) failures.push(`Chrome non-bg coverage too low: ${chromeCov}`);
  if (firefoxCov <= 0.05) failures.push(`Firefox non-bg coverage too low: ${firefoxCov}`);
  for (const sc of chromeSpots) if (!sc.ok) failures.push(`Chrome spot check failed: ${JSON.stringify(sc)}`);
  for (const sc of firefoxSpots) if (!sc.ok) failures.push(`Firefox spot check failed: ${JSON.stringify(sc)}`);
  if (chromeVsFirefox.overallMae > opts.maxMae) {
    failures.push(`Chrome-vs-Firefox overall MAE ${chromeVsFirefox.overallMae} > ${opts.maxMae}`);
  }
  if (chromeVsFirefox.solidInteriorMae > 0) {
    failures.push(`Chrome-vs-Firefox solid interior MAE ${chromeVsFirefox.solidInteriorMae} > 0`);
  }

  const report = {
    passed: failures.length === 0,
    fontDir,
    dimensions: `${physW}x${physH}`,
    scaleFactor: scale,
    outDir,
    chrome: {
      dimensions: `${chromeImg.width}x${chromeImg.height}`,
      nonBgCoverage: chromeCov,
      fonts: chromeRes.ready?.fontStatus,
      render: chromeRes.ready?.renderResult,
      domInputChecks: chromeRes.domInput?.checks,
      spotChecks: chromeSpots,
    },
    firefox: {
      dimensions: `${firefoxImg.width}x${firefoxImg.height}`,
      nonBgCoverage: firefoxCov,
      fonts: firefoxRes.ready?.fontStatus,
      render: firefoxRes.ready?.renderResult,
      domInputChecks: firefoxRes.domInput?.checks,
      spotChecks: firefoxSpots,
    },
    chromeVsFirefox,
    nativeComparison,
    failures,
  };

  writeFileSync(join(outDir, "report.json"), JSON.stringify(report, null, 2) + "\n");
  console.log(JSON.stringify(report, null, 2));
  process.exit(report.passed ? 0 : 1);
}

function entryUrl(argv1) {
  try {
    return pathToFileURL(realpathSync.native(argv1)).href;
  } catch {
    return pathToFileURL(resolve(argv1)).href;
  }
}

const isDirectRun = process.argv[1] && import.meta.url === entryUrl(process.argv[1]);
if (isDirectRun) {
  main().catch((err) => {
    console.error(err?.stack || err);
    process.exit(1);
  });
}
