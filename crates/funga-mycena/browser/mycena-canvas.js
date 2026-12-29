// Browser HTML5 <canvas> renderer for funga-mycena DisplayList JSON.
// Zero dependencies — plain ES module matching crates/funga-mycena/src/proto.rs.

export const STATIC_FONT_FACES = [
  { family: "MycenaSans", weight: "400", style: "normal", file: "DejaVuSans.ttf" },
  { family: "MycenaSans", weight: "700", style: "normal", file: "DejaVuSans-Bold.ttf" },
  { family: "MycenaMono", weight: "400", style: "normal", file: "DejaVuSansMono.ttf" },
  { family: "MycenaMono", weight: "700", style: "normal", file: "DejaVuSansMono-Bold.ttf" },
];

// Optional extended faces loaded if present in fontBaseUrl.
export const OPTIONAL_FONT_FACES = [
  { family: "MycenaSans", weight: "200", style: "normal", file: "DejaVuSans-ExtraLight.ttf" },
  { family: "MycenaSans", weight: "400", style: "italic", file: "DejaVuSans-Oblique.ttf" },
  { family: "MycenaSans", weight: "700", style: "italic", file: "DejaVuSans-BoldOblique.ttf" },
  { family: "MycenaMono", weight: "400", style: "italic", file: "DejaVuSansMono-Oblique.ttf" },
  { family: "MycenaMono", weight: "700", style: "italic", file: "DejaVuSansMono-BoldOblique.ttf" },
  { family: "LiberationSans", weight: "400", style: "normal", file: "LiberationSans-Regular.ttf" },
  { family: "LiberationSans", weight: "700", style: "normal", file: "LiberationSans-Bold.ttf" },
  { family: "LiberationSans", weight: "400", style: "italic", file: "LiberationSans-Italic.ttf" },
  { family: "LiberationSans", weight: "700", style: "italic", file: "LiberationSans-BoldItalic.ttf" },
  { family: "LiberationMono", weight: "400", style: "normal", file: "LiberationMono-Regular.ttf" },
  { family: "LiberationMono", weight: "700", style: "normal", file: "LiberationMono-Bold.ttf" },
  { family: "LiberationMono", weight: "400", style: "italic", file: "LiberationMono-Italic.ttf" },
  { family: "LiberationMono", weight: "700", style: "italic", file: "LiberationMono-BoldItalic.ttf" },
];

const SYNTHETIC_OBLIQUE_SKEW = 0.25; // matches Skia kSkewX (-0.25)
const MAX_PATH_BYTES = 65536; // matches crates/funga-mycena/src/svg_path.rs
const MAX_PATH_COMMANDS = 4096; // matches crates/funga-mycena/src/svg_path.rs

function truncateSvgPath(d) {
  const limit = Math.min(d.length, MAX_PATH_BYTES);
  const arity = { M: 2, L: 2, H: 1, V: 1, C: 6, S: 4, Q: 4, T: 2, A: 7, Z: 0 };
  let i = 0;
  let cmd = "";
  let count = 0;
  const skipWs = () => {
    while (i < limit && (d[i] === " " || d[i] === "\t" || d[i] === "\r" || d[i] === "\n" || d[i] === ",")) i++;
  };
  const readNum = () => {
    skipWs();
    if (i >= limit) return false;
    const start = i;
    if (d[i] === "+" || d[i] === "-") i++;
    let digits = 0;
    while (i < limit && d[i] >= "0" && d[i] <= "9") { i++; digits++; }
    if (i < limit && d[i] === ".") {
      i++;
      while (i < limit && d[i] >= "0" && d[i] <= "9") { i++; digits++; }
    }
    if (digits === 0) { i = start; return false; }
    if (i < limit && (d[i] === "e" || d[i] === "E")) {
      const save = i;
      i++;
      if (i < limit && (d[i] === "+" || d[i] === "-")) i++;
      let ed = 0;
      while (i < limit && d[i] >= "0" && d[i] <= "9") { i++; ed++; }
      if (ed === 0) i = save;
    }
    return true;
  };
  const readFlag = () => {
    skipWs();
    if (i < limit && (d[i] === "0" || d[i] === "1")) { i++; return true; }
    return false;
  };
  while (count < MAX_PATH_COMMANDS) {
    skipWs();
    if (i >= limit) break;
    const ch = d[i];
    if ((ch >= "A" && ch <= "Z") || (ch >= "a" && ch <= "z")) {
      cmd = ch;
      i++;
    } else if (!cmd) {
      break;
    }
    const upper = cmd.toUpperCase();
    const n = arity[upper];
    if (n === undefined) break;
    const cmdEndSave = i;
    let ok = true;
    if (upper === "A") {
      ok = readNum() && readNum() && readNum() && readFlag() && readFlag() && readNum() && readNum();
    } else {
      for (let k = 0; k < n; k++) {
        if (!readNum()) { ok = false; break; }
      }
    }
    if (!ok) { i = cmdEndSave; break; }
    count++;
    if (upper === "M") cmd = cmd === "m" ? "l" : "L";
    if (upper === "Z") cmd = "";
  }
  return d.slice(0, i);
}

/** Format a funga-mycena straight-alpha RGBA8 Color object as a CSS rgba() string. */
export function rgba(c) {
  if (!c) return "rgba(0, 0, 0, 0)";
  const r = Math.max(0, Math.min(255, Math.round(Number(c.r) || 0)));
  const g = Math.max(0, Math.min(255, Math.round(Number(c.g) || 0)));
  const b = Math.max(0, Math.min(255, Math.round(Number(c.b) || 0)));
  const a = Math.max(0, Math.min(255, Number(c.a) ?? 0)) / 255;
  return `rgba(${r}, ${g}, ${b}, ${a})`;
}

/**
 * Clamp per-corner radii `{ tl, tr, br, bl }` per CSS Backgrounds & Borders Level 3 §5.5
 * so adjacent corner sums never exceed the box width or height.
 */
export function clampRadii(w, h, radius) {
  if (!radius || w <= 0 || h <= 0) return [0, 0, 0, 0];
  const tl = Number.isFinite(radius.tl) && radius.tl > 0 ? radius.tl : 0;
  const tr = Number.isFinite(radius.tr) && radius.tr > 0 ? radius.tr : 0;
  const br = Number.isFinite(radius.br) && radius.br > 0 ? radius.br : 0;
  const bl = Number.isFinite(radius.bl) && radius.bl > 0 ? radius.bl : 0;
  if (tl === 0 && tr === 0 && br === 0 && bl === 0) return [0, 0, 0, 0];

  let factor = 1;
  if (tl + tr > 0) factor = Math.min(factor, w / (tl + tr));
  if (tr + br > 0) factor = Math.min(factor, h / (tr + br));
  if (br + bl > 0) factor = Math.min(factor, w / (br + bl));
  if (bl + tl > 0) factor = Math.min(factor, h / (bl + tl));
  if (factor < 0) factor = 0;

  return [tl * factor, tr * factor, br * factor, bl * factor];
}

/** Convert Mycena FontWeight serde value to numeric CSS weight (100..900). */
export function fontWeightNumber(weight) {
  if (typeof weight === "number" && Number.isFinite(weight)) {
    return Math.max(100, Math.min(900, Math.round(weight)));
  }
  if (weight && typeof weight === "object" && "Custom" in weight) {
    return Math.max(100, Math.min(900, Math.round(Number(weight.Custom) || 400)));
  }
  switch (weight) {
    case "Thin": return 100;
    case "ExtraLight": return 200;
    case "Light": return 300;
    case "Regular": return 400;
    case "Medium": return 500;
    case "SemiBold": return 600;
    case "Bold": return 700;
    case "ExtraBold": return 800;
    case "Black": return 900;
    default: return 400;
  }
}

/** Resolve CSS font family alias and numeric weight for a Mycena font spec. */
export function cssFont(size, weight, family, italic = false, fontStack = null) {
  const px = Number.isFinite(size) && size > 0 ? size : 14;
  const cssWeight = String(fontWeightNumber(weight));
  const cssStyle = italic ? "italic " : "";
  const fallback = family === "Mono" ? '"MycenaMono"' : '"MycenaSans"';
  let cssFamily = fallback;
  if (Array.isArray(fontStack) && fontStack.length > 0) {
    const mapped = fontStack
      .filter((s) => typeof s === "string" && s.trim().length > 0)
      .map((s) => {
        const clean = s.replace(/"/g, "");
        if (clean.toLowerCase() === "dejavu sans") return '"MycenaSans"';
        if (clean.toLowerCase() === "dejavu sans mono") return '"MycenaMono"';
        if (clean.toLowerCase() === "liberation sans") return '"LiberationSans"';
        if (clean.toLowerCase() === "liberation mono") return '"LiberationMono"';
        return `"${clean}"`;
      });
    mapped.push(fallback);
    cssFamily = mapped.join(", ");
  }
  return `${cssStyle}${cssWeight} ${px}px ${cssFamily}`;
}

/**
 * Load all 4 static DejaVu TTF faces (plus any optional extended faces available) via FontFace,
 * register them on document.fonts, and await document.fonts.ready BEFORE any canvas draw.
 */
export async function loadStaticFonts(fontBaseUrl) {
  const base = fontBaseUrl.replace(/\/+$/, "");
  const faces = [];
  for (const spec of STATIC_FONT_FACES) {
    const url = `${base}/${spec.file}`;
    const face = new FontFace(spec.family, `url("${url}") format("truetype")`, {
      weight: spec.weight,
      style: spec.style,
    });
    const loaded = await face.load();
    document.fonts.add(loaded);
    faces.push({
      family: loaded.family,
      weight: loaded.weight,
      style: loaded.style,
      status: loaded.status,
      file: spec.file,
    });
  }
  for (const spec of OPTIONAL_FONT_FACES) {
    try {
      const url = `${base}/${spec.file}`;
      const face = new FontFace(spec.family, `url("${url}") format("truetype")`, {
        weight: spec.weight,
        style: spec.style,
      });
      const loaded = await face.load();
      document.fonts.add(loaded);
      faces.push({
        family: loaded.family,
        weight: loaded.weight,
        style: loaded.style,
        status: loaded.status,
        file: spec.file,
      });
    } catch {
      // Optional face absent at fontBaseUrl; fallback matches CSS rules.
    }
  }
  await document.fonts.ready;
  const loadedCount = faces.filter((f) => f.status === "loaded").length;
  return {
    loadedCount,
    allLoaded: faces.slice(0, STATIC_FONT_FACES.length).every((f) => f.status === "loaded"),
    faces,
  };
}

function drawRoundRectPath(ctx, x, y, w, h, radii) {
  if (typeof ctx.roundRect === "function") {
    ctx.beginPath();
    ctx.roundRect(x, y, w, h, radii);
    return;
  }
  const [tl, tr, br, bl] = radii;
  ctx.beginPath();
  ctx.moveTo(x + tl, y);
  ctx.lineTo(x + w - tr, y);
  if (tr > 0) ctx.arcTo(x + w, y, x + w, y + tr, tr);
  ctx.lineTo(x + w, y + h - br);
  if (br > 0) ctx.arcTo(x + w, y + h, x + w - br, y + h, br);
  ctx.lineTo(x + bl, y + h);
  if (bl > 0) ctx.arcTo(x, y + h, x, y + h - bl, bl);
  ctx.lineTo(x, y + tl);
  if (tl > 0) ctx.arcTo(x, y, x + tl, y, tl);
  ctx.closePath();
}

/**
 * Draw an arbitrary shape-based icon (`DrawCmd::Icon`) normalized in a 24x24 viewBox.
 * Supports fill, stroke, even-odd fill rule, per-path opacity, stroke_width, size, and rotate_deg.
 */
export function drawIcon(ctx, cmd) {
  const { x, y, size, shape, stroke_width, rotate_deg, color } = cmd;
  if (!Number.isFinite(size) || size <= 0 || !color || color.a <= 0) return false;
  if (!shape || !Array.isArray(shape.paths)) return false;

  const s = size / 24;
  const sw = Number.isFinite(stroke_width) && stroke_width > 0
    ? stroke_width
    : Number.isFinite(shape.stroke_width) && shape.stroke_width > 0
      ? shape.stroke_width
      : 1.5;

  ctx.save();
  ctx.translate(x + size * 0.5, y + size * 0.5);
  if (Number.isFinite(rotate_deg) && rotate_deg !== 0) {
    ctx.rotate((rotate_deg * Math.PI) / 180);
  }
  ctx.translate(-size * 0.5, -size * 0.5);
  ctx.scale(s, s);
  ctx.lineWidth = sw;
  ctx.lineCap = "round";
  ctx.lineJoin = "round";

  for (const p of shape.paths) {
    if (!p || typeof p.d !== "string" || p.d.length === 0) continue;
    const op = Number.isFinite(p.opacity) ? Math.max(0, Math.min(1, p.opacity)) : 1;
    if (op <= 0) continue;
    const col = { r: color.r, g: color.g, b: color.b, a: Math.round(color.a * op) };
    const cssCol = rgba(col);
    const boundedD = truncateSvgPath(p.d);
    if (boundedD.length === 0) continue;
    const path2d = new Path2D(boundedD);
    if (p.fill) {
      ctx.fillStyle = cssCol;
      ctx.fill(path2d, p.even_odd ? "evenodd" : "nonzero");
    }
    if (p.stroke) {
      ctx.strokeStyle = cssCol;
      ctx.stroke(path2d);
    }
  }

  ctx.restore();
  return true;
}

/** Blink-matched dashed/dotted stroke pattern for a single border segment. */
export function borderDashPattern(style, width, sideLen) {
  const w = Math.max(0.5, Number.isFinite(width) ? width : 1);
  if (style === "Dashed") {
    const baseDash = w < 3 ? 3 * w : 2 * w;
    const baseGap = w < 3 ? 2 * w : w;
    const period = baseDash + baseGap;
    if (sideLen > period) {
      const count = Math.max(1, Math.round((sideLen - baseDash) / period));
      const gap = Math.max(w * 0.5, (sideLen - (count + 1) * baseDash) / count);
      return [baseDash, gap];
    }
    return [baseDash, baseGap];
  }
  if (style === "Dotted") {
    return [w, w];
  }
  return [];
}

/** Compute CSS Images 3 §6.1 linear-gradient endpoints for box `(x, y, w, h)` and `angleDeg`. */
export function cssLinearGradientPoints(x, y, w, h, angleDeg) {
  const rad = (angleDeg * Math.PI) / 180;
  const dx = Math.sin(rad);
  const dy = -Math.cos(rad);
  const len = Math.abs(w * dx) + Math.abs(h * dy);
  const cx = x + w * 0.5;
  const cy = y + h * 0.5;
  const half = len * 0.5;
  return [cx - dx * half, cy - dy * half, cx + dx * half, cy + dy * half];
}

function drawStyledSegment(ctx, x1, y1, x2, y2, border) {
  const bw = Number.isFinite(border?.width) ? border.width : 0;
  if (bw <= 0 || !border?.color || border.color.a <= 0) return;
  const len = Math.hypot(x2 - x1, y2 - y1);
  if (len <= 0) return;
  ctx.save();
  ctx.strokeStyle = rgba(border.color);
  ctx.lineWidth = bw;
  ctx.lineCap = "butt";
  const dash = borderDashPattern(border.style || "Solid", bw, len);
  if (dash.length > 0 && typeof ctx.setLineDash === "function") {
    ctx.setLineDash(dash);
  }
  ctx.beginPath();
  ctx.moveTo(x1, y1);
  ctx.lineTo(x2, y2);
  ctx.stroke();
  ctx.restore();
}

function drawImageCmd(ctx, cmd, images) {
  const { x, y, w, h, image_id, fit, radius } = cmd;
  if (w <= 0 || h <= 0 || !images) return false;
  const img = images instanceof Map ? images.get(image_id) : images[image_id];
  if (!img) return false;
  const iw = img.naturalWidth || img.width || 0;
  const ih = img.naturalHeight || img.height || 0;
  if (iw <= 0 || ih <= 0) return false;

  ctx.save();
  drawRoundRectPath(ctx, x, y, w, h, clampRadii(w, h, radius));
  ctx.clip();

  let dx = x, dy = y, dw = w, dh = h;
  if (fit === "Contain" || fit === "ScaleDown") {
    let s = Math.min(w / iw, h / ih);
    if (fit === "ScaleDown") s = Math.min(1, s);
    dw = iw * s;
    dh = ih * s;
    dx = x + (w - dw) * 0.5;
    dy = y + (h - dh) * 0.5;
    ctx.drawImage(img, dx, dy, dw, dh);
  } else if (fit === "Cover") {
    const s = Math.max(w / iw, h / ih);
    const sw = w / s;
    const sh = h / s;
    const sx = (iw - sw) * 0.5;
    const sy = (ih - sh) * 0.5;
    ctx.drawImage(img, sx, sy, sw, sh, x, y, w, h);
  } else {
    ctx.drawImage(img, dx, dy, dw, dh);
  }
  ctx.restore();
  return true;
}

function applyEdgeFadeToCanvas(dstCtx, offCanvas, cmd, scale) {
  const { x, y, w, h, fade } = cmd;
  if (!fade || w <= 0 || h <= 0) return;
  const offCtx = offCanvas.getContext("2d");
  const pw = offCanvas.width;
  const ph = offCanvas.height;
  const x0 = Math.max(0, Math.floor(x * scale));
  const y0 = Math.max(0, Math.floor(y * scale));
  const x1 = Math.min(pw, Math.ceil((x + w) * scale));
  const y1 = Math.min(ph, Math.ceil((y + h) * scale));
  if (x0 >= x1 || y0 >= y1) return;

  const topPx = Math.max(0, (fade.top || 0) * scale);
  const rightPx = Math.max(0, (fade.right || 0) * scale);
  const botPx = Math.max(0, (fade.bottom || 0) * scale);
  const leftPx = Math.max(0, (fade.left || 0) * scale);
  const solid = Math.max(0, Math.min(0.99, fade.solid_fraction || 0));

  const ramp = (dist, len) => {
    if (len <= 0 || dist >= len) return 1;
    const sEnd = len * solid;
    if (dist <= sEnd) return 0;
    return Math.max(0, Math.min(1, (dist - sEnd) / Math.max(1e-4, len - sEnd)));
  };

  const imgData = offCtx.getImageData(x0, y0, x1 - x0, y1 - y0);
  const d = imgData.data;
  const rw = x1 - x0;
  for (let row = 0; row < y1 - y0; row++) {
    const py = y0 + row;
    const fy = py + 0.5 - y * scale;
    const fyb = (y + h) * scale - (py + 0.5);
    const ay = ramp(fy, topPx) * ramp(fyb, botPx);
    for (let col = 0; col < rw; col++) {
      const px = x0 + col;
      const fx = px + 0.5 - x * scale;
      const fxr = (x + w) * scale - (px + 0.5);
      const a = ay * ramp(fx, leftPx) * ramp(fxr, rightPx);
      if (a >= 0.999) continue;
      const idx = (row * rw + col) * 4 + 3;
      d[idx] = Math.round(d[idx] * a);
    }
  }
  offCtx.putImageData(imgData, x0, y0);
  dstCtx.save();
  dstCtx.setTransform(1, 0, 0, 1, 0, 0);
  dstCtx.drawImage(offCanvas, 0, 0);
  dstCtx.restore();
}

function drawBoxShadowCmd(ctx, cmd, scale) {
  const { x, y, w, h, radius, shadow } = cmd;
  if (!shadow || !shadow.color || shadow.color.a <= 0 || w <= 0 || h <= 0) return;
  const ox = Number.isFinite(shadow.offset_x) ? shadow.offset_x : 0;
  const oy = Number.isFinite(shadow.offset_y) ? shadow.offset_y : 0;
  const blur = Math.max(0, Number.isFinite(shadow.blur) ? shadow.blur : 0);
  const spread = Number.isFinite(shadow.spread) ? shadow.spread : 0;

  const sx = x + ox - spread;
  const sy = y + oy - spread;
  const sw = w + spread * 2;
  const sh = h + spread * 2;
  if (sw <= 0 || sh <= 0) return;

  const sRad = radius
    ? {
        tl: Math.max(0, (radius.tl || 0) + spread),
        tr: Math.max(0, (radius.tr || 0) + spread),
        br: Math.max(0, (radius.br || 0) + spread),
        bl: Math.max(0, (radius.bl || 0) + spread),
      }
    : null;

  // Clip out the interior of the element's border box so non-inset shadow never paints inside.
  ctx.save();
  ctx.beginPath();
  const pad = Math.ceil(blur * 2 + Math.abs(ox) + Math.abs(oy) + Math.abs(spread) + 4);
  ctx.rect(
    Math.min(x, sx) - pad,
    Math.min(y, sy) - pad,
    Math.max(w, sw) + pad * 2,
    Math.max(h, sh) + pad * 2,
  );
  const [itl, itr, ibr, ibl] = clampRadii(w, h, radius);
  if (typeof ctx.roundRect === "function") {
    ctx.roundRect(x, y, w, h, [itl, itr, ibr, ibl]);
  } else {
    ctx.rect(x, y, w, h);
  }
  ctx.clip("evenodd");

  // Canvas 2D shadowBlur uses CSS sigma = blur * 0.5 in Chromium/Firefox.
  ctx.shadowColor = rgba(shadow.color);
  ctx.shadowBlur = blur * scale;
  const offFar = 20000;
  ctx.shadowOffsetX = (ox + offFar) * scale;
  ctx.shadowOffsetY = oy * scale;
  ctx.fillStyle = "rgba(0,0,0,1)";
  drawRoundRectPath(ctx, x - spread - offFar, y - spread, sw, sh, clampRadii(sw, sh, sRad));
  ctx.fill();
  ctx.restore();
}

const GRAPHEME_SEGMENTER =
  typeof Intl !== "undefined" && typeof Intl.Segmenter === "function"
    ? new Intl.Segmenter(undefined, { granularity: "grapheme" })
    : null;

function splitGraphemes(text) {
  if (!GRAPHEME_SEGMENTER) return Array.from(text);
  const out = [];
  for (const part of GRAPHEME_SEGMENTER.segment(text)) {
    out.push(part.segment);
  }
  return out;
}

const MIN_SCALE_FACTOR = 0.25;
const MAX_SCALE_FACTOR = 8.0;

function drawTextCmd(ctx, cmd) {
  const {
    x,
    baseline_y,
    size,
    weight,
    italic = false,
    synthesize_italic = false,
    family,
    font_stack = null,
    letter_spacing = 0,
    tabular_nums = false,
    underline = false,
    strikethrough = false,
    color,
    gradient = null,
    text,
  } = cmd;
  const hasGradient =
    gradient && Array.isArray(gradient.stops) && gradient.stops.length > 0;
  if (!text || (!hasGradient && (!color || color.a <= 0)) || size <= 0) return;

  ctx.save();
  if ("fontKerning" in ctx) ctx.fontKerning = "normal";
  ctx.textBaseline = "alphabetic";
  ctx.textAlign = "left";
  ctx.font = cssFont(size, weight, family, italic && !synthesize_italic, font_stack);
  if (hasGradient) {
    const x0 = Number(gradient.x0);
    const x1 = Number(gradient.x1);
    if (Number.isFinite(x0) && Number.isFinite(x1) && x1 > x0) {
      const grad = ctx.createLinearGradient(x0, 0, x1, 0);
      for (const st of gradient.stops) {
        const off = Number.isFinite(st.offset) ? Math.min(1, Math.max(0, st.offset)) : 0;
        grad.addColorStop(off, rgba(st.color));
      }
      ctx.fillStyle = grad;
    } else {
      ctx.fillStyle = rgba(gradient.stops[0].color);
    }
  } else {
    ctx.fillStyle = rgba(color);
  }

  if (synthesize_italic) {
    ctx.translate(x, baseline_y);
    ctx.transform(1, 0, -SYNTHETIC_OBLIQUE_SKEW, 1, 0, 0);
    ctx.translate(-x, -baseline_y);
  }

  let totalW = 0;
  if (letter_spacing !== 0 || tabular_nums) {
    let digitAdvance = 0;
    if (tabular_nums) {
      for (let d = 0; d <= 9; d++) {
        digitAdvance = Math.max(digitAdvance, ctx.measureText(String(d)).width);
      }
    }
    let penX = x;
    const chars = splitGraphemes(text);
    for (let ci = 0; ci < chars.length; ci++) {
      const ch = chars[ci];
      const cw = ctx.measureText(ch).width;
      const isDigit = tabular_nums && ch.length === 1 && ch >= "0" && ch <= "9";
      if (ci > 0) {
        const prev = chars[ci - 1];
        const prevIsDigit = tabular_nums && prev.length === 1 && prev >= "0" && prev <= "9";
        if (!isDigit && !prevIsDigit) {
          const prevW = ctx.measureText(prev).width;
          const pairKern = ctx.measureText(prev + ch).width - prevW - cw;
          if (Number.isFinite(pairKern)) penX += pairKern;
        }
      }
      const adv = isDigit ? digitAdvance : cw;
      const gx = isDigit ? penX + (digitAdvance - cw) * 0.5 : penX;
      ctx.fillText(ch, gx, baseline_y);
      penX += adv + letter_spacing;
    }
    totalW = penX - x;
  } else {
    ctx.fillText(text, x, baseline_y);
    totalW = ctx.measureText(text).width;
  }

  if (totalW > 0 && (underline || strikethrough)) {
    const thick = Math.max(1, size * 0.065);
    if (underline) {
      const uy = baseline_y + Math.max(1, size * 0.08);
      ctx.fillRect(x, uy, totalW, thick);
    }
    if (strikethrough) {
      const sy = baseline_y - size * 0.28;
      ctx.fillRect(x, sy, totalW, thick);
    }
  }
  ctx.restore();
}

/**
 * Render a funga-mycena DisplayList onto a CanvasRenderingContext2D.
 * Matches crates/funga-mycena/src/proto.rs serde JSON serialization verbatim.
 * Optional `opts.images` is a Map or object mapping `image_id -> CanvasImageSource`.
 */
export function renderDisplayList(rootCtx, displayList, opts = {}) {
  const images = opts?.images || null;
  const width = Number(displayList?.width) || 0;
  const height = Number(displayList?.height) || 0;
  const rawScale = Number.isFinite(displayList?.scale_factor) && displayList.scale_factor > 0
    ? displayList.scale_factor
    : 1;
  const scale = Math.min(MAX_SCALE_FACTOR, Math.max(MIN_SCALE_FACTOR, rawScale));

  const physW = Math.max(1, Math.round(width * scale));
  const physH = Math.max(1, Math.round(height * scale));
  rootCtx.canvas.width = physW;
  rootCtx.canvas.height = physH;
  if (rootCtx.canvas.style) {
    rootCtx.canvas.style.width = `${width}px`;
    rootCtx.canvas.style.height = `${height}px`;
  }

  rootCtx.setTransform(scale, 0, 0, scale, 0, 0);
  rootCtx.clearRect(0, 0, width, height);

  if (displayList?.bg && displayList.bg.a > 0) {
    rootCtx.fillStyle = rgba(displayList.bg);
    rootCtx.fillRect(0, 0, width, height);
  }

  let clipDepth = 0;
  const fadeStack = [];
  const opacityStack = [];
  let ctx = rootCtx;
  let cmdsRendered = 0;
  let imagesDrawn = 0;
  const missingImages = [];
  const clipWarnings = [];
  const unknownCmds = [];
  const cmds = Array.isArray(displayList?.cmds) ? displayList.cmds : [];

  for (let i = 0; i < cmds.length; i++) {
    const cmd = cmds[i];
    if (cmd === "PopClip") {
      if (clipDepth > 0) {
        ctx.restore();
        clipDepth--;
      } else {
        clipWarnings.push(`PopClip underflow at cmd ${i}`);
      }
      cmdsRendered++;
      continue;
    }
    if (cmd === "PopEdgeFade") {
      if (fadeStack.length > 0) {
        const frame = fadeStack.pop();
        ctx = frame.parentCtx;
        applyEdgeFadeToCanvas(ctx, frame.offCanvas, frame.cmd, scale);
      }
      cmdsRendered++;
      continue;
    }
    if (cmd === "PopOpacity") {
      if (opacityStack.length > 0) {
        const frame = opacityStack.pop();
        ctx = frame.parentCtx;
        if (frame.alpha > 0) {
          ctx.save();
          ctx.setTransform(1, 0, 0, 1, 0, 0);
          ctx.globalAlpha = frame.alpha;
          ctx.drawImage(frame.offCanvas, 0, 0);
          ctx.restore();
        }
      }
      cmdsRendered++;
      continue;
    }

    if (!cmd || typeof cmd !== "object") {
      unknownCmds.push({ index: i, cmd });
      continue;
    }

    if ("Rect" in cmd) {
      const { x, y, w, h, fill } = cmd.Rect;
      if (w > 0 && h > 0 && fill && fill.a > 0) {
        ctx.fillStyle = rgba(fill);
        ctx.fillRect(x, y, w, h);
      }
      cmdsRendered++;
    } else if ("RoundedRect" in cmd) {
      const { x, y, w, h, radius, fill, border_width, border_color } = cmd.RoundedRect;
      if (w > 0 && h > 0) {
        const hasFill = fill && fill.a > 0;
        const bw = Number.isFinite(border_width) && border_width > 0 ? border_width : 0;
        const hasBorder = bw > 0 && border_color && border_color.a > 0;
        if (hasFill) {
          drawRoundRectPath(ctx, x, y, w, h, clampRadii(w, h, radius));
          ctx.fillStyle = rgba(fill);
          ctx.fill();
        }
        if (hasBorder) {
          const inset = bw * 0.5;
          const iw = Math.max(0, w - bw);
          const ih = Math.max(0, h - bw);
          if (iw > 0 && ih > 0) {
            const innerRadius = radius
              ? {
                  tl: Math.max(0, (radius.tl || 0) - inset),
                  tr: Math.max(0, (radius.tr || 0) - inset),
                  br: Math.max(0, (radius.br || 0) - inset),
                  bl: Math.max(0, (radius.bl || 0) - inset),
                }
              : null;
            drawRoundRectPath(ctx, x + inset, y + inset, iw, ih, clampRadii(iw, ih, innerRadius));
            ctx.strokeStyle = rgba(border_color);
            ctx.lineWidth = bw;
            ctx.stroke();
          }
        }
      }
      cmdsRendered++;
    } else if ("Line" in cmd) {
      const { x1, y1, x2, y2, width: lw, color } = cmd.Line;
      if (lw > 0 && color && color.a > 0) {
        ctx.save();
        ctx.strokeStyle = rgba(color);
        ctx.lineWidth = lw;
        ctx.lineCap = "butt";
        ctx.beginPath();
        ctx.moveTo(x1, y1);
        ctx.lineTo(x2, y2);
        ctx.stroke();
        ctx.restore();
      }
      cmdsRendered++;
    } else if ("StyledLine" in cmd) {
      const { x1, y1, x2, y2, width: lw, color, style } = cmd.StyledLine;
      drawStyledSegment(ctx, x1, y1, x2, y2, { width: lw, color, style });
      cmdsRendered++;
    } else if ("Circle" in cmd) {
      const { cx, cy, r, fill, border_width, border_color } = cmd.Circle;
      if (r > 0) {
        const hasFill = fill && fill.a > 0;
        const bw = Number.isFinite(border_width) && border_width > 0 ? border_width : 0;
        const hasBorder = bw > 0 && border_color && border_color.a > 0;
        ctx.beginPath();
        ctx.arc(cx, cy, r, 0, Math.PI * 2);
        if (hasFill) {
          ctx.fillStyle = rgba(fill);
          ctx.fill();
        }
        if (hasBorder) {
          ctx.strokeStyle = rgba(border_color);
          ctx.lineWidth = bw;
          ctx.stroke();
        }
      }
      cmdsRendered++;
    } else if ("PushClip" in cmd) {
      const { x, y, w, h } = cmd.PushClip;
      ctx.save();
      ctx.beginPath();
      ctx.rect(x, y, Math.max(0, w), Math.max(0, h));
      ctx.clip();
      clipDepth++;
      cmdsRendered++;
    } else if ("Text" in cmd) {
      drawTextCmd(ctx, cmd.Text);
      cmdsRendered++;
    } else if ("Icon" in cmd) {
      if (!drawIcon(ctx, cmd.Icon)) {
        unknownCmds.push({ index: i, cmd });
      }
      cmdsRendered++;
    } else if ("Image" in cmd) {
      if (drawImageCmd(ctx, cmd.Image, images)) {
        imagesDrawn++;
      } else {
        missingImages.push(cmd.Image.image_id);
      }
      cmdsRendered++;
    } else if ("BorderSides" in cmd) {
      const { x, y, w, h, radius, top, right, bottom, left } = cmd.BorderSides;
      if (w > 0 && h > 0) {
        const [tl, tr, br, bl] = clampRadii(w, h, radius);
        if (top && top.width > 0) {
          drawStyledSegment(ctx, x + tl, y + top.width * 0.5, x + w - tr, y + top.width * 0.5, top);
        }
        if (bottom && bottom.width > 0) {
          drawStyledSegment(ctx, x + bl, y + h - bottom.width * 0.5, x + w - br, y + h - bottom.width * 0.5, bottom);
        }
        if (left && left.width > 0) {
          drawStyledSegment(ctx, x + left.width * 0.5, y + tl, x + left.width * 0.5, y + h - bl, left);
        }
        if (right && right.width > 0) {
          drawStyledSegment(ctx, x + w - right.width * 0.5, y + tr, x + w - right.width * 0.5, y + h - br, right);
        }
      }
      cmdsRendered++;
    } else if ("Outline" in cmd) {
      const { x, y, w, h, radius, outline } = cmd.Outline;
      if (w > 0 && h > 0 && outline && outline.width > 0 && outline.color && outline.color.a > 0) {
        const ow = outline.width;
        const off = Number.isFinite(outline.offset) ? outline.offset : 0;
        const expand = off + ow * 0.5;
        const ox = x - expand;
        const oy = y - expand;
        const owBox = w + expand * 2;
        const ohBox = h + expand * 2;
        if (owBox > 0 && ohBox > 0) {
          const outRad = radius
            ? {
                tl: Math.max(0, (radius.tl || 0) + expand),
                tr: Math.max(0, (radius.tr || 0) + expand),
                br: Math.max(0, (radius.br || 0) + expand),
                bl: Math.max(0, (radius.bl || 0) + expand),
              }
            : null;
          ctx.save();
          drawRoundRectPath(ctx, ox, oy, owBox, ohBox, clampRadii(owBox, ohBox, outRad));
          ctx.strokeStyle = rgba(outline.color);
          ctx.lineWidth = ow;
          const dash = borderDashPattern(outline.style || "Solid", ow, 2 * (owBox + ohBox));
          if (dash.length > 0 && typeof ctx.setLineDash === "function") {
            ctx.setLineDash(dash);
          }
          ctx.stroke();
          ctx.restore();
        }
      }
      cmdsRendered++;
    } else if ("BoxShadow" in cmd) {
      drawBoxShadowCmd(ctx, cmd.BoxShadow, scale);
      cmdsRendered++;
    } else if ("LinearGradient" in cmd) {
      const { x, y, w, h, radius, gradient } = cmd.LinearGradient;
      if (w > 0 && h > 0 && gradient && Array.isArray(gradient.stops) && gradient.stops.length > 0) {
        const [x0, y0, x1, y1] = cssLinearGradientPoints(x, y, w, h, gradient.angle_deg || 0);
        const grad = ctx.createLinearGradient(x0, y0, x1, y1);
        let prevOff = 0;
        for (const st of gradient.stops) {
          const raw = Number.isFinite(st.offset) ? st.offset : 0;
          const off = Math.max(prevOff, Math.max(0, Math.min(1, raw)));
          prevOff = off;
          grad.addColorStop(off, rgba(st.color));
        }
        drawRoundRectPath(ctx, x, y, w, h, clampRadii(w, h, radius));
        ctx.fillStyle = grad;
        ctx.fill();
      }
      cmdsRendered++;
    } else if ("PushEdgeFade" in cmd) {
      const offCanvas = document.createElement("canvas");
      offCanvas.width = physW;
      offCanvas.height = physH;
      const offCtx = offCanvas.getContext("2d");
      offCtx.setTransform(scale, 0, 0, scale, 0, 0);
      fadeStack.push({ parentCtx: ctx, offCanvas, cmd: cmd.PushEdgeFade });
      ctx = offCtx;
      cmdsRendered++;
    } else if ("PushOpacity" in cmd) {
      const rawA = cmd.PushOpacity?.alpha;
      const alpha = Number.isFinite(rawA) ? Math.max(0, Math.min(1, rawA)) : 1;
      const offCanvas = document.createElement("canvas");
      offCanvas.width = physW;
      offCanvas.height = physH;
      const offCtx = offCanvas.getContext("2d");
      offCtx.setTransform(scale, 0, 0, scale, 0, 0);
      opacityStack.push({ parentCtx: ctx, offCanvas, alpha });
      ctx = offCtx;
      cmdsRendered++;
    } else {
      unknownCmds.push({ index: i, cmd });
    }
  }

  while (opacityStack.length > 0) {
    const frame = opacityStack.pop();
    ctx = frame.parentCtx;
    if (frame.alpha > 0) {
      ctx.save();
      ctx.setTransform(1, 0, 0, 1, 0, 0);
      ctx.globalAlpha = frame.alpha;
      ctx.drawImage(frame.offCanvas, 0, 0);
      ctx.restore();
    }
  }
  while (fadeStack.length > 0) {
    const frame = fadeStack.pop();
    ctx = frame.parentCtx;
    applyEdgeFadeToCanvas(ctx, frame.offCanvas, frame.cmd, scale);
  }
  while (clipDepth > 0) {
    ctx.restore();
    clipWarnings.push("unclosed PushClip restored at end of DisplayList");
    clipDepth--;
  }

  return { width, height, scale, physW, physH, cmdsRendered, imagesDrawn, missingImages, clipWarnings, unknownCmds };
}
