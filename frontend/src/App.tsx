import {
  memo, useCallback, useEffect, useId, useMemo, useRef, useState,
  useSyncExternalStore, type ReactNode,
} from "react";
import {
  Activity, AlertTriangle, ArrowUp, Bell, CheckCircle2, CloudRain, Database,
  Diamond, Gauge, Globe2, Info, LayoutGrid, List, ListOrdered, MapPin, Minus,
  Moon, Pause, Play, Plus, RefreshCw, RotateCcw, Search, Sun, Timer,
  TrendingUp, Waves, X, XCircle,
} from "lucide-react";
import {
  Area, Bar, CartesianGrid, ComposedChart, Legend, Line, ReferenceLine,
  ResponsiveContainer, Tooltip, XAxis, YAxis,
} from "recharts";
import world from "./world.json";

/* ================================================================== */
/* Types & small helpers                                               */
/* ================================================================== */
type Station = Record<string, any>;
type View = "map" | "gauges" | "alerts" | "pipeline";
type SortKey = "danger" | "rise" | "rain" | "name";
type ToastKind = "success" | "info" | "warning" | "error";
type Toast = { id: number; kind: ToastKind; title: string; message: string };

const STATUS: Record<string, { label: string; color: string; badge: string; rank: number }> = {
  extreme: { label: "Extreme", color: "#dc2626", badge: "bg-red-700 text-white", rank: 0 },
  above_typical: { label: "Above reference high", color: "#ea580c", badge: "bg-orange-600 text-white", rank: 1 },
  rising_fast: { label: "Rising fast", color: "#d97706", badge: "bg-amber-400 text-amber-950", rank: 2 },
  normal: { label: "Normal", color: "#059669", badge: "bg-emerald-700 text-white", rank: 3 },
  no_data: { label: "No data", color: "#94a3b8", badge: "bg-slate-500 text-white", rank: 4 },
};
const statusOf = (s: Station) => STATUS[s?.status] || STATUS.no_data;
const CONTINENTS = ["All", "Europe", "Asia", "Africa", "North America", "South America", "Oceania"];
const ALERTING = new Set(["extreme", "above_typical", "rising_fast"]);
const REDUCED_MOTION = () =>
  typeof window !== "undefined" &&
  window.matchMedia?.("(prefers-reduced-motion: reduce)").matches;

/* value_kind: "level" = water level in metres.
   "discharge" = river discharge in m³/s. It is MODELLED only when the
   source is "omf" (GloFAS via Open-Meteo); other discharge feeds are
   measured and must not carry the modelled badge. */
const isDischarge = (s: Station) => s?.value_kind === "discharge";
const isModelled = (s: Station) => isDischarge(s) && s?.source === "omf";
const primaryUnit = (s: Station) => (isDischarge(s) ? "m³/s" : "m");
const primaryLabel = (s: Station) => (isDischarge(s) ? "Discharge" : "Level");
const riseUnit = (s: Station) => (isDischarge(s) ? "(m³/s)/h" : "m/h");

function fmt(v: any, digits = 2): string {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  return Number(v).toFixed(digits);
}
/** Primary value with sensible precision for both metres and big discharges. */
function fmtPrimary(v: any, s: Station): string {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  const n = Number(v);
  if (!isDischarge(s)) return n.toFixed(2);
  if (Math.abs(n) >= 1000) return Math.round(n).toLocaleString();
  if (Math.abs(n) >= 100) return n.toFixed(0);
  if (Math.abs(n) >= 10) return n.toFixed(1);
  return n.toFixed(2);
}
/** Signed 24h change, e.g. +0.42 m / -1,240 m³/s. */
function fmtSignedPrimary(v: any, s: Station): string {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  const n = Number(v);
  return `${n > 0 ? "+" : ""}${fmtPrimary(n, s)}`;
}
/** Short published-reference context for a gauge, never invented. */
function referenceText(s: Station): string {
  if (s.warning_m != null) return `Warning ${fmtPrimary(s.warning_m, s)} ${primaryUnit(s)}`;
  if (s.danger_m != null) return `Danger ${fmtPrimary(s.danger_m, s)} ${primaryUnit(s)}`;
  if (s.typical_high_m != null) {
    const pct = s.pct_of_typical_high != null
      ? ` · ${Math.round(Number(s.pct_of_typical_high))}% of it` : "";
    return `Ref high ${fmtPrimary(s.typical_high_m, s)} ${primaryUnit(s)}${pct}`;
  }
  return isModelled(s) ? "Modelled estimate" : "No published reference";
}
function ago(v: any, now: number): string {
  if (!v) return "never";
  const t = new Date(v).getTime();
  if (Number.isNaN(t)) return "—";
  const s = Math.max(0, Math.floor((now - t) / 1000));
  if (t > now) return "today"; // daily modelled values are dated midday UTC
  if (s < 60) return `${s}s ago`;
  if (s < 3600) return `${Math.floor(s / 60)} min ago`;
  if (s < 86400) return `${Math.floor(s / 3600)} h ago`;
  return `${Math.floor(s / 86400)} d ago`;
}
function intervalLabel(seconds: number): string {
  if (!seconds) return "3 minutes";
  return seconds < 60 ? `${seconds} seconds` : `${Math.round(seconds / 60)} minutes`;
}
function countdownText(v: any, now: number): string {
  if (!v) return "—";
  const s = Math.floor((new Date(v).getTime() - now) / 1000);
  if (Number.isNaN(s)) return "—";
  if (s <= 0) return "due now";
  if (s < 60) return `in ${s}s`;
  if (s < 3600) return `in ${Math.floor(s / 60)}m ${s % 60}s`;
  return `in ${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m`;
}
/** Never show raw technical error text to the user. The backend already
    sends plain-words messages; this is a defensive filter on top. */
function plainMessage(msg: any, fallback: string): string {
  if (typeof msg !== "string") return fallback;
  const m = msg.trim();
  if (!m || m.length > 240) return fallback;
  if (/traceback|exception|stack trace|errno|econn|fetch failed|undefined|\bnull\b|https?:\/\/|[{}]|at Object\./i.test(m))
    return fallback;
  return m;
}
async function fetchJson(url: string, init?: RequestInit): Promise<any> {
  const r = await fetch(url, init);
  const body = await r.json().catch(() => null);
  if (!r.ok) {
    const err: any = new Error("request failed");
    err.body = body;
    throw err;
  }
  return body;
}
const asArray = (v: any, key: string): any[] =>
  Array.isArray(v) ? v : Array.isArray(v?.[key]) ? v[key] : [];

/* Shared 30-second clock for "x min ago" labels — one timer for the
   whole app, so polling/countdowns never re-render the full tree. */
let minuteNow = Date.now();
const minuteListeners = new Set<() => void>();
let minuteTimer: number | undefined;
function useMinuteNow(): number {
  return useSyncExternalStore(
    (cb) => {
      minuteListeners.add(cb);
      if (minuteTimer === undefined) {
        minuteTimer = window.setInterval(() => {
          minuteNow = Date.now();
          minuteListeners.forEach((l) => l());
        }, 30000);
      }
      return () => { minuteListeners.delete(cb); };
    },
    () => minuteNow,
  );
}
function Ago({ ts }: { ts: any }) {
  const now = useMinuteNow();
  return <>{ago(ts, now)}</>;
}
/** Live 1-second countdown, isolated so only this text re-renders. */
function Countdown({ to, paused }: { to: any; paused?: boolean }) {
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    if (paused) return;
    const t = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(t);
  }, [paused]);
  return <>{paused ? "—" : countdownText(to, now)}</>;
}
/** Count-up only when the value genuinely changes (first load / new data),
    isolated in its own component so the app tree does not re-render. */
function CountUp({ value }: { value: number }) {
  const [shown, setShown] = useState(0);
  const prev = useRef(0);
  useEffect(() => {
    const from = prev.current;
    prev.current = value;
    if (from === value || REDUCED_MOTION()) { setShown(value); return; }
    const start = performance.now();
    const ms = 700;
    let raf = 0;
    const tick = (t: number) => {
      const p = Math.min(1, (t - start) / ms);
      const eased = 1 - Math.pow(1 - p, 3);
      setShown(Math.round(from + (value - from) * eased));
      if (p < 1) raf = requestAnimationFrame(tick);
    };
    raf = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(raf);
  }, [value]);
  return <>{shown.toLocaleString()}</>;
}

function StatusBadge({ station, className = "" }: { station: Station; className?: string }) {
  const st = statusOf(station);
  return <span className={`badge justify-center ${st.badge} ${className}`}>{st.label}</span>;
}
/** Original agency-language name, shown only as a small secondary
    label under the understandable English primary name. */
function OriginalName({ station, className = "" }: { station: Station; className?: string }) {
  const orig = String(station?.name_original || "").trim();
  if (!orig || orig === station?.name) return null;
  return <span className={`muted block truncate text-[11px] ${className}`}>{orig}</span>;
}
const foldText = (v: any) =>
  String(v || "").normalize("NFKD").replace(/[\u0300-\u036f]/g, "").toLowerCase();
function KindBadges({ station }: { station: Station }) {
  if (!isDischarge(station)) return null;
  return isModelled(station) ? (
    <span className="badge badge-modelled" title="Modelled river discharge (GloFAS via Open-Meteo), not a direct gauge measurement">
      <Diamond size={11} /> Modelled discharge
    </span>
  ) : (
    <span className="badge badge-discharge" title="Measured river discharge">
      <Diamond size={11} /> Discharge
    </span>
  );
}

/* ================================================================== */
/* World map — true equirectangular, equal px per degree both axes.   */
/* 4 px/deg: lon -180..180 => W=1440; lat 84..-58 (142°) => H=568.   */
/* Land and markers use the identical projection, so they align at    */
/* every zoom and window size. Antarctica (no rivers/gauges) is       */
/* below the -58° cut and omitted; the caption says so plainly.       */
/* ================================================================== */
const MAP_W = 1440;
const MAP_H = 568;
const LAT_TOP = 84;
const LAT_BOTTOM = -58;
const PX_PER_DEG = 4;
function project(lon: number, lat: number): [number, number] {
  const clat = Math.max(LAT_BOTTOM, Math.min(LAT_TOP, lat));
  return [(lon + 180) * PX_PER_DEG, (LAT_TOP - clat) * PX_PER_DEG];
}
type MapView = { k: number; x: number; y: number };
const MAP_HOME: MapView = { k: 1, x: 0, y: 0 };
function clampMapView(v: MapView): MapView {
  const k = Math.max(1, Math.min(12, v.k));
  const marginX = 56, marginY = 36; // small margin, world can never be lost
  return {
    k,
    x: Math.max(MAP_W - MAP_W * k - marginX, Math.min(marginX, v.x)),
    y: Math.max(MAP_H - MAP_H * k - marginY, Math.min(marginY, v.y)),
  };
}

const WorldMap = memo(function WorldMap({ stations, selected, hoverId, onSelect, onHover }: {
  stations: Station[];
  selected: string | null;
  hoverId: string | null;
  onSelect: (id: string) => void;
  onHover: (id: string | null) => void;
}) {
  const wrapRef = useRef<HTMLDivElement>(null);
  const [view, setViewState] = useState<MapView>(MAP_HOME);
  const viewRef = useRef<MapView>(MAP_HOME);
  const [animate, setAnimate] = useState(false);
  const [dragging, setDragging] = useState(false);
  const [wrapWidth, setWrapWidth] = useState(960);
  const [tip, setTip] = useState<{ s: Station; leftPct: number; topPct: number } | null>(null);
  const pointers = useRef(new Map<number, { x: number; y: number }>());
  const dragStart = useRef<{ cx: number; cy: number; view: MapView; scale: number } | null>(null);
  const pinchStart = useRef<{ dist: number; view: MapView; midSvg: [number, number] } | null>(null);
  const movedRef = useRef(false);
  const animTimer = useRef<number | undefined>(undefined);

  const setView = useCallback((v: MapView, smooth = false) => {
    const next = clampMapView(v);
    viewRef.current = next;
    setViewState(next);
    if (smooth && !REDUCED_MOTION()) {
      setAnimate(true);
      window.clearTimeout(animTimer.current);
      animTimer.current = window.setTimeout(() => setAnimate(false), 420);
    } else {
      setAnimate(false);
    }
  }, []);

  /* Track displayed width so markers/labels keep a constant, readable
     on-screen size at every window size and zoom level. */
  useEffect(() => {
    const el = wrapRef.current;
    if (!el) return;
    const ro = new ResizeObserver(() => {
      const w = el.clientWidth;
      if (w > 0) setWrapWidth(w);
    });
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const toSvg = useCallback((clientX: number, clientY: number): [number, number] => {
    const rect = wrapRef.current?.getBoundingClientRect();
    if (!rect || rect.width === 0) return [MAP_W / 2, MAP_H / 2];
    return [
      ((clientX - rect.left) / rect.width) * MAP_W,
      ((clientY - rect.top) / rect.height) * MAP_H,
    ];
  }, []);

  const zoomAbout = useCallback((px: number, py: number, factor: number, smooth = false) => {
    const v = viewRef.current;
    const k = Math.max(1, Math.min(12, v.k * factor));
    const ratio = k / v.k;
    setView({ k, x: px - (px - v.x) * ratio, y: py - (py - v.y) * ratio }, smooth);
  }, [setView]);

  /* Wheel zoom centred on the cursor. Non-passive listener so we can
     preventDefault and the page does not scroll while zooming the map. */
  useEffect(() => {
    const el = wrapRef.current;
    if (!el) return;
    const onWheel = (e: WheelEvent) => {
      e.preventDefault();
      setTip(null);
      const [px, py] = toSvg(e.clientX, e.clientY);
      const factor = Math.exp(-e.deltaY * (e.deltaMode === 1 ? 0.05 : 0.0016));
      zoomAbout(px, py, factor);
    };
    el.addEventListener("wheel", onWheel, { passive: false });
    return () => el.removeEventListener("wheel", onWheel);
  }, [toSvg, zoomAbout]);

  /* Drag pan + pinch zoom via window listeners (no pointer capture on
     the SVG, so marker clicks still fire after a non-drag press). */
  useEffect(() => {
    const onMove = (e: PointerEvent) => {
      const pts = pointers.current;
      if (!pts.has(e.pointerId)) return;
      pts.set(e.pointerId, { x: e.clientX, y: e.clientY });
      if (pts.size === 2 && pinchStart.current) {
        const [a, b] = [...pts.values()];
        const dist = Math.hypot(a.x - b.x, a.y - b.y);
        const start = pinchStart.current;
        const k = Math.max(1, Math.min(12, start.view.k * (dist / start.dist)));
        const ratio = k / start.view.k;
        const [mx, my] = start.midSvg;
        movedRef.current = true;
        setView({ k, x: mx - (mx - start.view.x) * ratio, y: my - (my - start.view.y) * ratio });
        return;
      }
      const d = dragStart.current;
      if (!d) return;
      const dx = e.clientX - d.cx, dy = e.clientY - d.cy;
      if (Math.hypot(dx, dy) > 5) movedRef.current = true;
      if (!movedRef.current) return;
      setTip(null);
      /* Screen px -> SVG units using the real displayed scale: this is
         the conversion the old drag maths got wrong. */
      setView({ k: d.view.k, x: d.view.x + dx / d.scale, y: d.view.y + dy / d.scale });
    };
    const onUp = (e: PointerEvent) => {
      pointers.current.delete(e.pointerId);
      if (pointers.current.size < 2) pinchStart.current = null;
      if (pointers.current.size === 0) {
        dragStart.current = null;
        setDragging(false);
      } else if (pointers.current.size === 1) {
        /* One finger lifted after pinch: restart drag from the other. */
        const [p] = [...pointers.current.values()];
        const rect = wrapRef.current?.getBoundingClientRect();
        dragStart.current = {
          cx: p.x, cy: p.y, view: viewRef.current,
          scale: rect && rect.width > 0 ? rect.width / MAP_W : 1,
        };
      }
    };
    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", onUp);
    window.addEventListener("pointercancel", onUp);
    return () => {
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onUp);
      window.removeEventListener("pointercancel", onUp);
    };
  }, [setView]);

  const onPointerDown = (e: React.PointerEvent) => {
    if (e.pointerType === "mouse" && e.button !== 0) return;
    pointers.current.set(e.pointerId, { x: e.clientX, y: e.clientY });
    movedRef.current = false;
    if (pointers.current.size === 2) {
      const [a, b] = [...pointers.current.values()];
      pinchStart.current = {
        dist: Math.max(1, Math.hypot(a.x - b.x, a.y - b.y)),
        view: viewRef.current,
        midSvg: toSvg((a.x + b.x) / 2, (a.y + b.y) / 2),
      };
      dragStart.current = null;
    } else {
      const rect = wrapRef.current?.getBoundingClientRect();
      dragStart.current = {
        cx: e.clientX, cy: e.clientY, view: viewRef.current,
        scale: rect && rect.width > 0 ? rect.width / MAP_W : 1,
      };
    }
    setDragging(true);
  };

  /* Land paths, projected once. Paths break at the dateline
     (|Δlon| > 180 => move, not line) so Fiji/Russia do not streak
     across the map. Polygons entirely below -58° (Antarctica) omitted. */
  const land = useMemo(() => {
    const paths: string[] = [];
    for (const poly of (world as any).polygons as number[][][]) {
      if (!poly.length || Math.max(...poly.map((p) => p[1])) < LAT_BOTTOM) continue;
      let d = "";
      let prevLon: number | null = null;
      for (const [lon, lat] of poly) {
        const [x, y] = project(lon, lat);
        const cmd = prevLon === null || Math.abs(lon - prevLon) > 180 ? "M" : "L";
        d += `${cmd}${x.toFixed(1)},${y.toFixed(1)}`;
        prevLon = lon;
      }
      paths.push(d + "Z");
    }
    return paths;
  }, []);

  const scale = wrapWidth / MAP_W;              // screen px per SVG unit at k=1
  const unit = 1 / (view.k * scale);            // SVG units per screen px
  const markerR = (6.5 + 1.7 * Math.log2(view.k)) * unit; // readable at all zooms
  const labelFs = 11 * unit;
  const graticule = useMemo(() => {
    const v: { x: number; label: string }[] = [];
    for (let lon = -150; lon <= 150; lon += 30)
      v.push({ x: project(lon, 0)[0], label: lon === 0 ? "0°" : `${Math.abs(lon)}°${lon < 0 ? "W" : "E"}` });
    const h: { y: number; label: string; equator: boolean }[] = [];
    for (let lat = -45; lat <= 75; lat += 15)
      h.push({
        y: project(0, lat)[1], equator: lat === 0,
        label: lat === 0 ? "Equator" : `${Math.abs(lat)}°${lat < 0 ? "S" : "N"}`,
      });
    return { v, h };
  }, []);

  const showTip = (s: Station) => {
    const [x, y] = project(Number(s.lon), Number(s.lat));
    const v = viewRef.current;
    setTip({
      s,
      leftPct: ((x * v.k + v.x) / MAP_W) * 100,
      topPct: ((y * v.k + v.y) / MAP_H) * 100,
    });
    onHover(s.station_id);
  };
  const hideTip = (s: Station) => {
    setTip((t) => (t?.s.station_id === s.station_id ? null : t));
    onHover(null);
  };

  const onKeyDown = (e: React.KeyboardEvent) => {
    const step = 90 * unit; // ~90 screen px per arrow press
    const v = viewRef.current;
    if (e.key === "+" || e.key === "=") { e.preventDefault(); zoomAbout(MAP_W / 2, MAP_H / 2, 1.45, true); }
    else if (e.key === "-" || e.key === "_") { e.preventDefault(); zoomAbout(MAP_W / 2, MAP_H / 2, 1 / 1.45, true); }
    else if (e.key === "0") { e.preventDefault(); setView(MAP_HOME, true); }
    else if (e.key === "ArrowLeft") { e.preventDefault(); setView({ ...v, x: v.x + step }, true); }
    else if (e.key === "ArrowRight") { e.preventDefault(); setView({ ...v, x: v.x - step }, true); }
    else if (e.key === "ArrowUp") { e.preventDefault(); setView({ ...v, y: v.y + step }, true); }
    else if (e.key === "ArrowDown") { e.preventDefault(); setView({ ...v, y: v.y - step }, true); }
  };

  const diamond = (x: number, y: number, r: number) =>
    `${x},${y - r} ${x + r},${y} ${x},${y + r} ${x - r},${y}`;

  /* Fixed scale overlay maths. Visible world rectangle in degrees: */
  const visLonL = (-view.x / view.k) / PX_PER_DEG - 180;
  const visLonR = ((MAP_W - view.x) / view.k) / PX_PER_DEG - 180;
  const visLatT = LAT_TOP - (-view.y / view.k) / PX_PER_DEG;
  const visLatB = LAT_TOP - ((MAP_H - view.y) / view.k) / PX_PER_DEG;
  const pickStep = (span: number) =>
    [1, 2, 5, 10, 15, 30].find((s) => span / s <= 6) || 30;
  const latStep = pickStep(Math.max(1, visLatT - visLatB));
  const lonStep = pickStep(Math.max(1, visLonR - visLonL));
  const latLabels: { lat: number; topPct: number; label: string }[] = [];
  for (let lat = Math.ceil(visLatB / latStep) * latStep; lat <= visLatT; lat += latStep) {
    const [, wy] = project(0, lat);
    latLabels.push({
      lat, topPct: ((wy * view.k + view.y) / MAP_H) * 100,
      label: lat === 0 ? "Equator" : `${Math.abs(lat)}°${lat < 0 ? "S" : "N"}`,
    });
  }
  const lonLabels: { lon: number; leftPct: number; label: string }[] = [];
  for (let lon = Math.ceil(visLonL / lonStep) * lonStep; lon <= visLonR; lon += lonStep) {
    if (lon < -180 || lon > 180) continue;
    const [wx] = project(lon, 0);
    lonLabels.push({
      lon, leftPct: ((wx * view.k + view.x) / MAP_W) * 100,
      label: lon === 0 ? "0°" : `${Math.abs(lon)}°${lon < 0 ? "W" : "E"}`,
    });
  }
  /* Truthful scale bar: screen px per degree at the centre latitude. */
  const centreLat = Math.max(-70, Math.min(75, (visLatT + visLatB) / 2));
  const pxPerDegLon = PX_PER_DEG * view.k * scale;
  const kmPerDegLon = 111.32 * Math.cos((centreLat * Math.PI) / 180);
  const scaleKm = [10, 20, 50, 100, 200, 500, 1000, 2000, 5000]
    .reduce((best, km) =>
      Math.abs((km / kmPerDegLon) * pxPerDegLon - 120) <
      Math.abs((best / kmPerDegLon) * pxPerDegLon - 120) ? km : best, 100);
  const scaleBarPx = Math.max(28, (scaleKm / kmPerDegLon) * pxPerDegLon);

  return (
    <div>
      <div ref={wrapRef} className="map-wrap" tabIndex={0} role="application"
        aria-label="World map of river gauges. Use plus and minus keys to zoom, arrow keys to pan, 0 to reset. Drag to pan, scroll or pinch to zoom, double-click to zoom in."
        onKeyDown={onKeyDown}>
        <svg viewBox={`0 0 ${MAP_W} ${MAP_H}`} className={`map-svg ${dragging ? "dragging" : ""}`}
          style={{ aspectRatio: `${MAP_W} / ${MAP_H}`, cursor: dragging ? "grabbing" : "grab" }}
          role="img" aria-label="World map of river gauges"
          onPointerDown={onPointerDown}
          onDoubleClick={(e) => {
            const [px, py] = toSvg(e.clientX, e.clientY);
            zoomAbout(px, py, e.shiftKey ? 1 / 1.7 : 1.7, true);
          }}>
          <g style={{
            transform: `translate(${view.x}px, ${view.y}px) scale(${view.k})`,
            transformOrigin: "0 0",
            transition: animate ? "transform .38s cubic-bezier(.25,.8,.35,1)" : "none",
          }}>
            {/* graticule */}
            {graticule.v.map((g) => (
              <line key={`v${g.x}`} x1={g.x} y1={0} x2={g.x} y2={MAP_H}
                stroke="var(--graticule)" strokeWidth={0.7 * unit} opacity={0.65} />
            ))}
            {graticule.h.map((g) => (
              <line key={`h${g.y}`} x1={0} y1={g.y} x2={MAP_W} y2={g.y}
                stroke="var(--graticule)" strokeWidth={(g.equator ? 1.1 : 0.7) * unit}
                opacity={g.equator ? 0.9 : 0.65} />
            ))}
            {/* land */}
            {land.map((d, i) => (
              <path key={i} d={d} fill="var(--land)" stroke="var(--land-stroke)"
                strokeWidth={0.9 * unit} strokeLinejoin="round" />
            ))}
            {/* Graticule LINES belong to the world and move with it.
                Their labels do NOT: they are rendered as a fixed
                overlay below, recomputed for the visible region, so
                panning moves the world under a fixed, correct scale. */}
            {/* markers */}
            {stations.filter((s) => s.lat != null && s.lon != null).map((s) => {
              const [x, y] = project(Number(s.lon), Number(s.lat));
              const st = statusOf(s);
              const isSel = s.station_id === selected;
              const isHov = s.station_id === hoverId;
              const r = markerR * (isSel ? 1.25 : isHov ? 1.18 : 1);
              const discharge = isDischarge(s);
              const modelled = isModelled(s);
              const common = {
                fill: st.color, stroke: "#fff", strokeWidth: 1.6 * unit,
                className: "map-marker",
                onClick: () => { if (!movedRef.current) onSelect(s.station_id); },
                onPointerEnter: () => { if (!dragStart.current) showTip(s); },
                onPointerLeave: () => hideTip(s),
              };
              return (
                <g key={s.station_id}>
                  <title>{`${s.name} — ${s.river || ""}, ${s.country || ""}: ${fmtPrimary(s.latest_level_m, s)} ${primaryUnit(s)} (${st.label})${modelled ? " · modelled discharge" : ""}`}</title>
                  {ALERTING.has(s.status) && (
                    discharge
                      ? <polygon points={diamond(x, y, r + 4.5 * unit)} fill="none"
                          stroke={st.color} strokeWidth={1.8 * unit} className="marker-pulse" />
                      : <circle cx={x} cy={y} r={r + 4.5 * unit} fill="none"
                          stroke={st.color} strokeWidth={1.8 * unit} className="marker-pulse" />
                  )}
                  {modelled && (
                    <polygon points={diamond(x, y, r + 3.2 * unit)} fill="none"
                      stroke="var(--ink)" strokeWidth={1.3 * unit} opacity={0.75}
                      pointerEvents="none" />
                  )}
                  {(isSel || isHov) && (
                    discharge
                      ? <polygon points={diamond(x, y, r + 6 * unit)} fill="none"
                          stroke="var(--accent)" strokeWidth={2.4 * unit} pointerEvents="none" />
                      : <circle cx={x} cy={y} r={r + 6 * unit} fill="none"
                          stroke="var(--accent)" strokeWidth={2.4 * unit} pointerEvents="none" />
                  )}
                  {discharge
                    ? <polygon points={diamond(x, y, r)} {...common} />
                    : <circle cx={x} cy={y} r={r} {...common} />}
                </g>
              );
            })}
          </g>
        </svg>

        {/* hover tooltip — follows the marker, flips near the top edge */}
        {tip && (
          <div className="map-tooltip" role="status" style={{
            left: `clamp(104px, ${tip.leftPct}%, calc(100% - 104px))`,
            top: `${tip.topPct}%`,
            transform: tip.topPct < 24
              ? "translate(-50%, 16px)"
              : "translate(-50%, calc(-100% - 14px))",
          }}>
            <div className="font-bold leading-snug">{tip.s.name}</div>
            <div style={{ color: "var(--tooltip-muted)" }}>
              {[tip.s.river, tip.s.country].filter(Boolean).join(" · ")}
            </div>
            <div className="mt-1 flex flex-wrap items-center gap-2">
              <strong className="tabular-nums">
                {fmtPrimary(tip.s.latest_level_m, tip.s)} {primaryUnit(tip.s)}
              </strong>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block h-2.5 w-2.5 rounded-full"
                  style={{ background: statusOf(tip.s).color }} />
                {statusOf(tip.s).label}
              </span>
            </div>
            {isModelled(tip.s) && (
              <div className="mt-1 font-semibold">Modelled discharge (GloFAS)</div>
            )}
            {isDischarge(tip.s) && !isModelled(tip.s) && (
              <div className="mt-1" style={{ color: "var(--tooltip-muted)" }}>Measured discharge</div>
            )}
          </div>
        )}

        {/* Fixed scale: anchored to the viewport, values recomputed
            for the visible region. Panning never drags it along. */}
        <div className="pointer-events-none absolute inset-0 z-10" aria-hidden="true">
          {latLabels.map((g) => (
            <span key={`lat${g.lat}`} data-scale-label="lat"
              className="map-scale-label absolute left-2 -translate-y-1/2"
              style={{ top: `${g.topPct}%` }}>{g.label}</span>
          ))}
          {lonLabels.map((g) => (
            <span key={`lon${g.lon}`} data-scale-label="lon"
              className="map-scale-label absolute bottom-2 -translate-x-1/2"
              style={{ left: `${g.leftPct}%` }}>{g.label}</span>
          ))}
          <div data-testid="map-scale-bar" className="absolute bottom-8 left-3">
            <div className="map-scale-bar" style={{ width: `${scaleBarPx}px` }} />
            <div className="map-scale-label mt-1 text-center">
              {scaleKm.toLocaleString()} km
            </div>
          </div>
        </div>

        {/* zoom controls + level indicator */}
        <div className="absolute right-3 top-3 flex flex-col items-center gap-2">
          <button type="button" className="map-control-btn" aria-label="Zoom in"
            disabled={view.k >= 12}
            onClick={() => zoomAbout(MAP_W / 2, MAP_H / 2, 1.5, true)}>
            <Plus size={19} />
          </button>
          <button type="button" className="map-control-btn" aria-label="Zoom out"
            disabled={view.k <= 1}
            onClick={() => zoomAbout(MAP_W / 2, MAP_H / 2, 1 / 1.5, true)}>
            <Minus size={19} />
          </button>
          <button type="button" className="map-control-btn" aria-label="Reset map view"
            title="Reset map view (0)"
            onClick={() => setView(MAP_HOME, true)}>
            <RotateCcw size={17} />
          </button>
          <span className="zoom-badge" aria-label={`Zoom level ${view.k.toFixed(1)} times`}>
            {view.k.toFixed(1)}×
          </span>
        </div>
        <div className="absolute bottom-3 right-3 hidden rounded-lg px-2.5 py-1.5 text-[11px] font-medium sm:block"
          style={{ background: "var(--surface)", border: "1px solid var(--line)", color: "var(--muted)", opacity: 0.94 }}>
          Drag to pan · scroll / pinch to zoom · double-click to zoom in
        </div>
      </div>

      {/* legend below the map — never covers markers */}
      <div className="mt-3 flex flex-wrap items-center gap-x-4 gap-y-2 text-xs"
        style={{ color: "var(--muted)" }} aria-label="Map legend">
        {Object.entries(STATUS).map(([k, v]) => (
          <span key={k} className="inline-flex items-center gap-1.5">
            <span className="inline-block h-2.5 w-2.5 rounded-full" style={{ background: v.color }} />
            {v.label}
          </span>
        ))}
        <span className="inline-flex items-center gap-1.5">
          <span className="inline-block h-2.5 w-2.5 rounded-full"
            style={{ background: "var(--muted)" }} />
          Circle = level gauge (m)
        </span>
        <span className="inline-flex items-center gap-1.5">
          <Diamond size={12} /> Diamond = discharge (m³/s)
        </span>
        <span className="inline-flex items-center gap-1.5">
          <span className="relative inline-grid h-4 w-4 place-items-center">
            <Diamond size={16} />
            <Diamond size={9} className="absolute" />
          </span>
          Ringed diamond = modelled discharge (GloFAS)
        </span>
      </div>
      <p className="muted mt-2 text-xs leading-relaxed">
        Offline map (Natural Earth land shapes bundled in the app) — no tile server
        needed. Antarctica is not shown: it has no rivers and no gauges. Marker
        colour = current status; shape = what is measured.
      </p>
    </div>
  );
});

/* ================================================================== */
/* Gauge cards & compact list rows                                     */
/* ================================================================== */
const GaugeCard = memo(function GaugeCard({ s, selected, hovered, onSelect, onHover, onChart }: {
  s: Station; selected: boolean; hovered: boolean;
  onSelect: (id: string) => void;
  onHover: (id: string | null) => void;
  onChart: (id: string) => void;
}) {
  const thresholdBits: string[] = [];
  if (s.warning_m != null) thresholdBits.push(`Warning ${fmtPrimary(s.warning_m, s)} ${primaryUnit(s)}`);
  if (s.danger_m != null) thresholdBits.push(`Danger ${fmtPrimary(s.danger_m, s)} ${primaryUnit(s)}`);
  if (!thresholdBits.length && s.typical_high_m != null)
    thresholdBits.push(`Reference high ${fmtPrimary(s.typical_high_m, s)} ${primaryUnit(s)}`);
  return (
    <article
      className={`card card-hover gauge-card flex h-full flex-col p-4 ${selected ? "is-selected" : ""} ${hovered ? "is-hovered" : ""}`}
      tabIndex={0} role="button" aria-pressed={selected}
      aria-label={`${s.name}, ${s.river || ""}, ${s.country || ""}. ${primaryLabel(s)} ${fmtPrimary(s.latest_level_m, s)} ${primaryUnit(s)}. Status ${statusOf(s).label}.`}
      onClick={() => onSelect(s.station_id)}
      onKeyDown={(e) => {
        if (e.key === "Enter" || e.key === " ") { e.preventDefault(); onSelect(s.station_id); }
      }}
      onMouseEnter={() => onHover(s.station_id)}
      onMouseLeave={() => onHover(null)}
      onFocus={() => onHover(s.station_id)}
      onBlur={() => onHover(null)}>
      <div className="flex items-start justify-between gap-2">
        <div className="min-w-0">
          <div className="font-bold leading-snug break-words">{s.name}</div>
          <div className="muted text-sm break-words">
            {[s.river, s.country, s.continent].filter(Boolean).join(" · ")}
          </div>
        </div>
        <StatusBadge station={s} className="min-w-[104px]" />
      </div>
      <OriginalName station={s} />
      {/* Reserved row so metrics start at the same height on every card */}
      <div className="mt-2 flex min-h-[26px] items-center">
        <KindBadges station={s} />
      </div>
      {/* Metrics + status are in normal flow inside a full-height flex
          card: nothing is clipped at any scroll position or width. */}
      <div className="mt-3 grid grid-cols-2 gap-x-3 gap-y-2.5 text-sm sm:grid-cols-4">
        <div className="min-w-0">
          <span className="muted block text-xs">{primaryLabel(s)}</span>
          <strong className="tabular-nums break-words">
            {fmtPrimary(s.latest_level_m, s)} {primaryUnit(s)}
          </strong>
        </div>
        <div className="min-w-0">
          <span className="muted block text-xs">Change 24h</span>
          <strong className="tabular-nums break-words">
            {fmtSignedPrimary(s.change_24h_m, s)} {primaryUnit(s)}
          </strong>
        </div>
        <div className="min-w-0">
          <span className="muted block text-xs">{isDischarge(s) ? "Change rate" : "Rise rate"}</span>
          <strong className="tabular-nums break-words">
            {fmt(s.rise_m_per_h, 3)} {riseUnit(s)}
          </strong>
        </div>
        <div className="min-w-0">
          <span className="muted block text-xs">Rain 24h / 72h</span>
          <strong className="tabular-nums break-words">
            {fmt(s.rain_24h_mm, 1)} / {fmt(s.rain_72h_mm, 1)} mm
          </strong>
        </div>
      </div>
      {thresholdBits.length > 0 && (
        <div className="muted mt-2 text-xs">{thresholdBits.join(" · ")}</div>
      )}
      <div className="muted mt-auto flex items-end justify-between gap-2 pt-3 text-xs">
        <span className="min-w-0 break-words">
          Latest <Ago ts={s.latest_ts} />
          {s.attribution || s.source ? ` · ${s.attribution || s.source}` : ""}
        </span>
        <button type="button"
          className="btn !min-h-0 shrink-0 !px-3 !py-1.5 text-xs min-[1200px]:hidden"
          aria-label={`View chart for ${s.name}`}
          onClick={(e) => { e.stopPropagation(); onChart(s.station_id); }}>
          Chart ↓
        </button>
      </div>
    </article>
  );
});

/* Equitable column shares live in index.css (.gauge-grid container
   queries): name 2.6fr, place 1.3fr, level 1.25fr, change 1.1fr,
   rise 1.15fr, rain 1.25fr, latest 1fr, status 1.35fr when wide;
   fewer columns, still proportionate, as the container narrows. */
const GaugeRow = memo(function GaugeRow({ s, selected, hovered, onSelect, onHover }: {
  s: Station; selected: boolean; hovered: boolean;
  onSelect: (id: string) => void; onHover: (id: string | null) => void;
}) {
  const kind = isModelled(s) ? "Modelled"
    : isDischarge(s) ? "Discharge" : "Gauge";
  return (
    <button type="button" data-gauge-row={s.station_id}
      className={`list-row gauge-grid w-full px-4 py-3 text-left ${selected ? "is-selected" : ""} ${hovered ? "is-hovered" : ""}`}
      aria-pressed={selected}
      onClick={() => onSelect(s.station_id)}
      onMouseEnter={() => onHover(s.station_id)}
      onMouseLeave={() => onHover(null)}
      onFocus={() => onHover(s.station_id)}
      onBlur={() => onHover(null)}>
      <span className="min-w-0" data-col="name">
        <span className="block truncate font-semibold">{s.name}</span>
        <span className="muted block truncate text-xs">
          {s.river || "—"}
          <span className="only-narrow-place">
            {s.country ? ` · ${s.country}` : ""}
            {isModelled(s) ? " · modelled discharge" : isDischarge(s) ? " · discharge" : ""}
          </span>
        </span>
        <OriginalName station={s} />
      </span>
      <span className="col-country min-w-0" data-col="country">
        <span className="block truncate text-sm font-semibold">{s.country || "—"}</span>
        <span className="muted block truncate text-xs">
          {[s.continent, kind].filter(Boolean).join(" · ")}
        </span>
      </span>
      <span className="col-value gauge-num min-w-0" data-col="value">
        <span className="muted block text-[11px]">{primaryLabel(s)}</span>
        <strong className="tabular-nums">{fmtPrimary(s.latest_level_m, s)} {primaryUnit(s)}</strong>
        <span className="muted block truncate text-[11px]">{referenceText(s)}</span>
      </span>
      <span className="col-change gauge-num min-w-0" data-col="change">
        <span className="muted block text-[11px]">Change 24h</span>
        <strong className="tabular-nums">{fmtSignedPrimary(s.change_24h_m, s)} {primaryUnit(s)}</strong>
        <span className="muted block truncate text-[11px]">
          {s.pct_of_typical_high != null
            ? `${Math.round(Number(s.pct_of_typical_high))}% of ref high`
            : "last 24 hours"}
        </span>
      </span>
      <span className="col-rise gauge-num min-w-0" data-col="rise">
        <span className="muted block text-[11px]">{isDischarge(s) ? "Change rate" : "Rise rate"}</span>
        <span className="tabular-nums text-sm font-semibold">
          {fmt(s.rise_m_per_h, 3)} {riseUnit(s)}
        </span>
        <span className="muted only-narrow-rain block truncate text-[11px] tabular-nums">
          Rain {fmt(s.rain_24h_mm, 1)} mm
        </span>
      </span>
      <span className="col-rain gauge-num min-w-0" data-col="rain">
        <span className="muted block text-[11px]">Rain 24h</span>
        <span className="tabular-nums text-sm font-semibold">{fmt(s.rain_24h_mm, 1)} mm</span>
        <span className="muted block truncate text-[11px] tabular-nums">
          72h {fmt(s.rain_72h_mm, 1)} mm
        </span>
      </span>
      <span className="col-latest gauge-num min-w-0" data-col="latest">
        <span className="muted block text-[11px]">Latest</span>
        <span className="text-sm font-semibold"><Ago ts={s.latest_ts} /></span>
        <span className="muted block truncate text-[11px]">
          {String(s.timezone || "").split("/").pop()?.replace(/_/g, " ")}
        </span>
      </span>
      <span className="flex min-w-0 flex-col items-stretch gap-1" data-col="status">
        <StatusBadge station={s} className="w-full" />
        <span className="col-status-extra text-right text-sm font-bold tabular-nums">
          {fmtPrimary(s.latest_level_m, s)} {primaryUnit(s)}
        </span>
        <span className="col-status-extra muted text-right text-[11px] tabular-nums">
          Rain {fmt(s.rain_24h_mm, 1)} mm · <Ago ts={s.latest_ts} />
        </span>
        <span className="col-status-latest muted text-center text-[11px]">
          Latest <Ago ts={s.latest_ts} />
        </span>
      </span>
    </button>
  );
});

/** Compact gauge list beside/under the map; hover & selection sync
    with the markers in both directions. */
function MapStationList({ stations, selected, hoverId, onSelect, onHover }: {
  stations: Station[]; selected: string | null; hoverId: string | null;
  onSelect: (id: string) => void; onHover: (id: string | null) => void;
}) {
  const boxRef = useRef<HTMLDivElement>(null);
  const rowRefs = useRef(new Map<string, HTMLButtonElement>());
  const firstSync = useRef(true);
  useEffect(() => {
    if (!selected) return;
    if (firstSync.current) { firstSync.current = false; return; }
    const box = boxRef.current, row = rowRefs.current.get(selected);
    if (!box || !row || box.clientHeight === 0) return;
    /* Scroll only the list itself, never the page. */
    box.scrollTo({
      top: row.offsetTop - box.clientHeight / 2 + row.clientHeight / 2,
      behavior: REDUCED_MOTION() ? "auto" : "smooth",
    });
  }, [selected]);
  return (
    <div className="card map-list-card overflow-hidden">
      <h3 className="flex items-center gap-2 px-4 pb-2 pt-4 font-bold">
        <ListOrdered size={18} /> Gauges on this map
        <span className="muted text-sm font-normal">{stations.length} shown</span>
      </h3>
      <div ref={boxRef} className="nice-scroll relative max-h-80 overflow-y-auto pb-2">
        {stations.map((s) => (
          <button key={s.station_id} type="button"
            ref={(el) => { if (el) rowRefs.current.set(s.station_id, el); }}
            className={`list-row map-row w-full px-4 py-2.5 text-left ${selected === s.station_id ? "is-selected" : ""} ${hoverId === s.station_id ? "is-hovered" : ""}`}
            aria-pressed={selected === s.station_id}
            onClick={() => onSelect(s.station_id)}
            onMouseEnter={() => onHover(s.station_id)}
            onMouseLeave={() => onHover(null)}
            onFocus={() => onHover(s.station_id)}
            onBlur={() => onHover(null)}>
            {isDischarge(s)
              ? <Diamond size={14} className="shrink-0" color={statusOf(s).color} fill={statusOf(s).color} />
              : <span className="h-3 w-3 shrink-0 rounded-full" style={{ background: statusOf(s).color }} />}
            <span className="min-w-0">
              <span className="block truncate text-sm font-semibold">{s.name}</span>
              <span className="muted block truncate text-xs">
                {[s.river, s.country].filter(Boolean).join(" · ")}
                {isModelled(s) ? " · modelled" : ""}
              </span>
            </span>
            <span className="map-place min-w-0" data-col="place">
              <span className="block truncate text-sm font-semibold">{s.country || "—"}</span>
              <span className="muted block truncate text-[11px]">
                {[s.continent, isModelled(s) ? "modelled" : ""].filter(Boolean).join(" · ")}
              </span>
            </span>
            <span className="min-w-0 text-center" data-col="value">
              <span className="block truncate text-sm font-bold tabular-nums">
                {fmtPrimary(s.latest_level_m, s)} {primaryUnit(s)}
              </span>
              <span className="muted map-value-status block truncate text-[11px]">{statusOf(s).label}</span>
            </span>
            <span className="map-statuscol min-w-0" data-col="status">
              <StatusBadge station={s} className="w-full" />
            </span>
          </button>
        ))}
        {stations.length === 0 && (
          <p className="muted px-4 py-6 text-center text-sm">
            No gauges match those filters yet.
          </p>
        )}
      </div>
    </div>
  );
}

/* ================================================================== */
/* Station detail + chart. Colours come from CSS variables with       */
/* strong contrast in BOTH themes (ticks, legend, tooltip, lines).    */
/* ================================================================== */
function ChartTooltip({ active, payload, label, station }: any) {
  if (!active || !payload?.length) return null;
  const seen = new Set<string>();
  const rows = payload.filter((p: any) => {
    if (seen.has(p.dataKey)) return false;
    seen.add(p.dataKey);
    return p.value !== null && p.value !== undefined;
  });
  return (
    <div style={{
      background: "var(--tooltip-bg)", color: "var(--tooltip-ink)",
      border: "1px solid var(--tooltip-border)", borderRadius: 12,
      boxShadow: "var(--shadow)", padding: "10px 12px", fontSize: 13, minWidth: 170,
    }}>
      <div className="mb-1.5 font-bold">{label}</div>
      {rows.map((p: any) => (
        <div key={p.dataKey} className="flex items-center justify-between gap-4 py-0.5">
          <span className="inline-flex items-center gap-2">
            <span className="inline-block h-2.5 w-2.5 rounded-sm"
              style={{ background: p.dataKey === "rain" ? "var(--chart-rain)" : "var(--chart-level)" }} />
            {p.dataKey === "rain" ? "Rain" : primaryLabel(station)}
          </span>
          <strong className="tabular-nums">
            {p.dataKey === "rain"
              ? `${fmt(p.value, 1)} mm/h`
              : `${fmtPrimary(p.value, station)} ${primaryUnit(station)}`}
          </strong>
        </div>
      ))}
    </div>
  );
}
/** Reference-line label with a solid halo pill so it stays readable
    over gridlines and bars in both themes. */
function RefLabel({ viewBox, value, color, side }: any) {
  if (!viewBox) return null;
  const w = String(value).length * 6.8 + 16;
  const x = side === "left" ? viewBox.x + 6
    : side === "center" ? viewBox.x + viewBox.width / 2 - w / 2
    : viewBox.x + viewBox.width - w - 6;
  const y = viewBox.y - 10;
  return (
    <g pointerEvents="none">
      <rect x={x} y={y} width={w} height={20} rx={7}
        fill="var(--surface)" stroke={color} strokeWidth={1.2} opacity={0.96} />
      <text x={x + w / 2} y={y + 14} textAnchor="middle" fontSize={12}
        fontWeight={700} fill={color}>{value}</text>
    </g>
  );
}

const StationDetail = memo(function StationDetail({ detail, selectedId, loadError, onRetry }: {
  detail: any; selectedId: string | null; loadError: boolean; onRetry: () => void;
}) {
  const gid = useId().replace(/[^a-zA-Z0-9]/g, "");
  const station: Station | null = detail?.station || null;
  const matches = station && (!selectedId || station.station_id === selectedId);

  const chartData = useMemo(() => {
    if (!detail || !matches) return [];
    const rainByHour = new Map<string, number>();
    for (const r of detail.rain || [])
      rainByHour.set(String(r.ts).slice(0, 13), r.precipitation_mm ?? 0);
    return (detail.series || []).map((pt: any) => ({
      label: new Date(pt.ts).toLocaleString([], { month: "short", day: "numeric", hour: "2-digit" }),
      level: pt.level_m ?? null,
      rain: rainByHour.get(String(pt.ts).slice(0, 13)) ?? null,
    }));
  }, [detail, matches]);

  if (!selectedId) {
    return (
      <div className="card grid min-h-64 place-items-center p-8 text-center">
        <div>
          <Gauge className="mx-auto mb-2 opacity-50" size={30} />
          <p className="muted">Pick a gauge on the map or in the list to see its
            level or discharge, rainfall and trend here.</p>
        </div>
      </div>
    );
  }
  if (!matches) {
    return (
      <div className="card min-h-64 p-5" aria-busy="true">
        {loadError ? (
          <div className="grid h-full place-items-center text-center">
            <div>
              <AlertTriangle className="mx-auto mb-2" color="var(--warn)" size={28} />
              <p className="font-semibold">Could not load this gauge just now.</p>
              <p className="muted mt-1 text-sm">The rest of the dashboard is still
                showing the last good data.</p>
              <button type="button" className="btn mt-4" onClick={onRetry}>
                <RefreshCw size={16} /> Try again
              </button>
            </div>
          </div>
        ) : (
          <>
            <div className="skeleton !min-h-8 w-2/3" />
            <div className="skeleton mt-4 !min-h-64" />
            <p className="muted mt-3 text-sm">Loading gauge…</p>
          </>
        )}
      </div>
    );
  }

  const st = station as Station;
  const cur = detail.current || {};
  const discharge = isDischarge(st);
  const unit = primaryUnit(st);
  const localTime = cur.latest_ts
    ? new Date(cur.latest_ts).toLocaleString([], { timeZone: st.timezone || "UTC" })
    : "—";
  const levels = chartData.map((d: any) => d.level).filter((v: any) => v != null) as number[];
  const rains = chartData.map((d: any) => d.rain).filter((v: any) => v != null) as number[];
  const refs: { y: number; label: string; color: string; side: string; dash: string }[] = [];
  if (st.warning_m != null) refs.push({ y: Number(st.warning_m), label: `Warning ${fmtPrimary(st.warning_m, st)} ${unit}`, color: "var(--chart-warning)", side: "left", dash: "7 4" });
  if (st.danger_m != null) refs.push({ y: Number(st.danger_m), label: `Danger ${fmtPrimary(st.danger_m, st)} ${unit}`, color: "var(--chart-danger)", side: "right", dash: "7 4" });
  if (st.typical_high_m != null) refs.push({ y: Number(st.typical_high_m), label: `Reference high ${fmtPrimary(st.typical_high_m, st)} ${unit}`, color: "var(--chart-reference)", side: refs.length ? "center" : "right", dash: "5 4" });
  if (st.max_on_record_m != null) refs.push({ y: Number(st.max_on_record_m), label: `Max on record ${fmtPrimary(st.max_on_record_m, st)} ${unit}`, color: "var(--chart-danger)", side: "center", dash: "2 4" });
  const allY = [...levels, ...refs.map((r) => r.y)];
  const yMin = allY.length ? Math.min(...allY) : 0;
  const yMax = allY.length ? Math.max(...allY) : 1;
  const yPad = Math.max((yMax - yMin) * 0.12, Math.abs(yMax) * 0.02, 0.05);
  const rainMax = rains.length ? Math.max(...rains) : 0;

  return (
    <div className="card p-5">
      <div className="flex items-start justify-between gap-2">
        <div className="min-w-0">
          <h2 className="text-xl font-extrabold leading-tight break-words">{st.name}</h2>
          <p className="muted text-sm break-words">
            {[st.river, st.country, st.continent].filter(Boolean).join(" · ")}
          </p>
        </div>
        <StatusBadge station={{ status: cur.status || st.status }} className="min-w-[104px]" />
      </div>
      <OriginalName station={st} className="mt-0.5" />
      {discharge && <div className="mt-2.5 flex flex-wrap gap-2"><KindBadges station={st} /></div>}
      {isModelled(st) && (
        <p className="muted mt-2 text-xs leading-relaxed">
          This is modelled river discharge from GloFAS (via Open-Meteo) — a
          computer model estimate in m³/s, not a direct gauge measurement.
        </p>
      )}

      <div className="mt-4 grid grid-cols-2 gap-x-4 gap-y-3 text-sm min-[700px]:max-[1199px]:grid-cols-4">
        <div><span className="muted block text-xs">{primaryLabel(st)} now</span>
          <strong className="text-lg tabular-nums">{fmtPrimary(cur.latest_level_m, st)} {unit}</strong></div>
        <div><span className="muted block text-xs">{discharge ? "Change rate" : "Rise rate"}</span>
          <strong className="text-lg tabular-nums">{fmt(cur.rise_m_per_h, 3)} {riseUnit(st)}</strong></div>
        <div><span className="muted block text-xs">Change 24h</span>
          <strong className="text-lg tabular-nums">{fmtPrimary(cur.change_24h_m, st)} {unit}</strong></div>
        <div><span className="muted block text-xs">Rain 24h / 72h</span>
          <strong className="text-lg tabular-nums">{fmt(cur.rain_24h_mm, 1)} / {fmt(cur.rain_72h_mm, 1)} mm</strong></div>
        {!discharge && cur.latest_flow_cms != null && (
          <div><span className="muted block text-xs">Flow</span>
            <strong className="text-lg tabular-nums">{fmt(cur.latest_flow_cms, 1)} m³/s</strong></div>
        )}
        {st.warning_m != null && (
          <div><span className="muted block text-xs">Warning level</span>
            <strong className="text-lg tabular-nums" style={{ color: "var(--chart-warning)" }}>
              {fmtPrimary(st.warning_m, st)} {unit}</strong></div>
        )}
        {st.danger_m != null && (
          <div><span className="muted block text-xs">Danger level</span>
            <strong className="text-lg tabular-nums" style={{ color: "var(--chart-danger)" }}>
              {fmtPrimary(st.danger_m, st)} {unit}</strong></div>
        )}
        {st.typical_high_m != null && (
          <div><span className="muted block text-xs">Reference high</span>
            <strong className="text-lg tabular-nums">{fmtPrimary(st.typical_high_m, st)} {unit}</strong></div>
        )}
      </div>
      <p className="muted mt-3 text-xs leading-relaxed">
        Latest reading <Ago ts={cur.latest_ts} /> · {localTime} local ({st.timezone || "UTC"})
        {st.reference_label ? ` · ${st.reference_label}` : ""}
        {st.attribution ? ` · Source: ${st.attribution}` : ""}
      </p>

      <h3 className="mt-5 flex flex-wrap items-baseline gap-x-2 font-bold">
        Last 7 days
        <span className="muted text-xs font-normal">
          {discharge ? "Discharge (m³/s)" : "Water level (m)"} and rainfall (mm/h)
        </span>
      </h3>
      {chartData.length === 0 || levels.length === 0 ? (
        <div className="mt-3 grid h-56 place-items-center rounded-2xl text-center"
          style={{ background: "var(--surface-2)", border: "1px dashed var(--line-strong)" }}>
          <p className="muted max-w-xs px-4 text-sm">
            No readings stored for this gauge yet. They will appear here after
            the next successful pipeline run.
          </p>
        </div>
      ) : (
        <>
          <div className="mt-2 flex items-center justify-between text-xs font-bold"
            style={{ color: "var(--chart-ink)" }} aria-hidden="true">
            <span>{discharge ? "Discharge — m³/s" : "Water level — metres"}</span>
            <span>Rainfall — mm/h</span>
          </div>
          <div className="mt-1 h-72 min-w-0 sm:h-80" role="img"
            aria-label={`${primaryLabel(st)} chart for ${st.name}: latest ${fmtPrimary(cur.latest_level_m, st)} ${unit}, minimum ${fmtPrimary(Math.min(...levels), st)} ${unit}, maximum ${fmtPrimary(Math.max(...levels), st)} ${unit} over the last 7 days.`}>
            <ResponsiveContainer width="100%" height="100%">
              <ComposedChart data={chartData}
                margin={{ top: 18, right: 6, bottom: 4, left: 2 }}>
                <defs>
                  <linearGradient id={`lvl-${gid}`} x1="0" y1="0" x2="0" y2="1">
                    <stop offset="0%" stopColor="var(--chart-level)" stopOpacity={0.32} />
                    <stop offset="100%" stopColor="var(--chart-level)" stopOpacity={0.03} />
                  </linearGradient>
                </defs>
                <CartesianGrid stroke="var(--chart-grid)" strokeDasharray="3 4" vertical={false} />
                <XAxis dataKey="label" minTickGap={52}
                  tick={{ fontSize: 12, fill: "var(--chart-ink)", fontWeight: 600 }}
                  tickLine={{ stroke: "var(--chart-axis)" }}
                  axisLine={{ stroke: "var(--chart-axis)", strokeWidth: 1.4 }} />
                <YAxis yAxisId="level" width={58}
                  domain={[yMin - yPad, yMax + yPad]}
                  tick={{ fontSize: 12, fill: "var(--chart-ink)", fontWeight: 600 }}
                  tickLine={{ stroke: "var(--chart-axis)" }}
                  axisLine={{ stroke: "var(--chart-axis)", strokeWidth: 1.4 }}
                  tickFormatter={(v: number) => fmtPrimary(v, st)} />
                <YAxis yAxisId="rain" orientation="right" width={46}
                  domain={[0, Math.max(rainMax * 1.25, 1)]}
                  allowDecimals={rainMax <= 5}
                  tick={{ fontSize: 12, fill: "var(--chart-ink)", fontWeight: 600 }}
                  tickLine={{ stroke: "var(--chart-axis)" }}
                  axisLine={{ stroke: "var(--chart-axis)", strokeWidth: 1.4 }} />
                <Tooltip content={<ChartTooltip station={st} />}
                  cursor={{ stroke: "var(--chart-cursor)", strokeWidth: 1.6, strokeDasharray: "4 4" }} />
                <Legend
                  wrapperStyle={{ paddingTop: 8 }}
                  formatter={(value: string) => (
                    <span style={{ color: "var(--ink)", fontSize: 13, fontWeight: 700 }}>{value}</span>
                  )} />
                <Bar yAxisId="rain" dataKey="rain" name="Rainfall (mm/h)"
                  fill="var(--chart-rain)" fillOpacity={0.82}
                  stroke="var(--chart-rain)" strokeWidth={0.6}
                  radius={[3, 3, 0, 0]} maxBarSize={16} isAnimationActive={false} />
                <Area yAxisId="level" type="monotone" dataKey="level" name="level-area"
                  legendType="none" stroke="none" fill={`url(#lvl-${gid})`}
                  isAnimationActive={false} connectNulls />
                <Line yAxisId="level" type="monotone" dataKey="level"
                  name={discharge ? "Discharge (m³/s)" : "Water level (m)"}
                  stroke="var(--chart-level)" strokeWidth={3} dot={false}
                  activeDot={{ r: 5.5, stroke: "var(--surface)", strokeWidth: 2, fill: "var(--chart-level)" }}
                  isAnimationActive={false} connectNulls />
                {refs.map((r) => (
                  <ReferenceLine key={r.label} yAxisId="level" y={r.y}
                    stroke={r.color} strokeWidth={2} strokeDasharray={r.dash}
                    label={<RefLabel value={r.label} color={r.color} side={r.side} />} />
                ))}
              </ComposedChart>
            </ResponsiveContainer>
          </div>
          <div className="mt-2 flex flex-wrap gap-2 text-xs">
            {[
              ["Lowest (7d)", `${fmtPrimary(Math.min(...levels), st)} ${unit}`],
              ["Highest (7d)", `${fmtPrimary(Math.max(...levels), st)} ${unit}`],
              ["Latest", `${fmtPrimary(levels[levels.length - 1], st)} ${unit}`],
              ["Wettest hour", rains.length ? `${fmt(Math.max(...rains), 1)} mm` : "—"],
            ].map(([k, v]) => (
              <span key={k} className="rounded-full px-3 py-1.5"
                style={{ background: "var(--surface-2)", border: "1px solid var(--line)" }}>
                <span className="muted">{k}: </span>
                <strong className="tabular-nums">{v}</strong>
              </span>
            ))}
          </div>
        </>
      )}

      {(detail.alerts || []).length > 0 && (
        <ul className="mt-4 flex flex-col gap-2">
          {detail.alerts.map((a: any, i: number) => (
            <li key={a.id ?? i} className="flex gap-2 rounded-xl px-3 py-2.5 text-sm"
              style={{ background: "var(--warn-bg)", color: "var(--warn-ink)" }}>
              <AlertTriangle size={17} className="mt-0.5 shrink-0" />
              <span>{plainMessage(a.message, "This gauge needs attention.")}</span>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
});

/* ================================================================== */
/* Pipeline view                                                       */
/* ================================================================== */
function healthStatus(h: any): { label: string; color: string; bg: string; ink: string } {
  if (h?.status === "ok") return { label: "Healthy", color: "var(--ok)", bg: "var(--ok-bg)", ink: "var(--ok-ink)" };
  if (h?.status === "warning") return { label: "Last good data", color: "var(--warn)", bg: "var(--warn-bg)", ink: "var(--warn-ink)" };
  if (h?.status === "stale") return { label: "Agency data old", color: "var(--warn)", bg: "var(--warn-bg)", ink: "var(--warn-ink)" };
  if (h?.status === "failed") return { label: "No data yet", color: "var(--bad)", bg: "var(--bad-bg)", ink: "var(--bad-ink)" };
  return { label: "Stored data", color: "var(--accent)", bg: "var(--info-bg)", ink: "var(--ink)" };
}
const PipelineView = memo(function PipelineView({ pipeline, overview, sched, running, starting, toggling, onToggleScheduler, onRun }: any) {
  const health: any[] = pipeline?.country_health || pipeline?.source_health || [];
  const runs: any[] = pipeline?.runs || [];
  const checks: any[] = pipeline?.latest_quality_checks || [];
  const lastError = plainMessage(sched?.last_error, "");
  const lastMessage = plainMessage(sched?.last_message, "");
  const [countrySearch, setCountrySearch] = useState("");
  const [continentFilter, setContinentFilter] = useState("All");
  const [healthFilter, setHealthFilter] = useState("all");
  const continents = useMemo(() => {
    const counts = new Map<string, number>();
    health.forEach((h) => counts.set(h.continent || "Other", (counts.get(h.continent || "Other") || 0) + 1));
    return ["All", ...CONTINENTS.slice(1).filter((c) => counts.has(c))];
  }, [health]);
  const visibleHealth = useMemo(() => {
    const q = countrySearch.trim().toLowerCase();
    return health.filter((h) => {
      if (continentFilter !== "All" && h.continent !== continentFilter) return false;
      if (healthFilter === "attention" && !["warning", "failed", "stale"].includes(h.status)) return false;
      if (healthFilter === "modelled" && !h.has_modelled) return false;
      if (healthFilter === "gauge" && !(h.gauge_stations > 0)) return false;
      if (!q) return true;
      const hay = `${h.country} ${h.continent} ${(h.source_names || []).join(" ")} ${h.modelled_only ? "modelled glofas" : ""}`.toLowerCase();
      return hay.includes(q);
    });
  }, [health, countrySearch, continentFilter, healthFilter]);
  const groupedHealth = useMemo(() => {
    const groups = new Map<string, any[]>();
    visibleHealth.forEach((h) => {
      const key = h.continent || "Other";
      groups.set(key, [...(groups.get(key) || []), h]);
    });
    return CONTINENTS.slice(1)
      .filter((c) => groups.has(c))
      .map((c) => [c, groups.get(c)!] as const);
  }, [visibleHealth]);
  const healthy = health.filter((h) => h.status === "ok").length;
  const attention = health.filter((h) => ["warning", "failed", "stale"].includes(h.status)).length;
  const modelledOnly = health.filter((h) => h.modelled_only).length;
  const lastDuration = sched?.last_duration_seconds ?? runs[0]?.duration_seconds;
  return (
    <div className="flex flex-col gap-5">
      <div className="card p-5">
        <h2 className="mb-3 flex items-center gap-2 text-lg font-bold">
          <Timer size={20} /> Automation
        </h2>
        <div className="grid grid-cols-1 items-center gap-3 text-sm lg:grid-cols-[auto_minmax(0,1fr)_auto]">
          <span className="chip" aria-pressed={!sched.paused && !running}>
            <span className="inline-block h-2.5 w-2.5 rounded-full"
              style={{ background: running ? "#d97706" : sched.paused ? "#94a3b8" : "#059669" }} />
            {running ? "Fetching live data now…" : sched.paused ? "Paused" : "Live & automated"}
          </span>
          <span className="muted">
            Checks every {intervalLabel(sched.interval_seconds)} · last run{" "}
            <Ago ts={sched.last_run_at} />
            {lastDuration != null ? ` · took ${Number(lastDuration).toFixed(1)}s` : ""}
            {" "}· next <Countdown to={sched.next_run_at} paused={sched.paused} /> ·{" "}
            {sched.run_count ?? 0} runs this session
            {sched.skipped_ticks ? ` · ${sched.skipped_ticks} tick(s) skipped to avoid overlap` : ""}
          </span>
          <span className="flex flex-wrap gap-2 lg:justify-end">
            <button type="button" className="btn" onClick={onToggleScheduler} disabled={toggling}>
              {sched.paused ? <Play size={16} /> : <Pause size={16} />}
              {toggling ? "Working…" : sched.paused ? "Resume" : "Pause"}
            </button>
            <button type="button" className="btn btn-primary" onClick={onRun}
              disabled={running || starting}>
              <RefreshCw size={16} className={running || starting ? "spin" : ""} />
              {starting ? "Starting…" : running ? "Running…" : "Run now"}
            </button>
          </span>
        </div>
        <p className="muted mt-3 text-sm leading-relaxed">
          {sched.smart_cadence ? (
            <>Smart cadence is on: slow-publishing sources and rainfall are
            checked less often than every {intervalLabel(sched.interval_seconds)}.</>
          ) : (
            <><strong>Everything is checked every {intervalLabel(sched.interval_seconds)}</strong> —
            every enabled river source (Australia, Poland, Finland and modelled
            discharge included) and rainfall, no exceptions.</>
          )}{" "}
          Checking is not publishing: each agency still releases data at its own
          pace — many gauges every 15 minutes, some hourly, Finland and modelled
          discharge daily — so each country below shows when it was last checked
          and its newest-data age truthfully. A first or backfill run can take
          longer than a normal incremental cycle.
        </p>
        {sched?.last_skip_message && (
          <p className="mt-3 flex items-start gap-2 rounded-xl px-3.5 py-3 text-sm"
            style={{ background: "var(--info-bg)", color: "var(--ink)" }}>
            <Info size={18} className="mt-0.5 shrink-0" />
            <span>{plainMessage(sched.last_skip_message, "")}</span>
          </p>
        )}
        {lastMessage && !lastError && (
          <p className="mt-3 flex items-start gap-2 rounded-xl px-3.5 py-3 text-sm"
            style={{ background: "var(--ok-bg)", color: "var(--ok-ink)" }}>
            <CheckCircle2 size={18} className="mt-0.5 shrink-0" />
            <span><strong>Last run:</strong> {lastMessage}</span>
          </p>
        )}
        {lastError && (
          <p className="mt-3 flex items-start gap-2 rounded-xl px-3.5 py-3 text-sm"
            style={{ background: "var(--warn-bg)", color: "var(--warn-ink)" }}>
            <AlertTriangle size={18} className="mt-0.5 shrink-0" />
            <span>
              <strong>Last run had a problem:</strong> {lastError}{" "}
              The dashboard is showing the last good data, and automation will
              try again on the next scheduled run.
            </span>
          </p>
        )}
      </div>

      <div className="card p-5">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <h2 className="flex items-center gap-2 text-lg font-bold">
              <Globe2 size={20} /> Source health by country
            </h2>
            <p className="muted mt-1 text-sm">
              All {health.length} covered countries are listed — modelled countries
              individually, never hidden inside one aggregate card.
            </p>
          </div>
          <div className="flex flex-wrap gap-2 text-xs font-semibold">
            <span className="badge" style={{ background: "var(--ok-bg)", color: "var(--ok-ink)" }}>
              {healthy} healthy
            </span>
            <span className="badge" style={{ background: "var(--warn-bg)", color: "var(--warn-ink)" }}>
              {attention} need attention
            </span>
            <span className="badge badge-modelled">
              <Diamond size={11} /> {modelledOnly} modelled-only
            </span>
          </div>
        </div>

        <div className="mt-4 grid grid-cols-1 gap-3 lg:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]">
          <label className="relative block min-w-0">
            <Search size={17} className="pointer-events-none absolute left-3 top-1/2 -translate-y-1/2" color="var(--muted)" />
            <input className="input !pl-10" value={countrySearch}
              onChange={(e) => setCountrySearch(e.target.value)}
              placeholder="Search country or source…" aria-label="Search countries" />
          </label>
          <div className="grid grid-cols-2 gap-2 sm:grid-cols-4" role="group" aria-label="Health filter">
            {[
              ["all", "All"],
              ["attention", "Needs attention"],
              ["gauge", "Has gauges"],
              ["modelled", "Has modelled"],
            ].map(([value, label]) => (
              <button key={value} type="button" className="chip w-full justify-center"
                aria-pressed={healthFilter === value}
                onClick={() => setHealthFilter(value)}>{label}</button>
            ))}
          </div>
        </div>
        <div className="mt-3 flex flex-wrap gap-2" role="group" aria-label="Continent filter">
          {continents.map((continent) => {
            const count = continent === "All" ? health.length
              : health.filter((h) => h.continent === continent).length;
            return (
              <button key={continent} type="button" className="chip"
                aria-pressed={continentFilter === continent}
                onClick={() => setContinentFilter(continent)}>
                {continent} <span className="chip-count">{count}</span>
              </button>
            );
          })}
        </div>
        <p className="muted mt-3 text-xs" aria-live="polite">
          Showing {visibleHealth.length} of {health.length} countries.
        </p>

        {health.length === 0 ? (
          <p className="muted mt-4">No countries yet — the first automated run will report here.</p>
        ) : visibleHealth.length === 0 ? (
          <p className="muted mt-4">No countries match that search/filter.</p>
        ) : groupedHealth.map(([continent, rows]) => (
          <section key={continent} className="mt-5" aria-label={`${continent} source health`}>
            <h3 className="mb-2.5 flex items-center gap-2 text-sm font-extrabold uppercase tracking-wide">
              {continent}
              <span className="badge" style={{ background: "var(--surface-3)", color: "var(--muted)" }}>
                {rows.length} {rows.length === 1 ? "country" : "countries"}
              </span>
            </h3>
            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 xl:grid-cols-3 2xl:grid-cols-4">
              {rows.map((h) => {
                const state = healthStatus(h);
                const msg = plainMessage(h.message, "");
                const sourceNames = (h.source_names || []).join(" · ");
                return (
                  <article key={h.country} data-country={h.country}
                    className="country-health-card flex h-full flex-col rounded-xl p-3.5"
                    style={{ background: "var(--surface-2)", border: "1px solid var(--line)" }}>
                    <div className="flex items-start justify-between gap-2">
                      <div className="min-w-0">
                        <strong className="break-words">{h.country}</strong>
                        <div className="muted text-xs break-words">{sourceNames}</div>
                      </div>
                      {h.status === "ok"
                        ? <CheckCircle2 size={19} color={state.color} className="shrink-0" aria-label="Healthy" />
                        : h.status === "failed"
                        ? <XCircle size={19} color={state.color} className="shrink-0" aria-label="No data yet" />
                        : <AlertTriangle size={19} color={state.color} className="shrink-0" aria-label={state.label} />}
                    </div>
                    <div className="mt-2 flex min-h-[30px] flex-wrap content-start gap-1.5">
                      <span className="badge" style={{ background: state.bg, color: state.ink }}>
                        {state.label}
                      </span>
                      {h.has_modelled && (
                        <span className="badge badge-modelled">
                          <Diamond size={11} /> Modelled discharge
                        </span>
                      )}
                      {h.gauge_stations > 0 && (
                        <span className="badge badge-discharge">Gauge</span>
                      )}
                    </div>
                    <div className="mt-2.5 grid grid-cols-2 gap-x-3 gap-y-2 text-sm tabular-nums">
                      <span className="min-w-0">
                        <span className="muted block text-[11px]">Stations</span>
                        <strong>{h.stations ?? "—"}</strong>
                        <span className="muted block truncate text-[11px]">
                          {h.gauge_stations || 0} gauge · {h.modelled_stations || 0} modelled
                        </span>
                      </span>
                      <span className="min-w-0">
                        <span className="muted block text-[11px]">Stored readings</span>
                        <strong>{(h.readings ?? 0).toLocaleString()}</strong>
                        <span className="muted block truncate text-[11px]">
                          newest <Ago ts={h.latest_reading_ts} />
                        </span>
                      </span>
                    </div>
                    {msg && (
                      <div className="mt-2 text-xs font-medium leading-relaxed"
                        style={{ color: h.status === "ok" || h.status === "stored" ? "var(--muted)" : state.color }}>
                        {msg}
                      </div>
                    )}
                    <div className="muted mt-auto pt-2.5 text-[11px] leading-relaxed"
                      style={{ borderTop: "1px solid var(--line)" }}>
                      {h.last_checked_at || h.checked_at
                        ? <>Last checked <Ago ts={h.last_checked_at || h.checked_at} /></>
                        : "Last checked: not yet — first live check is on its way"}
                      <span className="block">
                        {h.last_success_at
                          ? <>Last successful fetch <Ago ts={h.last_success_at} /></>
                          : "No successful fetch recorded yet"}
                      </span>
                      {h.next_retry_label ? <span className="block">{h.next_retry_label}</span> : null}
                    </div>
                  </article>
                );
              })}
            </div>
          </section>
        ))}
      </div>

      <div className="grid grid-cols-1 gap-5 xl:grid-cols-2">
        <div className="card p-5">
          <h2 className="mb-3 flex items-center gap-2 text-lg font-bold">
            <Database size={20} /> Latest quality checks
          </h2>
          {checks.length === 0 ? <p className="muted">No checks recorded yet.</p> : (
            <ul className="flex flex-col gap-2.5 text-sm">
              {checks.map((c, i) => (
                <li key={c.id ?? i} className="grid grid-cols-[auto_minmax(0,1fr)_auto] items-start gap-2">
                  {c.status === "pass"
                    ? <CheckCircle2 size={17} color="var(--ok)" className="mt-0.5 shrink-0" />
                    : c.status === "warn"
                    ? <AlertTriangle size={17} color="var(--warn)" className="mt-0.5 shrink-0" />
                    : <XCircle size={17} color="var(--bad)" className="mt-0.5 shrink-0" />}
                  <span className="min-w-0 break-words">
                    <strong>{c.check_name}</strong> — {plainMessage(c.detail, "See run log for detail.")}
                  </span>
                  <span className="badge min-w-[64px] justify-center"
                    style={{
                      background: c.status === "pass" ? "var(--ok-bg)" : c.status === "warn" ? "var(--warn-bg)" : "var(--bad-bg)",
                      color: c.status === "pass" ? "var(--ok-ink)" : c.status === "warn" ? "var(--warn-ink)" : "var(--bad-ink)",
                    }}>
                    {c.status || "—"}
                  </span>
                </li>
              ))}
            </ul>
          )}
          <p className="muted mt-3 text-xs">
            Quarantine by reason: {Object.entries(pipeline?.quarantine_by_reason || {})
              .map(([k, v]) => `${k}: ${v}`).join(" · ") || "none"}
          </p>
        </div>
        <div className="card p-5">
          <h2 className="mb-3 flex items-center gap-2 text-lg font-bold">
            <TrendingUp size={20} /> Recent runs
          </h2>
          {runs.length === 0 ? <p className="muted">No runs recorded yet.</p> : (
            <ul className="flex flex-col gap-2 text-sm">
              {runs.slice(0, 10).map((r) => {
                const msg = plainMessage(r.message, "");
                const ok = /ok|success|complete|pass/i.test(String(r.status || ""));
                return (
                  <li key={r.id} className="rounded-xl p-3"
                    style={{ background: "var(--surface-2)", border: "1px solid var(--line)" }}>
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <strong>Run #{r.id} · {r.trigger}</strong>
                      <span className="badge"
                        style={{
                          background: ok ? "var(--ok-bg)" : "var(--warn-bg)",
                          color: ok ? "var(--ok-ink)" : "var(--warn-ink)",
                        }}>
                        {r.status}
                      </span>
                    </div>
                    <div className="mt-2 grid grid-cols-2 gap-x-3 gap-y-1.5 text-xs tabular-nums sm:grid-cols-4">
                      <span className="min-w-0">
                        <span className="muted block text-[11px]">Started</span>
                        <Ago ts={r.started_at} />
                      </span>
                      <span className="min-w-0">
                        <span className="muted block text-[11px]">Duration · engine</span>
                        {r.duration_seconds != null ? `${Number(r.duration_seconds).toFixed(1)}s` : "—"}
                        {" · "}{r.engine || "—"}
                      </span>
                      <span className="min-w-0">
                        <span className="muted block text-[11px]">Bronze → silver</span>
                        {(r.rows_bronze ?? 0).toLocaleString()} → {(r.rows_silver ?? 0).toLocaleString()}
                      </span>
                      <span className="min-w-0">
                        <span className="muted block text-[11px]">Quarantine · gold · quality</span>
                        {r.rows_quarantine ?? 0} · {r.rows_gold ?? 0} · {r.quality_verdict || "—"}
                      </span>
                    </div>
                    {msg && <div className="muted mt-1 break-words text-xs">{msg}</div>}
                  </li>
                );
              })}
            </ul>
          )}
        </div>
      </div>
      <p className="muted flex flex-wrap items-center gap-2 text-xs">
        <CloudRain size={15} /> Rainfall joins every gauge from Open-Meteo.
        {overview?.lake_backend ? ` Lake: ${overview.lake_backend}.` : ""}
        {overview?.database ? ` Warehouse: ${overview.database}.` : ""}
        {" "}Airflow DAGs + Grafana dashboards ship in the project for production use.
      </p>
    </div>
  );
});

/* ================================================================== */
/* Hash routing: #map, #gauges, #gauges/<id>, #alerts, #pipeline     */
/* ================================================================== */
function parseHash(): { view: View; id: string | null } {
  const raw = window.location.hash.replace(/^#\/?/, "");
  const [head, ...rest] = raw.split("/");
  const id = rest.length ? decodeURIComponent(rest.join("/")) : null;
  if (head === "gauges" || head === "stations") return { view: "gauges", id };
  if (head === "alerts") return { view: "alerts", id };
  if (head === "pipeline") return { view: "pipeline", id };
  return { view: "map", id };
}
const hashFor = (view: View, id?: string | null) =>
  `#${view}${id ? `/${encodeURIComponent(id)}` : ""}`;

/* ================================================================== */
/* App                                                                 */
/* ================================================================== */
export default function App() {
  const [dark, setDark] = useState(() => {
    const saved = localStorage.getItem("floodwatch-theme");
    return saved ? saved === "dark"
      : window.matchMedia?.("(prefers-color-scheme: dark)").matches;
  });
  const initialRoute = useMemo(parseHash, []);
  const [view, setView] = useState<View>(initialRoute.view);
  const [overview, setOverview] = useState<any>(null);
  const [stations, setStations] = useState<Station[]>([]);
  const [alerts, setAlerts] = useState<any[]>([]);
  const [pipeline, setPipeline] = useState<any>(null);
  const [search, setSearch] = useState("");
  const [continent, setContinent] = useState("All");
  const [country, setCountry] = useState("");
  const [sort, setSort] = useState<SortKey>("danger");
  const [layout, setLayout] = useState<"cards" | "list">(
    () => (localStorage.getItem("floodwatch-gauge-layout") === "list" ? "list" : "cards"));
  const [selected, setSelected] = useState<string | null>(initialRoute.id);
  const [hoverId, setHoverId] = useState<string | null>(null);
  const [detail, setDetail] = useState<any>(null);
  const [detailError, setDetailError] = useState(false);
  const [detailRetry, setDetailRetry] = useState(0);
  const [toasts, setToasts] = useState<Toast[]>([]);
  const [loading, setLoading] = useState(true);
  const [loadFailed, setLoadFailed] = useState(false);
  const [starting, setStarting] = useState(false);
  const [toggling, setToggling] = useState(false);
  const [showTop, setShowTop] = useState(false);
  const [enteredViews, setEnteredViews] = useState<Set<View>>(() => new Set());

  const viewRef = useRef<View>(initialRoute.view);
  const scrollByView = useRef<Partial<Record<View, number>>>({});
  const loadedOnce = useRef(false);
  const lastLoadAt = useRef(0);
  const toastSeq = useRef(0);
  const userRunPending = useRef(false);
  const pollErrorToastAt = useRef(0);
  const searchRef = useRef<HTMLInputElement>(null);
  const mapDetailRef = useRef<HTMLDivElement>(null);
  const gaugesDetailRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    document.documentElement.classList.toggle("dark", dark);
    localStorage.setItem("floodwatch-theme", dark ? "dark" : "light");
  }, [dark]);
  useEffect(() => { localStorage.setItem("floodwatch-gauge-layout", layout); }, [layout]);
  useEffect(() => {
    document.title = `FloodWatch — ${{ map: "World map", gauges: "Gauges", alerts: "Alerts", pipeline: "Pipeline" }[view]}`;
  }, [view]);

  /* ---------------- toasts (fixed, auto-dismiss, no layout shift) -- */
  const dismissToast = useCallback((id: number) =>
    setToasts((t) => t.filter((x) => x.id !== id)), []);
  const pushToast = useCallback((kind: ToastKind, title: string, message: string) => {
    const id = ++toastSeq.current;
    setToasts((t) => [...t.slice(-2), { id, kind, title, message }]);
    window.setTimeout(() => dismissToast(id), kind === "error" ? 10000 : 6500);
  }, [dismissToast]);

  /* ---------------- routing with per-view scroll preservation ------ */
  const applyRoute = useCallback((nextView: View, id: string | null) => {
    if (nextView !== viewRef.current) {
      scrollByView.current[viewRef.current] = window.scrollY;
      viewRef.current = nextView;
      setView(nextView);
      const target = scrollByView.current[nextView] ?? 0;
      requestAnimationFrame(() => window.scrollTo({ top: target, behavior: "auto" }));
    }
    if (id) setSelected(id);
  }, []);
  const navigate = useCallback((nextView: View, id?: string | null) => {
    const hash = hashFor(nextView, id);
    if (window.location.hash !== hash) window.history.pushState(null, "", hash);
    applyRoute(nextView, id ?? null);
  }, [applyRoute]);
  const selectStation = useCallback((id: string) => {
    setSelected(id);
    const hash = hashFor(viewRef.current, id);
    if (window.location.hash !== hash) window.history.pushState(null, "", hash);
  }, []);
  useEffect(() => {
    if ("scrollRestoration" in window.history) window.history.scrollRestoration = "manual";
    const onRoute = () => { const r = parseHash(); applyRoute(r.view, r.id); };
    window.addEventListener("hashchange", onRoute);
    window.addEventListener("popstate", onRoute);
    return () => {
      window.removeEventListener("hashchange", onRoute);
      window.removeEventListener("popstate", onRoute);
    };
  }, [applyRoute]);

  /* "/" focuses search from anywhere (unless already typing). */
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== "/" || e.metaKey || e.ctrlKey || e.altKey) return;
      const t = e.target as HTMLElement;
      if (t && (t.tagName === "INPUT" || t.tagName === "TEXTAREA" || t.tagName === "SELECT" || t.isContentEditable)) return;
      e.preventDefault();
      if (viewRef.current !== "map" && viewRef.current !== "gauges") navigate("gauges");
      requestAnimationFrame(() => searchRef.current?.focus());
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [navigate]);

  useEffect(() => {
    const onScroll = () => setShowTop(window.scrollY > 900);
    window.addEventListener("scroll", onScroll, { passive: true });
    return () => window.removeEventListener("scroll", onScroll);
  }, []);

  /* ---------------- data loading & 15s polling --------------------- */
  const load = useCallback(async () => {
    lastLoadAt.current = Date.now();
    const [ov, st, al, pl] = await Promise.allSettled([
      fetchJson("/api/overview"),
      fetchJson("/api/stations"),           // sort/filter are client-side
      fetchJson("/api/alerts"),
      fetchJson("/api/pipeline"),
    ]);
    if (ov.status === "fulfilled") setOverview(ov.value);
    if (al.status === "fulfilled") setAlerts(asArray(al.value, "alerts"));
    if (pl.status === "fulfilled") setPipeline(pl.value);
    if (st.status === "fulfilled") {
      const list = asArray(st.value, "stations");
      setStations(list);
      /* Polling never resets selection/filters/scroll. Only the very
         first load picks a default gauge (or honours the deep link). */
      if (!loadedOnce.current) {
        setSelected((prev) =>
          prev && list.some((s) => s.station_id === prev) ? prev : (list[0]?.station_id ?? null));
      }
    }
    const anyOk = [ov, st, al, pl].some((r) => r.status === "fulfilled");
    if (anyOk) {
      loadedOnce.current = true;
      setLoadFailed(false);
    } else if (!loadedOnce.current) {
      setLoadFailed(true);
    } else if (Date.now() - pollErrorToastAt.current > 120000) {
      pollErrorToastAt.current = Date.now();
      pushToast("warning", "Could not refresh just now",
        "Showing the last good data. FloodWatch will keep trying automatically.");
    }
    setLoading(false);
  }, [pushToast]);

  useEffect(() => {
    load();
    const t = setInterval(() => { if (!document.hidden) load(); }, 15000);
    const onVisible = () => {
      if (!document.hidden && Date.now() - lastLoadAt.current > 15000) load();
    };
    document.addEventListener("visibilitychange", onVisible);
    return () => { clearInterval(t); document.removeEventListener("visibilitychange", onVisible); };
  }, [load]);

  const sched = overview?.scheduler || pipeline?.scheduler || {};
  const running = Boolean(sched.running_now);

  /* Station detail: refetch on selection change and after new data
     lands; never blank the panel while refreshing the same gauge. */
  const detailRefreshKey = `${overview?.last_run?.id ?? ""}:${overview?.readings ?? ""}`;
  useEffect(() => {
    if (!selected) return;
    const ctrl = new AbortController();
    fetchJson(`/api/stations/${encodeURIComponent(selected)}?hours=168`, { signal: ctrl.signal })
      .then((d) => { setDetail(d); setDetailError(false); })
      .catch((e) => { if (e?.name !== "AbortError") setDetailError(true); });
    return () => ctrl.abort();
  }, [selected, detailRefreshKey, detailRetry]);

  /* When a user-started run finishes, say so in plain words. */
  const prevRunning = useRef<boolean | undefined>(undefined);
  useEffect(() => {
    const was = prevRunning.current;
    prevRunning.current = running;
    if (was === true && !running) {
      load();
      if (userRunPending.current) {
        userRunPending.current = false;
        const err = plainMessage(sched.last_error, "");
        const msg = plainMessage(sched.last_message, "");
        if (err) pushToast("warning", "Run finished with a problem",
          `${err} The dashboard is showing the last good data.`);
        else pushToast("success", "Pipeline run finished",
          msg || "Fresh river data is now on the dashboard.");
      }
    }
  }, [running, load, pushToast, sched.last_error, sched.last_message]);

  /* ---------------- pipeline actions ------------------------------- */
  const runPipeline = useCallback(async () => {
    if (starting || running) return;               // double-click safe
    setStarting(true);
    userRunPending.current = true;
    try {
      const r = await fetchJson("/api/pipeline/run", { method: "POST" });
      if (r?.already_running) {
        pushToast("info", "A run is already in progress",
          plainMessage(r.message,
            "Fresh data is already being fetched — no need to start another run. The dashboard will update when it lands."));
      } else if (r?.ok === false) {
        userRunPending.current = false;
        pushToast("error", "Could not start the run",
          `${plainMessage(r.message, "Something went wrong while starting the pipeline.")} The dashboard is showing the last good data — please try again in a moment.`);
      } else {
        pushToast("success", "Pipeline run started",
          plainMessage(r?.message,
            "Fetching fresh river data from around the world. This usually takes a little while; the dashboard updates automatically."));
        window.setTimeout(load, 4000);
      }
    } catch {
      userRunPending.current = false;
      pushToast("error", "Could not start the run",
        "FloodWatch could not reach its own pipeline just now. The dashboard is showing the last good data — please try again in a moment.");
    } finally {
      setStarting(false);
    }
  }, [starting, running, load, pushToast]);

  const toggleScheduler = useCallback(async () => {
    if (toggling) return;
    setToggling(true);
    const action = sched.paused ? "resume" : "pause";
    try {
      await fetchJson(`/api/pipeline/scheduler/${action}`, { method: "POST" });
      pushToast("info",
        action === "pause" ? "Automation paused" : "Automation resumed",
        action === "pause"
          ? "No new data will be fetched until you resume. The dashboard keeps showing the last good data."
          : `Fresh data will be fetched every ${intervalLabel(sched.interval_seconds)} again.`);
      await load();
    } catch {
      pushToast("error", "Could not change automation",
        "Something went wrong — automation is unchanged and the dashboard is showing the last good data.");
    } finally {
      setToggling(false);
    }
  }, [toggling, sched.paused, sched.interval_seconds, load, pushToast]);

  /* ---------------- filtering / sorting (instant, client-side) ----- */
  const continentCounts = useMemo(() => {
    const counts = new Map<string, number>();
    for (const s of stations) counts.set(s.continent, (counts.get(s.continent) || 0) + 1);
    return counts;
  }, [stations]);
  const countryOptions = useMemo(() => {
    const set = new Map<string, number>();
    for (const s of stations) {
      if (continent !== "All" && s.continent !== continent) continue;
      if (s.country) set.set(s.country, (set.get(s.country) || 0) + 1);
    }
    return [...set.entries()].sort((a, b) => a[0].localeCompare(b[0]));
  }, [stations, continent]);

  const visible = useMemo(() => {
    const q = search.trim().toLowerCase();
    const filtered = stations.filter((s) => {
      if (continent !== "All" && s.continent !== continent) return false;
      if (country && s.country !== country) return false;
      if (!q) return true;
      const hay = foldText(
        `${s.name} ${s.name_original || ""} ${s.river} ${s.catchment} ` +
        `${s.town || ""} ${s.region || ""} ${s.country} ${s.continent} ` +
        `${isModelled(s) ? "modelled discharge glofas" : ""}`);
      return hay.includes(foldText(q));
    });
    const num = (v: any) => (v === null || v === undefined || Number.isNaN(Number(v)) ? -Infinity : Number(v));
    const sorted = [...filtered];
    if (sort === "danger")
      sorted.sort((a, b) => statusOf(a).rank - statusOf(b).rank || num(b.rise_m_per_h) - num(a.rise_m_per_h));
    else if (sort === "rise") sorted.sort((a, b) => num(b.rise_m_per_h) - num(a.rise_m_per_h));
    else if (sort === "rain") sorted.sort((a, b) => num(b.rain_24h_mm) - num(a.rain_24h_mm));
    else sorted.sort((a, b) => String(a.name).localeCompare(String(b.name)));
    return sorted;
  }, [stations, search, continent, country, sort]);

  const filtersActive = search.trim() !== "" || continent !== "All" || country !== "";
  const clearFilters = () => { setSearch(""); setContinent("All"); setCountry(""); };
  const pickContinent = (c: string) => {
    setContinent(c);
    if (country && c !== "All" &&
        !stations.some((s) => s.continent === c && s.country === country)) setCountry("");
  };
  const scrollToDetail = useCallback((id: string) => {
    selectStation(id);
    window.setTimeout(() => {
      const el = viewRef.current === "map" ? mapDetailRef.current : gaugesDetailRef.current;
      el?.scrollIntoView({ behavior: REDUCED_MOTION() ? "auto" : "smooth", block: "start" });
    }, 60);
  }, [selectStation]);
  const onHover = useCallback((id: string | null) => setHoverId(id), []);

  const countriesCount = overview?.countries?.length ??
    new Set(stations.map((s) => s.country).filter(Boolean)).size;
  const continentsCount = new Set(stations.map((s) => s.continent).filter(Boolean)).size;
  const schedLastError = plainMessage(sched.last_error, "");
  const schedLastMessage = plainMessage(sched.last_message, "");

  const navItems: { v: View; icon: ReactNode; label: string }[] = [
    { v: "map", icon: <Globe2 size={19} />, label: "World map" },
    { v: "gauges", icon: <ListOrdered size={19} />, label: "Gauges" },
    { v: "alerts", icon: <Bell size={19} />, label: `Alerts${alerts.length ? ` (${alerts.length})` : ""}` },
    { v: "pipeline", icon: <Database size={19} />, label: "Pipeline" },
  ];
  const runButton = (className = "") => (
    <button type="button" className={`btn btn-primary ${className}`}
      onClick={runPipeline} disabled={running || starting}
      aria-live="polite">
      <RefreshCw size={17} className={running || starting ? "spin" : ""} />
      {starting ? "Starting…" : running ? "Running…" : "Run pipeline now"}
    </button>
  );
  const retryDetail = useCallback(() => setDetailRetry((n) => n + 1), []);
  const detailPanel = (
    <StationDetail detail={detail} selectedId={selected}
      loadError={detailError} onRetry={retryDetail} />
  );
  const sectionProps = (v: View) => ({
    hidden: view !== v,
    style: view !== v ? { display: "none" as const } : undefined,
    className: enteredViews.has(v) ? undefined : "view-enter",
    "aria-hidden": view !== v || undefined,
    onAnimationEnd: (e: React.AnimationEvent) => {
      if (e.target !== e.currentTarget) return;
      setEnteredViews((prev) => {
        if (prev.has(v)) return prev;
        const next = new Set(prev); next.add(v); return next;
      });
    },
  });

  return (
    <div className="flex min-h-screen w-full">
      {/* ---------- sidebar / icon rail ---------- */}
      <aside className="sticky top-0 hidden h-screen w-64 shrink-0 flex-col gap-2.5 p-4 min-[768px]:flex max-[1100px]:w-[78px] max-[1100px]:items-center"
        style={{ borderRight: "1px solid var(--line)", background: "var(--surface)" }}>
        <div className="flex items-center gap-3 px-1 py-2">
          <span className="grid h-11 w-11 shrink-0 place-items-center rounded-2xl text-white"
            style={{ background: "linear-gradient(135deg,#0369a1,#0d9488)" }}>
            <Waves size={24} />
          </span>
          <span className="max-[1100px]:hidden">
            <span className="block text-lg font-extrabold leading-tight">FloodWatch</span>
            <span className="muted block text-xs">Rivers of the world, live</span>
          </span>
        </div>
        <nav className="flex w-full flex-col gap-2" aria-label="Main">
          {navItems.map(({ v, icon, label }) => (
            <button key={v} type="button" onClick={() => navigate(v, v === "map" || v === "gauges" ? selected : null)}
              aria-current={view === v ? "page" : undefined}
              title={label} aria-label={label}
              className="btn btn-nav w-full justify-start max-[1100px]:justify-center">
              {icon}<span className="max-[1100px]:hidden">{label}</span>
            </button>
          ))}
        </nav>
        <div className="mt-auto flex w-full flex-col gap-3">
          <div className="card p-3.5 text-xs max-[1100px]:hidden">
            <div className="flex items-center gap-2 font-bold">
              <span className="inline-block h-2.5 w-2.5 shrink-0 rounded-full"
                style={{ background: running ? "#d97706" : sched.paused ? "#94a3b8" : "#059669" }} />
              {running ? "Fetching live data…" : sched.paused ? "Automation paused" : "Automation on"}
            </div>
            <p className="muted mt-1.5 leading-relaxed">
              {sched.paused
                ? "Resume to keep data live."
                : <>Next run <Countdown to={sched.next_run_at} /> · every {intervalLabel(sched.interval_seconds)}</>}
            </p>
            {schedLastError ? (
              <p className="mt-1.5 leading-relaxed" style={{ color: "var(--bad)" }}>
                Last run problem: {schedLastError} Showing last good data.
              </p>
            ) : schedLastMessage ? (
              <p className="muted mt-1.5 leading-relaxed">Last run: {schedLastMessage}</p>
            ) : null}
          </div>
          <button type="button" className="btn w-full justify-start max-[1100px]:justify-center"
            onClick={() => setDark(!dark)}
            aria-label={dark ? "Switch to light mode" : "Switch to dark mode"}
            title={dark ? "Light mode" : "Dark mode"}>
            {dark ? <Sun size={19} /> : <Moon size={19} />}
            <span className="max-[1100px]:hidden">{dark ? "Light mode" : "Dark mode"}</span>
          </button>
        </div>
      </aside>

      {/* ---------- main column (generous bottom padding so the last
           gauge row always clears the viewport bottom) ---------- */}
      <main className="min-w-0 flex-1 px-4 pb-28 pt-5 sm:px-6 lg:px-8">
        {/* mobile top bar */}
        <div className="sticky top-0 z-40 -mx-4 mb-4 px-4 py-2.5 backdrop-blur-md sm:-mx-6 sm:px-6 min-[768px]:hidden"
          style={{ background: "color-mix(in srgb, var(--surface) 88%, transparent)", borderBottom: "1px solid var(--line)" }}>
          <div className="flex items-center gap-2">
            <span className="flex shrink-0 items-center gap-2 font-extrabold">
              <span className="grid h-9 w-9 place-items-center rounded-xl text-white"
                style={{ background: "linear-gradient(135deg,#0369a1,#0d9488)" }}>
                <Waves size={19} />
              </span>
              FloodWatch
            </span>
            <button type="button" className="btn ml-auto !min-h-0 !p-2.5"
              onClick={() => setDark(!dark)}
              aria-label={dark ? "Switch to light mode" : "Switch to dark mode"}>
              {dark ? <Sun size={18} /> : <Moon size={18} />}
            </button>
          </div>
          <nav className="mt-2.5 flex flex-wrap gap-2" aria-label="Main">
            {navItems.map(({ v, icon, label }) => (
              <button key={v} type="button" className="chip flex-1 justify-center"
                aria-pressed={view === v} aria-current={view === v ? "page" : undefined}
                onClick={() => navigate(v, v === "map" || v === "gauges" ? selected : null)}>
                {icon}<span>{v === "map" ? "Map" : label}</span>
              </button>
            ))}
          </nav>
        </div>

        <header className="anim-in mb-5 flex flex-wrap items-end justify-between gap-4">
          <div className="min-w-0">
            <h1 className="text-[26px] font-extrabold leading-tight tracking-tight sm:text-4xl">
              Which rivers are rising,{" "}
              <span style={{ color: "var(--accent)" }}>where, and how fast?</span>
            </h1>
            <p className="muted mt-1.5 max-w-3xl leading-relaxed">
              Live raw gauge data from {countriesCount || "—"} countries
              {continentsCount ? ` across ${continentsCount} continents` : ""},
              cleaned through a production pipeline and updated automatically
              {overview?.newest_reading ? <> · newest reading <Ago ts={overview.newest_reading} /></> : ""}.
            </p>
          </div>
          <div className="flex w-full flex-wrap gap-2 sm:w-auto">
            <button type="button" className="btn flex-1 sm:flex-none"
              onClick={toggleScheduler} disabled={toggling}>
              {sched.paused ? <Play size={17} /> : <Pause size={17} />}
              {toggling ? "Working…" : sched.paused ? "Resume automation" : "Pause automation"}
            </button>
            {runButton("flex-1 sm:flex-none")}
          </div>
        </header>

        {overview?.sample_mode && (
          <p className="mb-5 flex items-start gap-2.5 rounded-2xl px-4 py-3 text-sm"
            style={{ background: "var(--info-bg)", border: "1px solid var(--line)" }}>
            <Info size={18} className="mt-0.5 shrink-0" style={{ color: "var(--accent)" }} />
            <span>
              <strong>Sample data for now.</strong> You are seeing the shipped
              sample until the first live run lands — automation replaces it
              automatically, or press “Run pipeline now”.
            </span>
          </p>
        )}

        {loading ? (
          <div aria-busy="true" aria-label="Loading FloodWatch">
            <div className="grid grid-cols-2 gap-4 xl:grid-cols-4">
              {[0, 1, 2, 3].map((i) => <div key={i} className="skeleton" />)}
            </div>
            <div className="skeleton skeleton-map mt-5" />
            <p className="muted mt-3 text-sm">Loading river gauges…</p>
          </div>
        ) : loadFailed ? (
          <div className="card mx-auto max-w-xl p-8 text-center">
            <AlertTriangle className="mx-auto mb-3" color="var(--warn)" size={34} />
            <h2 className="text-lg font-bold">FloodWatch could not load its data</h2>
            <p className="muted mt-2 leading-relaxed">
              The dashboard could not reach its own data service. Check that the
              FloodWatch backend is running, then try again.
            </p>
            <button type="button" className="btn btn-primary mt-5"
              onClick={() => { setLoading(true); load(); }}>
              <RefreshCw size={17} /> Try again
            </button>
          </div>
        ) : (
          <>
            {/* KPIs */}
            <section className="mb-5 grid grid-cols-2 gap-3 sm:gap-4 xl:grid-cols-4" aria-label="Key numbers">
              {[
                { icon: <Gauge size={18} />, label: "Gauges watched", value: overview?.stations ?? stations.length, sub: continentsCount ? `${continentsCount} continents` : "" },
                { icon: <Globe2 size={18} />, label: "Countries", value: countriesCount, sub: "live sources" },
                { icon: <Activity size={18} />, label: "Clean readings stored", value: overview?.readings ?? 0, sub: "quality-checked" },
                { icon: <Bell size={18} />, label: "Active alerts", value: overview?.active_alerts ?? alerts.length, sub: alerts.length ? "need attention" : "all clear" },
              ].map((k) => (
                <div key={k.label} className="card card-hover min-w-0 p-4">
                  <div className="flex items-center gap-2 text-[13px] font-bold sm:text-sm"
                    style={{ color: "var(--accent)" }}>
                    {k.icon}<span className="min-w-0 break-words">{k.label}</span>
                  </div>
                  <div className="mt-1 text-3xl font-extrabold tabular-nums">
                    <CountUp value={Number(k.value) || 0} />
                  </div>
                  {k.sub && <div className="muted text-xs">{k.sub}</div>}
                </div>
              ))}
            </section>

            {/* Filters — instant, client-side; only where they apply */}
            {(view === "map" || view === "gauges") && (
              <section className="card mb-5 flex flex-col gap-3 p-4" aria-label="Gauge filters">
                <div className="flex flex-wrap items-center gap-2" role="group" aria-label="Continent">
                  {CONTINENTS.map((c) => (
                    <button key={c} type="button" className="chip" aria-pressed={continent === c}
                      onClick={() => pickContinent(c)}>
                      {c}
                      <span className="chip-count">
                        {c === "All" ? stations.length : continentCounts.get(c) || 0}
                      </span>
                    </button>
                  ))}
                  {filtersActive && (
                    <button type="button" className="chip" onClick={clearFilters}>
                      <X size={14} /> Clear filters
                    </button>
                  )}
                </div>
                <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
                  <label className="relative block min-w-0">
                    <Search size={17} className="pointer-events-none absolute left-3 top-1/2 -translate-y-1/2 opacity-60" />
                    <input ref={searchRef} className="input !pl-9 !pr-9"
                      placeholder="Search river, gauge or country…  ( / )"
                      value={search} aria-label="Search gauges"
                      onChange={(e) => setSearch(e.target.value)}
                      onKeyDown={(e) => { if (e.key === "Escape") setSearch(""); }} />
                    {search && (
                      <button type="button" aria-label="Clear search"
                        className="absolute right-2 top-1/2 grid h-7 w-7 -translate-y-1/2 place-items-center rounded-full"
                        style={{ background: "var(--surface-3)", color: "var(--muted)" }}
                        onClick={() => setSearch("")}>
                        <X size={14} />
                      </button>
                    )}
                  </label>
                  <select className="select" value={country} aria-label="Country"
                    onChange={(e) => setCountry(e.target.value)}>
                    <option value="">All countries</option>
                    {countryOptions.map(([c, n]) => (
                      <option key={c} value={c}>{c} ({n})</option>
                    ))}
                  </select>
                  <select className="select" value={sort} aria-label="Sort gauges"
                    onChange={(e) => setSort(e.target.value as SortKey)}>
                    <option value="danger">Sort: most dangerous first</option>
                    <option value="rise">Sort: fastest rising</option>
                    <option value="rain">Sort: most rain (24h)</option>
                    <option value="name">Sort: name</option>
                  </select>
                </div>
                <p className="muted text-xs" role="status">
                  Showing <strong style={{ color: "var(--ink)" }}>{visible.length}</strong> of{" "}
                  {stations.length} gauges
                  {continent !== "All" ? ` in ${continent}` : ""}
                  {country ? ` · ${country}` : ""}
                  {search.trim() ? ` matching “${search.trim()}”` : ""}.
                </p>
              </section>
            )}

            {/* ---------- MAP VIEW (kept mounted: zoom/pan survive) --- */}
            <section {...sectionProps("map")}>
              <div className="grid grid-cols-1 items-start gap-5 min-[1200px]:grid-cols-[minmax(0,1fr)_400px]">
                <div className="flex min-w-0 flex-col gap-5">
                  <div className="card p-4 sm:p-5">
                    <h2 className="mb-3 flex flex-wrap items-center gap-x-2 gap-y-1 text-lg font-bold">
                      <Globe2 size={20} /> World river gauges
                      <span className="muted text-sm font-normal">
                        {visible.length} shown · click a marker for its chart
                      </span>
                      {selected && (
                        <button type="button"
                          className="btn ml-auto !min-h-0 !px-3 !py-1.5 text-xs min-[1200px]:hidden"
                          onClick={() => scrollToDetail(selected)}>
                          View chart ↓
                        </button>
                      )}
                    </h2>
                    <WorldMap stations={visible} selected={selected} hoverId={hoverId}
                      onSelect={selectStation} onHover={onHover} />
                  </div>
                  <MapStationList stations={visible} selected={selected} hoverId={hoverId}
                    onSelect={selectStation} onHover={onHover} />
                </div>
                <div ref={mapDetailRef} className="detail-sticky nice-scroll min-w-0 scroll-mt-4">
                  {view === "map" && detailPanel}
                </div>
              </div>
            </section>

            {/* ---------- GAUGES VIEW ---------------------------------- */}
            <section {...sectionProps("gauges")}>
              <div className="grid grid-cols-1 items-start gap-5 min-[1200px]:grid-cols-[minmax(0,1fr)_400px]">
                <div className="min-w-0">
                  <div className="mb-3 flex flex-wrap items-center gap-2">
                    <h2 className="flex items-center gap-2 text-lg font-bold">
                      <ListOrdered size={20} /> Gauges
                      <span className="muted text-sm font-normal">{visible.length} shown</span>
                    </h2>
                    <div className="ml-auto flex gap-1 rounded-full p-1"
                      style={{ background: "var(--surface-2)", border: "1px solid var(--line)" }}
                      role="group" aria-label="Gauge layout">
                      <button type="button" className="chip !min-h-0 !border-0 !py-1.5"
                        aria-pressed={layout === "cards"} onClick={() => setLayout("cards")}>
                        <LayoutGrid size={15} /> Cards
                      </button>
                      <button type="button" className="chip !min-h-0 !border-0 !py-1.5"
                        aria-pressed={layout === "list"} onClick={() => setLayout("list")}>
                        <List size={15} /> List
                      </button>
                    </div>
                  </div>
                  {visible.length === 0 ? (
                    <div className="card p-8 text-center">
                      <MapPin className="mx-auto mb-2 opacity-50" size={28} />
                      <p className="font-semibold">No gauges match those filters.</p>
                      <p className="muted mt-1 text-sm">
                        Try a wider search — or clear the filters to see every gauge again.
                      </p>
                      {filtersActive && (
                        <button type="button" className="btn mt-4" onClick={clearFilters}>
                          <X size={16} /> Clear filters
                        </button>
                      )}
                    </div>
                  ) : layout === "cards" ? (
                    <div className="grid grid-cols-1 items-stretch gap-4 md:grid-cols-2 min-[1700px]:grid-cols-3">
                      {visible.map((s) => (
                        <GaugeCard key={s.station_id} s={s}
                          selected={selected === s.station_id}
                          hovered={hoverId === s.station_id}
                          onSelect={selectStation} onHover={onHover}
                          onChart={scrollToDetail} />
                      ))}
                    </div>
                  ) : (
                    <div className="card gauge-list-card overflow-hidden">
                      <div className="muted gauge-grid px-4 py-2.5 text-[11px] font-bold uppercase tracking-wide"
                        style={{ borderBottom: "1px solid var(--line)", background: "var(--surface-2)" }}
                        aria-hidden="true">
                        <span>Gauge</span>
                        <span className="col-country">Place</span>
                        <span className="col-value text-center">Level / discharge</span>
                        <span className="col-change text-center">Change 24h</span>
                        <span className="col-rise text-center">Rise rate</span>
                        <span className="col-rain text-center">Rain 24h</span>
                        <span className="col-latest text-center">Latest</span>
                        <span className="text-center">Status</span>
                      </div>
                      <div className="divide-y divide-[color:var(--line)]">
                        {visible.map((s) => (
                          <GaugeRow key={s.station_id} s={s}
                            selected={selected === s.station_id}
                            hovered={hoverId === s.station_id}
                            onSelect={selectStation} onHover={onHover} />
                        ))}
                      </div>
                    </div>
                  )}
                </div>
                <div ref={gaugesDetailRef} className="detail-sticky nice-scroll min-w-0 scroll-mt-4">
                  {view === "gauges" && detailPanel}
                </div>
              </div>
            </section>

            {/* ---------- ALERTS VIEW ---------------------------------- */}
            <section {...sectionProps("alerts")}>
              <div className="card p-5">
                <h2 className="mb-4 flex items-center gap-2 text-lg font-bold">
                  <Bell size={20} /> Active alerts
                  {alerts.length > 0 && (
                    <span className="badge bg-red-700 text-white">{alerts.length}</span>
                  )}
                </h2>
                {alerts.length === 0 ? (
                  <p className="muted flex flex-wrap items-center gap-2 leading-relaxed">
                    <CheckCircle2 size={19} color="var(--ok)" />
                    No active alerts. Rivers are behaving — automation keeps
                    watching every {intervalLabel(sched.interval_seconds)}.
                  </p>
                ) : (
                  <ul className="flex flex-col gap-3">
                    {alerts.map((a, i) => {
                      const severe = /severe|extreme|danger/i.test(String(a.severity || ""));
                      const body = (
                        <>
                          <AlertTriangle className="alert-icon mt-0.5 shrink-0"
                            color={severe ? "var(--bad)" : "var(--warn)"} />
                          <span className="alert-msg block font-semibold break-words">
                            {plainMessage(a.message, "A gauge needs attention.")}
                          </span>
                          <span className="alert-meta muted block text-xs leading-relaxed">
                            {[a.station_name, a.river, a.country].filter(Boolean).join(" · ")}
                            <span className="block">
                              first seen <Ago ts={a.first_seen} /> · still active{" "}
                              <Ago ts={a.last_seen} />
                              {a.station_id ? " · tap to open this gauge" : ""}
                            </span>
                          </span>
                          <span className="badge alert-badge min-w-[86px] justify-center self-start"
                            style={{
                              background: severe ? "var(--bad-bg)" : "var(--warn-bg)",
                              color: severe ? "var(--bad-ink)" : "var(--warn-ink)",
                            }}>
                            {a.severity || "Alert"}
                          </span>
                        </>
                      );
                      const cls = "alert-row w-full rounded-xl p-3.5 text-left";
                      const style = {
                        background: severe ? "var(--bad-bg)" : "var(--surface-2)",
                        border: "1px solid var(--line)",
                      };
                      return (
                        <li key={a.id ?? i}>
                          {a.station_id ? (
                            <button type="button" className={`${cls} list-row`} style={style}
                              onClick={() => navigate("gauges", a.station_id)}>
                              {body}
                            </button>
                          ) : (
                            <div className={cls} style={style}>{body}</div>
                          )}
                        </li>
                      );
                    })}
                  </ul>
                )}
              </div>
            </section>

            {/* ---------- PIPELINE VIEW -------------------------------- */}
            <section {...sectionProps("pipeline")}>
              <PipelineView pipeline={pipeline} overview={overview} sched={sched}
                running={running} starting={starting} toggling={toggling}
                onToggleScheduler={toggleScheduler} onRun={runPipeline} />
            </section>

            <footer className="muted mt-8 flex flex-col gap-1.5 border-t pt-5 text-xs leading-relaxed"
              style={{ borderColor: "var(--line)" }}>
              <p>{plainMessage(overview?.safety_note,
                "For awareness only — always follow official local flood warnings and emergency guidance.")}</p>
              <p>
                {plainMessage(overview?.threshold_note,
                  "Warning and danger levels are shown only where the source publishes them; reference highs are context, not official flood thresholds.")}{" "}
                Sources are attributed per gauge; rainfall by Open-Meteo.
                Modelled discharge (GloFAS) is labelled wherever it appears.
                Dashboard auto-refreshes every 15 seconds.
              </p>
            </footer>
          </>
        )}
      </main>

      {/* back to top */}
      {showTop && (
        <button type="button" aria-label="Back to top"
          className="map-control-btn fixed bottom-5 left-5 z-50 !h-11 !w-11 !rounded-full"
          onClick={() => window.scrollTo({ top: 0, behavior: REDUCED_MOTION() ? "auto" : "smooth" })}>
          <ArrowUp size={19} />
        </button>
      )}

      {/* toasts */}
      <div className="toast-stack" aria-live="polite">
        {toasts.map((t) => (
          <div key={t.id} className={`toast toast-${t.kind}`}
            role={t.kind === "error" ? "alert" : "status"}>
            <span className="mt-0.5 shrink-0">
              {t.kind === "success" && <CheckCircle2 size={20} color="var(--ok)" />}
              {t.kind === "info" && <Info size={20} color="var(--accent)" />}
              {t.kind === "warning" && <AlertTriangle size={20} color="var(--warn)" />}
              {t.kind === "error" && <XCircle size={20} color="var(--bad)" />}
            </span>
            <span className="min-w-0 flex-1">
              <span className="block font-bold leading-snug">{t.title}</span>
              <span className="muted mt-0.5 block text-sm leading-snug">{t.message}</span>
            </span>
            <button type="button" className="toast-close" aria-label="Dismiss message"
              onClick={() => dismissToast(t.id)}>
              <X size={15} />
            </button>
          </div>
        ))}
      </div>
    </div>
  );
}
