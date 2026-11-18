import { useCallback, useEffect, useState } from "react";
import { flushSync } from "react-dom";

export type Theme = "system" | "light" | "dark";
export type ThemeOrigin =
  | Pick<MouseEvent, "clientX" | "clientY">
  | HTMLElement
  | null
  | undefined;

const KEY = "ai-review-theme";
const RIPPLE_MS = 520;
const RIPPLE_EASE = "cubic-bezier(0.22, 1, 0.36, 1)";
const LIGHT_THEME_COLOR = "#faf9f5";
const DARK_THEME_COLOR = "#141413";
const media = () => window.matchMedia("(prefers-color-scheme: dark)");

interface ActiveRipple {
  runId: number;
  stage: HTMLElement;
  fromDarkRadius: number;
  toDarkRadius: number;
  startTime: number;
  duration: number;
  raf1: number;
  raf2: number;
  timer: number;
}

let runCounter = 0;
let activeRipple: ActiveRipple | null = null;
let mediaBound = false;

export function getStoredTheme(): Theme {
  const v = localStorage.getItem(KEY);
  return v === "light" || v === "dark" || v === "system" ? v : "system";
}

export function resolvedTheme(theme: Theme): "light" | "dark" {
  return theme === "system" ? (media().matches ? "dark" : "light") : theme;
}

function syncThemeColorMeta(resolved: "light" | "dark"): void {
  const color = resolved === "dark" ? DARK_THEME_COLOR : LIGHT_THEME_COLOR;
  const tags = document.querySelectorAll<HTMLMetaElement>('meta[name="theme-color"]');
  tags.forEach((tag) => {
    if (!tag.media) {
      tag.content = color;
    }
  });
  let dynamic = document.querySelector<HTMLMetaElement>('meta[name="theme-color"][data-active-theme]');
  if (!dynamic) {
    dynamic = document.createElement("meta");
    dynamic.name = "theme-color";
    dynamic.setAttribute("data-active-theme", "true");
    document.head.appendChild(dynamic);
  }
  dynamic.content = color;
}

export function applyTheme(theme: Theme): void {
  const root = document.documentElement;
  const resolved = resolvedTheme(theme);
  root.classList.toggle("dark", resolved === "dark");
  root.classList.toggle("light", resolved === "light");
  root.style.colorScheme = resolved;
  syncThemeColorMeta(resolved);
}

function originPoint(origin?: ThemeOrigin): { x: number; y: number } {
  if (origin instanceof HTMLElement) {
    const rect = origin.getBoundingClientRect();
    return { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 };
  }
  if (origin && typeof origin === "object" && "clientX" in origin) {
    const button =
      "currentTarget" in origin && origin.currentTarget instanceof HTMLElement
        ? origin.currentTarget
        : null;
    if (button && origin.clientX === 0 && origin.clientY === 0) {
      const rect = button.getBoundingClientRect();
      return { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 };
    }
    return { x: origin.clientX, y: origin.clientY };
  }
  return { x: Math.max(window.innerWidth - 28, 0), y: 24 };
}

function rippleRadius(x: number, y: number): number {
  return Math.hypot(Math.max(x, window.innerWidth - x), Math.max(y, window.innerHeight - y));
}

function prefersReducedMotion(): boolean {
  return window.matchMedia("(prefers-reduced-motion: reduce)").matches;
}

function clearRippleClones(): void {
  document
    .querySelectorAll(".theme-ripple-stage, .theme-ripple-clone")
    .forEach((node) => node.remove());
}

function currentInFlightDarkRadius(maxRadius: number): number | null {
  if (!activeRipple) return null;
  const elapsed = Math.max(0, performance.now() - activeRipple.startTime);
  const progress = Math.max(0, Math.min(1, elapsed / Math.max(activeRipple.duration, 1)));
  const eased = 1 - Math.pow(1 - progress, 3.2);
  const value =
    activeRipple.fromDarkRadius +
    (activeRipple.toDarkRadius - activeRipple.fromDarkRadius) * eased;
  return Math.max(0, Math.min(maxRadius, value));
}

function cancelActiveRipple(): void {
  if (!activeRipple) {
    clearRippleClones();
    return;
  }
  if (activeRipple.raf1) cancelAnimationFrame(activeRipple.raf1);
  if (activeRipple.raf2) cancelAnimationFrame(activeRipple.raf2);
  if (activeRipple.timer) window.clearTimeout(activeRipple.timer);
  activeRipple.stage.remove();
  activeRipple = null;
  clearRippleClones();
  document.documentElement.classList.remove("theme-ripple-settling");
}

function applyThemeNow(theme: Theme, commit: () => void): void {
  const root = document.documentElement;
  root.classList.add("theme-ripple-settling");
  applyTheme(theme);
  commit();
  requestAnimationFrame(() => {
    root.classList.remove("theme-ripple-settling");
  });
}

function copyBodyType(overlay: HTMLElement): void {
  const from = getComputedStyle(document.body);
  overlay.style.fontFamily = from.fontFamily;
  overlay.style.fontSize = from.fontSize;
  overlay.style.fontWeight = from.fontWeight;
  overlay.style.fontStyle = from.fontStyle;
  overlay.style.lineHeight = from.lineHeight;
  overlay.style.letterSpacing = from.letterSpacing;
  overlay.style.wordSpacing = from.wordSpacing;
  overlay.style.textRendering = from.textRendering;
  overlay.style.setProperty("-webkit-font-smoothing", from.getPropertyValue("-webkit-font-smoothing"));
}

function buildThemeClone(host: HTMLElement, mode: "light" | "dark"): HTMLElement {
  const layer = document.createElement("div");
  layer.className = `theme-ripple-clone ${mode}`;
  layer.setAttribute("aria-hidden", "true");
  copyBodyType(layer);

  const clone = host.cloneNode(true) as HTMLElement;
  clone.removeAttribute("id");
  clone.querySelectorAll("[id]").forEach((el) => el.removeAttribute("id"));
  layer.appendChild(clone);

  const themeIcon = layer.querySelector(".console-theme-icon");
  if (themeIcon) {
    const icons = themeIcon.querySelectorAll("svg");
    icons.forEach((icon, index) => {
      icon.classList.toggle("active", mode === "light" ? index === 0 : index === 1);
    });
  }
  return layer;
}

/**
 * Ripple transition that commits the live DOM + React state synchronously on
 * every click (zero dropped clicks, zero end-of-animation flash) while smoothly
 * expanding ("扩散" light -> dark) or retracting ("回收" dark -> light) from the
 * trigger origin. Rapid consecutive clicks reverse mid-flight cleanly without
 * stalling or leaving orphaned clones.
 */
function applyThemeWithRipple(theme: Theme, origin: ThemeOrigin, commit: () => void): void {
  const next = resolvedTheme(theme);
  const root = document.documentElement;
  const current: "light" | "dark" = root.classList.contains("dark") ? "dark" : "light";

  const { x, y } = originPoint(origin);
  const maxRadius = rippleRadius(x, y);
  const interruptedDarkRadius = currentInFlightDarkRadius(maxRadius);

  if ((current === next && interruptedDarkRadius === null) || prefersReducedMotion()) {
    cancelActiveRipple();
    applyThemeNow(theme, commit);
    return;
  }

  const host = document.getElementById("root");
  if (!host) {
    cancelActiveRipple();
    applyThemeNow(theme, commit);
    return;
  }

  cancelActiveRipple();

  // Capture outgoing visual state before mutating live DOM, then commit live DOM
  // immediately so React state and underlying pixels are already settled.
  let lightUnderlay: HTMLElement | null = null;
  let darkLayer: HTMLElement;

  if (next === "dark") {
    lightUnderlay = buildThemeClone(host, "light");
    root.classList.add("theme-ripple-settling");
    applyTheme(theme);
    commit();
    darkLayer = buildThemeClone(host, "dark");
  } else {
    darkLayer = buildThemeClone(host, "dark");
    root.classList.add("theme-ripple-settling");
    applyTheme(theme);
    commit();
  }

  const fromDarkRadius =
    interruptedDarkRadius !== null
      ? interruptedDarkRadius
      : next === "dark"
        ? 0
        : maxRadius;
  const toDarkRadius = next === "dark" ? maxRadius : 0;
  const distanceRatio = Math.abs(toDarkRadius - fromDarkRadius) / Math.max(maxRadius, 1);
  const duration = Math.max(180, Math.round(RIPPLE_MS * Math.max(0.42, distanceRatio)));

  darkLayer.style.clipPath = `circle(${fromDarkRadius.toFixed(1)}px at ${x}px ${y}px)`;

  const stage = document.createElement("div");
  stage.className = "theme-ripple-stage";
  stage.setAttribute("aria-hidden", "true");
  if (lightUnderlay) {
    stage.appendChild(lightUnderlay);
  }
  stage.appendChild(darkLayer);
  document.body.appendChild(stage);

  const runId = ++runCounter;
  const state: ActiveRipple = {
    runId,
    stage,
    fromDarkRadius,
    toDarkRadius,
    startTime: performance.now(),
    duration,
    raf1: 0,
    raf2: 0,
    timer: 0,
  };
  activeRipple = state;

  let finished = false;
  const finish = () => {
    if (finished) return;
    finished = true;
    if (activeRipple?.runId === runId) {
      if (state.raf1) cancelAnimationFrame(state.raf1);
      if (state.raf2) cancelAnimationFrame(state.raf2);
      if (state.timer) window.clearTimeout(state.timer);
      activeRipple = null;
      root.classList.remove("theme-ripple-settling");
    }
    stage.remove();
  };

  darkLayer.addEventListener(
    "transitionend",
    (event) => {
      if (event.target === darkLayer && event.propertyName === "clip-path") {
        finish();
      }
    },
    { once: true },
  );
  state.timer = window.setTimeout(finish, duration + 90);

  state.raf1 = requestAnimationFrame(() => {
    if (activeRipple?.runId !== runId) return;
    root.classList.remove("theme-ripple-settling");
    void darkLayer.offsetWidth;
    state.raf2 = requestAnimationFrame(() => {
      if (activeRipple?.runId !== runId) return;
      state.startTime = performance.now();
      darkLayer.style.transition = `clip-path ${duration}ms ${RIPPLE_EASE}`;
      darkLayer.style.clipPath = `circle(${toDarkRadius.toFixed(1)}px at ${x}px ${y}px)`;
    });
  });
}

/** Apply the stored theme and keep following the system when set to "system". */
export function initTheme(): void {
  applyTheme(getStoredTheme());
  if (mediaBound) return;
  mediaBound = true;
  media().addEventListener("change", () => {
    if (getStoredTheme() === "system") {
      applyThemeWithRipple("system", undefined, () => undefined);
    }
  });
}

/** React hook: current theme choice + a setter that persists and applies it. */
export function useTheme() {
  const [theme, set] = useState<Theme>(getStoredTheme);
  const [systemTheme, setSystemTheme] = useState<"light" | "dark">(() => resolvedTheme("system"));

  useEffect(() => {
    const query = media();
    const syncSystemTheme = () => setSystemTheme(query.matches ? "dark" : "light");
    query.addEventListener("change", syncSystemTheme);
    return () => query.removeEventListener("change", syncSystemTheme);
  }, []);

  const change = useCallback((next: Theme, origin?: ThemeOrigin) => {
    localStorage.setItem(KEY, next);
    applyThemeWithRipple(next, origin, () => {
      flushSync(() => set(next));
    });
  }, []);
  return [theme, change, theme === "system" ? systemTheme : theme] as const;
}
