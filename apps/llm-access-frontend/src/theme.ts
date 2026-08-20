import { useCallback, useEffect, useState } from "react";
import { flushSync } from "react-dom";

export type Theme = "system" | "light" | "dark";
export type ThemeOrigin =
  | Pick<MouseEvent, "clientX" | "clientY">
  | HTMLElement
  | null
  | undefined;

const KEY = "ai-review-theme";
const RIPPLE_MS = 620;
const RIPPLE_EASE = "cubic-bezier(0.16, 1, 0.3, 1)";
const media = () => window.matchMedia("(prefers-color-scheme: dark)");

let switching = false;

export function getStoredTheme(): Theme {
  const v = localStorage.getItem(KEY);
  return v === "light" || v === "dark" || v === "system" ? v : "system";
}

export function resolvedTheme(theme: Theme): "light" | "dark" {
  return theme === "system" ? (media().matches ? "dark" : "light") : theme;
}

export function applyTheme(theme: Theme): void {
  const root = document.documentElement;
  const resolved = resolvedTheme(theme);
  root.classList.toggle("dark", resolved === "dark");
  root.classList.toggle("light", resolved === "light");
  root.style.colorScheme = resolved;
}

function originPoint(origin?: ThemeOrigin): { x: number; y: number } {
  if (origin instanceof HTMLElement) {
    const rect = origin.getBoundingClientRect();
    return { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 };
  }
  if (origin && typeof origin === "object" && "clientX" in origin) {
    return { x: origin.clientX, y: origin.clientY };
  }
  return { x: Math.max(window.innerWidth - 40, 0), y: 24 };
}

function rippleRadius(x: number, y: number): number {
  return Math.hypot(Math.max(x, window.innerWidth - x), Math.max(y, window.innerHeight - y));
}

function prefersReducedMotion(): boolean {
  return window.matchMedia("(prefers-reduced-motion: reduce)").matches;
}

function clearRippleClones(): void {
  document.querySelectorAll(".theme-ripple-clone").forEach((node) => node.remove());
}

function applyThemeNow(theme: Theme, commit: () => void): void {
  applyTheme(theme);
  commit();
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

function afterPaint(callback: () => void): void {
  requestAnimationFrame(() => {
    requestAnimationFrame(callback);
  });
}

function applyThemeWithRipple(theme: Theme, origin: ThemeOrigin, commit: () => void): void {
  const next = resolvedTheme(theme);
  const current = document.documentElement.classList.contains("dark") ? "dark" : "light";
  if (current === next || prefersReducedMotion()) {
    applyThemeNow(theme, commit);
    return;
  }

  const host = document.getElementById("root");
  if (!host) {
    applyThemeNow(theme, commit);
    return;
  }

  const { x, y } = originPoint(origin);
  const radius = rippleRadius(x, y);
  clearRippleClones();

  const overlay = document.createElement("div");
  overlay.className = `theme-ripple-clone ${next}`;
  overlay.setAttribute("aria-hidden", "true");
  overlay.style.clipPath = `circle(0px at ${x}px ${y}px)`;
  copyBodyType(overlay);

  const clone = host.cloneNode(true) as HTMLElement;
  clone.removeAttribute("id");
  overlay.appendChild(clone);
  const themeIcon = overlay.querySelector(".console-theme-icon");
  if (themeIcon) {
    const icons = themeIcon.querySelectorAll("svg");
    icons.forEach((icon, index) => {
      icon.classList.toggle("active", next === "light" ? index === 0 : index === 1);
    });
  }
  document.body.appendChild(overlay);

  switching = true;
  let finished = false;
  const finish = () => {
    if (finished) return;
    finished = true;
    const root = document.documentElement;
    root.classList.add("theme-ripple-settling");
    applyThemeNow(theme, commit);
    afterPaint(() => {
      overlay.remove();
      afterPaint(() => {
        root.classList.remove("theme-ripple-settling");
        switching = false;
      });
    });
  };

  const start = () => {
    overlay.style.transition = `clip-path ${RIPPLE_MS}ms ${RIPPLE_EASE}`;
    overlay.style.clipPath = `circle(${radius}px at ${x}px ${y}px)`;
  };

  overlay.addEventListener(
    "transitionend",
    (event) => {
      if (event.target === overlay && event.propertyName === "clip-path") finish();
    },
    { once: true },
  );
  window.setTimeout(finish, RIPPLE_MS + 120);

  requestAnimationFrame(() => {
    void overlay.offsetWidth;
    requestAnimationFrame(start);
  });
}

/** Apply the stored theme and keep following the system when set to "system". */
export function initTheme(): void {
  applyTheme(getStoredTheme());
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
    if (switching) return;
    localStorage.setItem(KEY, next);
    applyThemeWithRipple(next, origin, () => {
      flushSync(() => set(next));
    });
  }, []);
  return [theme, change, theme === "system" ? systemTheme : theme] as const;
}
