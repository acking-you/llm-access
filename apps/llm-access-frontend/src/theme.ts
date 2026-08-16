import { useCallback, useEffect, useState } from "react";

export type Theme = "system" | "light" | "dark";

const KEY = "ai-review-theme";
const media = () => window.matchMedia("(prefers-color-scheme: dark)");
let transitionTimer: number | undefined;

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

function applyThemeWithTransition(theme: Theme): void {
  const root = document.documentElement;
  const reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  if (reducedMotion) {
    applyTheme(theme);
    return;
  }

  window.clearTimeout(transitionTimer);
  root.classList.add("theme-transitioning");
  void root.offsetWidth;
  applyTheme(theme);
  transitionTimer = window.setTimeout(() => root.classList.remove("theme-transitioning"), 320);
}

/** Apply the stored theme and keep following the system when set to "system". */
export function initTheme(): void {
  applyTheme(getStoredTheme());
  media().addEventListener("change", () => {
    if (getStoredTheme() === "system") applyTheme("system");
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

  const change = useCallback((next: Theme) => {
    localStorage.setItem(KEY, next);
    applyThemeWithTransition(next);
    set(next);
  }, []);
  return [theme, change, theme === "system" ? systemTheme : theme] as const;
}
