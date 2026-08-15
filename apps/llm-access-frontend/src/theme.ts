import { useCallback, useState } from "react";

export type Theme = "system" | "light" | "dark";

const KEY = "ai-review-theme";
const media = () => window.matchMedia("(prefers-color-scheme: dark)");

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
  const change = useCallback((next: Theme) => {
    localStorage.setItem(KEY, next);
    applyTheme(next);
    set(next);
  }, []);
  return [theme, change] as const;
}
