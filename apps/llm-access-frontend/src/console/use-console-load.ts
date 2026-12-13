import { useCallback, useEffect, useRef, useState } from "react";

/** Keep only the current page or filter request. Late failures must not
 * replace newer results, even if the response body was already in flight. */
export function useConsoleLoad<T>(
  fetchData: (signal: AbortSignal) => Promise<T>,
  apply: (data: T) => void,
) {
  const pending = useRef<AbortController | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    pending.current?.abort();
    const current = new AbortController();
    pending.current = current;
    setLoading(true);
    setError(null);
    try {
      const result = await fetchData(current.signal);
      if (!current.signal.aborted) apply(result);
    } catch (failure) {
      if (!current.signal.aborted) setError(failure instanceof Error ? failure.message : String(failure));
    } finally {
      if (pending.current === current) {
        pending.current = null;
        setLoading(false);
      }
    }
  }, [fetchData, apply]);

  useEffect(() => {
    void load();
    return () => {
      pending.current?.abort();
      pending.current = null;
    };
  }, [load]);

  return { load, loading, error, setError };
}
