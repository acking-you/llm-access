const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
/** Must stay above llm-access `PROXY_FULL_CHAIN_CHECK_TIMEOUT_SECONDS` (120s). */
export const PROXY_CHECK_TIMEOUT_MS = 130_000;

const pendingRouteRequests = new Set<AbortController>();

interface FetchLifecycleOptions {
  timeoutMs?: number;
  trackRoute?: boolean;
}

export function abortPendingRouteRequests(): void {
  for (const controller of pendingRouteRequests) {
    controller.abort();
  }
  pendingRouteRequests.clear();
}

export function fetchWithLifecycle(
  input: RequestInfo | URL,
  init: RequestInit = {},
  options: FetchLifecycleOptions = {},
): Promise<Response> {
  return fetchAndReadWithLifecycle(input, init, options, async response => response);
}

/** Keep cancellation and the deadline attached until the consumer has
 * finished reading. Headers can arrive long before a large body. */
export async function fetchAndReadWithLifecycle<T>(
  input: RequestInfo | URL,
  init: RequestInit,
  options: FetchLifecycleOptions,
  consume: (response: Response) => Promise<T>,
): Promise<T> {
  const timeoutMs = options.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
  const controller = new AbortController();
  const externalSignal = init.signal;
  let timedOut = false;

  const abortFromExternalSignal = () => controller.abort(externalSignal?.reason);
  if (externalSignal?.aborted) {
    abortFromExternalSignal();
  } else {
    externalSignal?.addEventListener("abort", abortFromExternalSignal, { once: true });
  }

  if (options.trackRoute !== false) {
    pendingRouteRequests.add(controller);
  }

  const timeout = window.setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, timeoutMs);

  try {
    const response = await fetch(input, { ...init, signal: controller.signal });
    return await consume(response);
  } catch (error) {
    if (timedOut) {
      throw new Error(`请求超过 ${Math.ceil(timeoutMs / 1_000)} 秒仍未完成，请重试。`);
    }
    throw error;
  } finally {
    window.clearTimeout(timeout);
    externalSignal?.removeEventListener("abort", abortFromExternalSignal);
    pendingRouteRequests.delete(controller);
  }
}
