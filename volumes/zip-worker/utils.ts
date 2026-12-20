const MAX_UPLOAD_RETRIES = 3;

const sleep = (ms: number) => new Promise(r => setTimeout(r, ms));

const sanitize = (v: string) =>
  v.replace(/[\/\\?%*:|"<>]/g, "-").slice(0, 100);

async function retry<T>(
  operation: () => Promise<T>,
  retries = MAX_UPLOAD_RETRIES
): Promise<T> {
  let delay = 2000;

  let lastError: unknown;

  for (let i = 0; i < retries; i++) {
    try {
      return await operation();
    } catch (err) {
      lastError = err;

      if (i === retries - 1)
        break;

      console.warn(
        `Retry ${i + 1}/${retries} after ${delay}ms`
      );

      await sleep(delay);

      delay *= 2;
    }
  }

  throw lastError;
}

function throttleAsync<T extends unknown[]>(
  fn: (...args: T) => Promise<void>,
  delay: number
) {
  let lastCall = 0;
  let timeout: NodeJS.Timeout | null = null;
  let lastArgs: T | null = null;
  let inFlight: Promise<void> = Promise.resolve();

  const invoke = () => {
    lastCall = Date.now();
    timeout = null;
    const args = lastArgs;
    lastArgs = null;
    if (args) {
      // Serialize writes and consume the queued arguments once. A final
      // flush waits for every progress write before the worker marks ready.
      inFlight = inFlight.then(() => fn(...args)).catch((error) => {
        console.error("Progress update failed:", error);
      });
    }
  };

  const throttled = (...args: T) => {
    lastArgs = args;
    const now = Date.now();

    if (now - lastCall >= delay) {
      if (timeout) clearTimeout(timeout);
      invoke();
      return;
    }

    if (!timeout) {
      timeout = setTimeout(invoke, delay - (now - lastCall));
    }
  };

  throttled.flush = async () => {
    if (timeout) {
      clearTimeout(timeout);
      timeout = null;
    }
    if (lastArgs) invoke();
    await inFlight;
  };

  return throttled;
}

export {
  sanitize,
  retry,
  throttleAsync,
  sleep,
};