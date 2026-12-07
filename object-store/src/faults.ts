/**
 * Local fault-injection fixture for tests only.
 *
 * Enabled solely when the FAULT_INJECTION=1 environment variable is set, so a
 * production deployment never exposes these gates. It lets a test suspend a
 * download inside the server's streaming loop (while the download keeps its
 * segment files held open) and later resume or abort it, deterministically and
 * independently of TCP buffer sizes.
 */
interface HoldGate {
  /** resolves when the test resumes; rejects when the test aborts */
  promise: Promise<void>;
  resume: () => void;
  abort: () => void;
  settled: boolean;
}

const gates = new Map<string, HoldGate>();

export function faultInjectionEnabled(): boolean {
  return process.env.FAULT_INJECTION === "1";
}

function gate(token: string): HoldGate {
  let g = gates.get(token);
  if (!g) {
    let resume!: () => void;
    let abort!: () => void;
    const promise = new Promise<void>((res, rej) => {
      resume = res;
      abort = () => rej(new Error("download aborted by fault fixture"));
    });
    g = {
      promise,
      resume: () => {
        if (g!.settled) return;
        g!.settled = true;
        resume();
        gates.delete(token);
      },
      abort: () => {
        if (g!.settled) return;
        g!.settled = true;
        abort();
        gates.delete(token);
      },
      settled: false
    };
    gates.set(token, g);
  }
  return g;
}

/**
 * Called from the download loop. If the request carries hold/afterBytes, block
 * once the given number of bytes has been flushed.
 */
export async function maybeHold(
  holdToken: string | null,
  afterBytes: number,
  bytesFlushed: () => number,
  alreadyHeld: { value: boolean }
): Promise<void> {
  if (!faultInjectionEnabled() || !holdToken) return;
  if (!alreadyHeld.value && bytesFlushed() >= afterBytes) {
    alreadyHeld.value = true;
    await gate(holdToken).promise;
  }
}

export function resumeHold(token: string): boolean {
  const g = gates.get(token);
  if (!g) return false;
  g.resume();
  return true;
}

export function abortHold(token: string): boolean {
  const g = gates.get(token);
  if (!g) return false;
  g.abort();
  return true;
}
