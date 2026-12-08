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

/** True while a server-side gate with this token is parked (test polling). */
export function isHoldWaiting(token: string): boolean {
  return gates.has(token);
}

// --- one-shot transition windows used by the stats verification command ------
//
// These gates widen the exact moments the accounting contract is about, so a
// test can call GET /stats while the operation is suspended and then release
// it through the same /__fault/hold/resume route. Each fires at most once per
// server process; both are no-ops unless FAULT_INJECTION=1 and the matching
// token environment variable is set.

let writeExtendConsumed = false;

/**
 * Pause SegmentManager.writeAt after the chunk bytes have been written (the
 * segment file is already extended in the kernel, st_size/fstat see the new
 * length) but before fsync and before the cached length is refreshed.
 * Armed with WRITE_EXTEND_HOLD_TOKEN=<token>.
 */
export async function maybeWriteExtendHold(): Promise<void> {
  const token = process.env.WRITE_EXTEND_HOLD_TOKEN;
  if (!faultInjectionEnabled() || !token || writeExtendConsumed) return;
  writeExtendConsumed = true;
  await gate(token).promise;
}

let manifestRenameConsumed = false;

/**
 * Pause Manifest.persist after manifest.json.tmp has been fully written,
 * fsynced and closed but before the atomic rename replaces manifest.json.
 * `replacingExisting` is true when manifest.json is already present, so the
 * parked instant genuinely contains two manifest files.
 * Armed with MANIFEST_RENAME_HOLD_TOKEN=<token>.
 */
export async function maybeManifestRenameHold(replacingExisting: boolean): Promise<void> {
  const token = process.env.MANIFEST_RENAME_HOLD_TOKEN;
  if (!faultInjectionEnabled() || !token || manifestRenameConsumed || !replacingExisting) return;
  manifestRenameConsumed = true;
  await gate(token).promise;
}
