import { spawn, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';

const IS_WIN = process.platform === 'win32';

/** Detect the pi version by capturing stdout+stderr (platform dependent). */
export async function detectPiVersion(bin: string): Promise<string | null> {
  try {
    const child = IS_WIN
      ? spawn('cmd.exe', ['/c', bin, '--version'], { windowsHide: true })
      : spawn(bin, ['--version'], { windowsHide: true });
    let out = '';
    const dec = new TextDecoder('utf8');
    child.stdout.on('data', (d: Buffer) => (out += dec.decode(d, { stream: true })));
    child.stderr.on('data', (d: Buffer) => (out += dec.decode(d, { stream: true })));
    child.on('error', () => undefined);
    const [code] = await once(child, 'close') as [number | null];
    if (code !== 0) return null; // e.g. cmd.exe "not recognized" text is not a version
    return out.trim() || null;
  } catch {
    return null;
  }
}

/**
 * Spawn a `pi --mode rpc` process. On Windows, pi is a .cmd shim and must be
 * invoked through cmd.exe. JSONL flows on stdout/stdin; stderr is for logs.
 */
export function spawnPiProcess(
  bin: string,
  args: string[],
  workdir: string,
): ChildProcess {
  // Very large sessions (tens of thousands of messages) can push the child
  // past Node's default old-space and die with a native fault (0xC0000005)
  // mid-turn — no JS error, so the abort RPC never acks and the client sees a
  // "request timed out". Raise the heap so big sessions load without OOM.
  const env = {
    ...process.env,
    NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ''} --max-old-space-size=4096`.trim(),
  };
  if (IS_WIN) {
    return spawn('cmd.exe', ['/c', bin, ...args], { cwd: workdir, windowsHide: true, env });
  }
  return spawn(bin, args, { cwd: workdir, env });
}

/** Kill the complete wrapper/process tree on Windows; child.kill() only kills
 * cmd.exe and can leave pi writing the session file after takeover/delete. */
export function killPiProcess(child: ChildProcess): void {
  if (IS_WIN && child.pid) {
    const killer = spawn('taskkill', ['/PID', String(child.pid), '/T', '/F'], {
      windowsHide: true,
      stdio: 'ignore',
    });
    killer.unref();
  }
  try { child.kill(); } catch { /* already exited */ }
}
