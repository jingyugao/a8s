import { execFile, spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { chmod, chown, mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { sha256, type Version } from '../src/protocol.ts';

type Cleanup = (task: () => Promise<void>) => void;
const repo = fileURLToPath(new URL('../../../', import.meta.url));
const logLimit = 4096;
const digestOf = (data: string) => `sha256:${sha256(data)}`;

export async function within<T>(promise: Promise<T>, ms: number, message: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(message)), ms);
    })]);
  } finally { clearTimeout(timer); }
}

export async function startLocalBox(dir: string, workspaceId: string, cleanup: Cleanup) {
  const binary = join(dir, 'a8s-box');
  const env: NodeJS.ProcessEnv = { GOENV: 'off', GOWORK: 'off', GOTOOLCHAIN: 'local', GOPROXY: 'off', GOSUMDB: 'off', CGO_ENABLED: '0' };
  // Use the caller's Go caches without passing through model/Box credentials.
  for (const key of ['PATH', 'HOME', 'GOPATH', 'GOCACHE', 'GOMODCACHE']) env[key] = process.env[key];
  await new Promise<void>((resolve, reject) => {
    execFile('go', ['build', '-buildvcs=false', '-o', binary, './cmd/a8s-box'], {
      cwd: repo, env, timeout: 120_000, killSignal: 'SIGKILL', maxBuffer: 32 * 1024,
    }, (err, _stdout, stderr) => {
      if (err) reject(new Error(`local Go Box build failed (${err.code ?? err.signal}): ${stderr.slice(0, logLimit)}`));
      else resolve();
    });
  });

  const workRoot = join(dir, 'box-work');
  const contentRoot = join(dir, 'box-content');
  const stateRoot = join(dir, 'box-state');
  await mkdir(workRoot, { mode: 0o700 });
  await mkdir(contentRoot, { mode: 0o755 });
  await mkdir(stateRoot, { mode: 0o700 });
  const args = ['--listen', '127.0.0.1:0', '--workspace-id', workspaceId, '--work-root', workRoot,
    '--content-root', contentRoot, '--state-root', stateRoot, '--max-output-bytes', '4096'];
  if (process.geteuid?.() === 0) {
    args.push('--child-uid', '65534', '--child-gid', '65534');
    await chmod(dir, 0o711);
    await chown(workRoot, 65534, 65534);
  }
  const token = randomBytes(24).toString('hex');
  const child = spawn(binary, args, { env: { A8S_BOX_TOKEN: token }, stdio: ['ignore', 'pipe', 'pipe'] });
  const closed = new Promise<string>((resolve) => child.once('close', (code, signal) => resolve(String(signal ?? code))));
  let spawnError: string | undefined;
  child.on('error', (error: NodeJS.ErrnoException) => { spawnError = error.code; });
  let stdout = '', stderr = '';
  const diagnostic = () => [spawnError, stdout.trim(), stderr.trim()].filter(Boolean).join('; ').replaceAll(token, '[redacted]');
  child.stderr.setEncoding('utf8').on('data', (text: string) => { stderr = (stderr + text).slice(0, logLimit); });
  const listening = new Promise<string>((resolve) => {
    child.stdout.setEncoding('utf8').on('data', (text: string) => {
      stdout = (stdout + text).slice(0, logLimit);
      const match = /^a8s-box listening on (127\.0\.0\.1:[1-9]\d*)\n/.exec(stdout);
      if (match) resolve(`http://${match[1]}`);
    });
  });
  cleanup(async () => {
    child.kill('SIGTERM');
    let status: string;
    try {
      status = await within(closed, 5000, 'Box did not exit on SIGTERM');
    } catch (error) {
      child.kill('SIGKILL');
      await within(closed, 5000, 'Box did not exit on SIGKILL');
      throw error;
    }
    if (status !== '0') throw new Error(`Box exited (${status}): ${diagnostic()}`);
  });
  const endpoint = await within(Promise.race([listening, closed.then((status) => {
    throw new Error(`Box exited before listening (${status}): ${diagnostic()}`);
  })]), 5000, 'Box did not report its loopback address');
  return { endpoint, token, contentRoot, workRoot, diagnostic };
}

// A local materialization, not an a8s.package/v2 manifest or an OCI digest.
export async function localVersion(id: string, roots: string[], cleanup: Cleanup): Promise<Version> {
  const files = [
    ['AGENTS.md', `Fixture instructions ${id}\n`],
    ['skills/review/SKILL.md', `---\nname: review\ndescription: Review a fixture.\n---\nFixture skill ${id}\n`],
  ];
  const manifest = JSON.stringify({ schemaVersion: 'a8s.box.materialized/v1', files: files.map(([path, body]) => ({
    path, size: Buffer.byteLength(body), mode: 0o444, digest: digestOf(body),
  })) });
  const digest = digestOf(manifest);
  for (const root of roots) {
    const target = join(root, 'versions', digest);
    const dirs = [target, join(target, 'skills'), join(target, 'skills/review')];
    await mkdir(dirs[2], { recursive: true });
    // Restore directory permissions for rm, including when testing as non-root.
    cleanup(async () => { for (const dir of dirs) await chmod(dir, 0o700); });
    for (const [path, body] of [...files, ['a8s-box-version.json', manifest]]) {
      const file = join(target, path);
      await writeFile(file, body);
      await chmod(file, 0o444);
    }
    for (const dir of dirs) await chmod(dir, 0o555);
  }
  return { id, digest, sourcePath: join(roots[0], 'versions', digest) };
}
