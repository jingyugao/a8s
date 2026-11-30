import { Console } from 'node:console';
import { Writable } from 'node:stream';

// The parent reads stdout as NDJSON. SDK diagnostics can contain provider data.
const discard = new Writable({ write(_chunk, _encoding, done) { done(); } });
globalThis.console = new Console({ stdout: discard, stderr: discard });

let orphanDeadline: NodeJS.Timeout | undefined;
const onOrphaned = () => {
  // Give in-flight Box requests time to confirm cancellation before exiting.
  orphanDeadline ??= setTimeout(() => process.exit(1), 25_000).unref();
};
process.stdin.once('end', onOrphaned);
process.stdin.once('error', onOrphaned);
process.stdout.once('error', onOrphaned);

async function main() {
  const { runDurablePipe } = await import('./durable.ts');
  const { configuredModel, piSessionFactory } = await import('./pi-session.ts');
  const apiKey = process.env.A8S_MODEL_API_KEY;
  await runDurablePipe(process.stdin, process.stdout, piSessionFactory(() => configuredModel(process.env)), apiKey ? [apiKey] : []);
}

void main().catch(() => {
  process.stderr.write('Durable Pi worker protocol failed\n');
  process.exitCode = 1;
}).finally(() => {
  clearTimeout(orphanDeadline);
  process.stdin.destroy();
});
