import { Queue, tick } from './queue.mjs';

const queue = new Queue(process.env.RETRYBENCH_DB ?? 'retrybench.db', {
  leaseMs: Number(process.env.RETRYBENCH_LEASE_MS ?? 1500),
});
const run = () => tick(queue,() => {
  if (process.argv.includes('--crash-after-receipt')) process.exit(70);
});
if (process.argv.includes('--once')) {
  try { run(); } finally { queue.close(); }
} else {
  const timer = setInterval(run,75);
  const stop = () => { clearInterval(timer); queue.close(); };
  process.once('SIGINT',stop);
  process.once('SIGTERM',stop);
}

