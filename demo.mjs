import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { setTimeout as sleep } from 'node:timers/promises';
import { Queue } from './queue.mjs';
import { makeServer } from './server.mjs';

const dir = mkdtempSync(join(tmpdir(),'retrybench-'));
const db = join(dir,'demo.db'), queue = new Queue(db), server = makeServer(queue);
const workerScript = fileURLToPath(new URL('./worker.mjs',import.meta.url));
function worker(crash = false) {
  const check = spawnSync(process.execPath,[workerScript,'--once',...(crash?['--crash-after-receipt']:[])],{
    env: {...process.env,RETRYBENCH_DB:db,RETRYBENCH_LEASE_MS:'1000'},encoding:'utf8',timeout:5000
  });
  if (check.error) throw check.error;
  assert.equal(check.status,crash?70:0,check.stderr);
  return check.status;
}
try {
  await new Promise((resolve,reject) => { server.once('error',reject); server.listen(0,'127.0.0.1',resolve); });
  const base = 'http://127.0.0.1:'+server.address().port;
  const submit = () => fetch(base+'/jobs',{method:'POST',headers:{'Content-Type':'application/json','Idempotency-Key':'demo-receipt-1'},body:JSON.stringify({label:'demo report',failAttempts:1,maxAttempts:2})});
  const initial = await submit(); assert.equal(initial.status,201);
  const { id } = await initial.json();
  const repeat = await submit(); assert.equal(repeat.status,200); assert.equal((await repeat.json()).id,id);
  const show = () => fetch(base+'/jobs/'+id).then(r => r.json());
  console.log('1. Same HTTP request twice → one job ID.');
  worker();
  const retried = await show();
  assert.equal(retried.status,'queued');
  assert.equal(retried.attempts,1);
  assert.equal(retried.events.at(-1).kind,'retry_scheduled');
  console.log('2. Attempt 1 fails → retry scheduled with backoff.');
  await sleep(Math.max(0,retried.available_at-Date.now())+35);
  const exit = worker(true);
  const crashed = await show();
  assert.equal(crashed.status,'running');
  assert.ok(crashed.receipt);
  console.log('3. Attempt 2 writes its receipt, then the worker really exits ('+exit+') before acknowledgement.');
  await sleep(1100);
  worker();
  const recovered = await show();
  assert.equal(recovered.status,'succeeded');
  assert.equal(recovered.attempts,2);
  assert.equal(recovered.events.filter(e=>e.kind==='receipt_written').length,1);
  assert.equal(queue.db.prepare('SELECT count(*) AS n FROM receipts WHERE job_id=?').get(id).n,1);
  console.log('4. Replacement worker finalizes from the durable receipt → succeeded, two attempts, one receipt.');
  console.log('   '+recovered.events.map(e=>e.kind).join(' → '));
} finally {
  if (server.listening) await new Promise(resolve => server.close(resolve));
  queue.close();
  rmSync(dir,{recursive:true,force:true});
}

