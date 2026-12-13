import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { Queue, Conflict, tick } from './queue.mjs';
import { makeServer } from './server.mjs';

function fixture(t) {
  let at=10000;
  const q=new Queue(':memory:',{now:()=>at,leaseMs:100,retryMs:10});
  t.after(()=>q.close());
  return {q, advance:n=>{at+=n;}};
}
const ordinary = {label:'report',failAttempts:0};
test('same key deduplicates; changed request conflicts',t => {
  const {q}=fixture(t);
  const a=q.put('one',ordinary,2);
  assert.equal(a.created,true);
  assert.deepEqual(q.put('one',ordinary,2),{id:a.id,created:false});
  assert.throws(()=>q.put('one',{...ordinary,label:'other'},2),Conflict);
});
test('retries wait for exponential backoff and then succeed',t => {
  const {q,advance}=fixture(t);
  const {id}=q.put('one',{...ordinary,failAttempts:2},3);
  assert.equal(tick(q),true);
  advance(9); assert.equal(tick(q),false);
  advance(1); assert.equal(tick(q),true);
  advance(19); assert.equal(tick(q),false);
  advance(1); assert.equal(tick(q),true);
  assert.equal(q.inspect(id).status,'succeeded');
  assert.equal(q.inspect(id).attempts,3);
  assert.equal(q.inspect(id).events.filter(x=>x.kind==='receipt_written').length,1);
});
test('exhausted work without receipt becomes dead',t => {
  const {q,advance}=fixture(t);
  const id=q.put('dead',{...ordinary,failAttempts:5},1).id;
  tick(q);
  assert.equal(q.inspect(id).status,'dead');
  assert.equal(q.inspect(id).receipt,null);
  const id2=q.put('expired',ordinary,1).id;
  q.claim(); advance(100); q.claim();
  assert.equal(q.inspect(id2).status,'dead');
});
test('two connections cannot claim one lease; expired token cannot write',t => {
  const temp=mkdtempSync(join(tmpdir(),'retrybench-test-'));
  let at=10000;
  const opts={now:()=>at,leaseMs:100};
  const one=new Queue(join(temp,'jobs.db'),opts), two=new Queue(join(temp,'jobs.db'),opts);
  t.after(()=>{one.close();two.close();rmSync(temp,{recursive:true,force:true});});
  const {id}=one.put('one',ordinary,2);
  const stale=one.claim();
  assert.equal(two.claim(),null);
  at+=100;
  const current=two.claim();
  assert.notEqual(current.token,stale.token);
  assert.equal(one.writeReceipt(stale),false);
  assert.equal(one.complete(stale),false);
  assert.equal(one.fail(stale,'late'),false);
  assert.equal(two.writeReceipt(current),true);
  assert.equal(two.writeReceipt(current),true);
  assert.equal(two.complete(current),true);
  assert.equal(one.inspect(id).events.filter(e=>e.kind==='receipt_written').length,1);
});
test('HTTP validation, duplicate response and changed body conflict',async t => {
  const {q}=fixture(t), server=makeServer(q);
  t.after(()=>new Promise(resolve=>server.close(resolve)));
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  const b='http://127.0.0.1:'+server.address().port;
  const post=(data,key='test')=>fetch(b+'/jobs',{method:'POST',headers:{'Content-Type':'application/json','Idempotency-Key':key},body:JSON.stringify(data)});
  assert.equal((await post({label:'x'.repeat(8100),extra:'y'.repeat(150)})).status,413);
  assert.equal((await post({label:'x',failAttempts:'1'})).status,400);
  const first=await post({label:'hello'}); assert.equal(first.status,201);
  const {id}=await first.json();
  assert.equal(first.headers.get('location'),'/jobs/'+id);
  const second=await post({maxAttempts:3,failAttempts:0,label:'hello'});
  assert.equal(second.status,200); assert.equal((await second.json()).id,id);
  assert.equal((await post({label:'different'})).status,409);
  tick(q);
  assert.equal((await (await fetch(b+'/jobs/'+id)).json()).status,'succeeded');
});

