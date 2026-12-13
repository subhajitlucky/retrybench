import { DatabaseSync } from 'node:sqlite';
import { randomUUID } from 'node:crypto';

export class Conflict extends Error {}
export class Queue {
  constructor(path, { now = Date.now, leaseMs = 1500, retryMs = 250 } = {}) {
    this.db = new DatabaseSync(path);
    this.now = now;
    this.leaseMs = leaseMs;
    this.retryMs = retryMs;
    this.db.exec(`
      PRAGMA busy_timeout=5000;
      PRAGMA journal_mode=WAL;
      PRAGMA foreign_keys=ON;
      CREATE TABLE IF NOT EXISTS jobs (
        id TEXT PRIMARY KEY, idem TEXT NOT NULL UNIQUE, payload TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('queued','running','succeeded','dead')),
        attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
        available_at INTEGER NOT NULL, lease_until INTEGER, token TEXT,
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS ready ON jobs(status,available_at,created_at);
      CREATE INDEX IF NOT EXISTS leased ON jobs(status,lease_until);
      CREATE TABLE IF NOT EXISTS receipts (
        job_id TEXT PRIMARY KEY REFERENCES jobs(id), label TEXT NOT NULL, created_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS events (
        seq INTEGER PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id),
        kind TEXT NOT NULL, at INTEGER NOT NULL, detail TEXT
      );
    `);
  }
  tx(fn) {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const result = fn();
      this.db.exec('COMMIT');
      return result;
    } catch (error) {
      this.db.exec('ROLLBACK');
      throw error;
    }
  }
  event(id, kind, at, detail = null) {
    this.db.prepare('INSERT INTO events(job_id,kind,at,detail) VALUES(?,?,?,?)').run(id, kind, at, detail);
  }
  put(key, payload, maxAttempts) {
    const encoded = JSON.stringify(payload);
    return this.tx(() => {
      const existing = this.db.prepare('SELECT * FROM jobs WHERE idem=?').get(key);
      if (existing) {
        if (existing.payload !== encoded || existing.max_attempts !== maxAttempts) {
          throw new Conflict('Idempotency-Key already used with a different request');
        }
        return { created: false, id: existing.id };
      }
      const id = randomUUID(), now = this.now();
      this.db.prepare("INSERT INTO jobs(id,idem,payload,status,max_attempts,available_at,created_at) VALUES(?,?,?,'queued',?,?,?)").run(id,key,encoded,maxAttempts,now,now);
      this.event(id, 'enqueued', now);
      return { created: true, id };
    });
  }
  claim() {
    return this.tx(() => {
      const now = this.now();
      const expired = this.db.prepare("SELECT id,attempts,max_attempts FROM jobs WHERE status='running' AND lease_until<=? ORDER BY lease_until LIMIT 100").all(now);
      for (const job of expired) {
        const hasReceipt = this.db.prepare('SELECT 1 FROM receipts WHERE job_id=?').get(job.id);
        if (hasReceipt) this.settle(job.id, 'succeeded', now, 'recovered_after_effect');
        else if (job.attempts >= job.max_attempts) this.settle(job.id, 'dead', now, 'lease_expired_attempts_exhausted');
        else {
          this.db.prepare("UPDATE jobs SET status='queued',available_at=?,token=NULL,lease_until=NULL WHERE id=?").run(now,job.id);
          this.event(job.id, 'lease_expired', now);
        }
      }
      const j = this.db.prepare("SELECT * FROM jobs WHERE status='queued' AND available_at<=? ORDER BY available_at,created_at,id LIMIT 1").get(now);
      if (!j) return null;
      const token = randomUUID(), attempts = j.attempts + 1;
      this.db.prepare("UPDATE jobs SET status='running',attempts=?,token=?,lease_until=? WHERE id=?").run(attempts,token,now+this.leaseMs,j.id);
      this.event(j.id, 'claimed', now, String(attempts));
      return { id: j.id, token, attempts, payload: JSON.parse(j.payload) };
    });
  }
  owns(j, now) {
    return this.db.prepare("SELECT attempts,max_attempts FROM jobs WHERE id=? AND status='running' AND token=? AND lease_until>?").get(j.id,j.token,now);
  }
  writeReceipt(j) {
    return this.tx(() => {
      const now = this.now();
      if (!this.owns(j, now)) return false;
      const inserted = this.db.prepare('INSERT INTO receipts(job_id,label,created_at) VALUES(?,?,?) ON CONFLICT(job_id) DO NOTHING').run(j.id,j.payload.label,now);
      if (inserted.changes) this.event(j.id,'receipt_written',now);
      return true;
    });
  }
  settle(id, status, now, kind) {
    this.db.prepare('UPDATE jobs SET status=?,token=NULL,lease_until=NULL WHERE id=?').run(status,id);
    this.event(id,kind,now);
  }
  complete(j) {
    return this.tx(() => {
      const now = this.now();
      if (!this.owns(j, now) || !this.db.prepare('SELECT 1 FROM receipts WHERE job_id=?').get(j.id)) return false;
      this.settle(j.id,'succeeded',now,'succeeded');
      return true;
    });
  }
  fail(j, reason) {
    return this.tx(() => {
      const now = this.now(), current = this.owns(j, now);
      if (!current) return false;
      if (this.db.prepare('SELECT 1 FROM receipts WHERE job_id=?').get(j.id)) {
        this.settle(j.id,'succeeded',now,'recovered_after_effect');
      } else if (current.attempts >= current.max_attempts) {
        this.settle(j.id,'dead',now,'attempts_exhausted');
      } else {
        const delay = Math.min(30000,this.retryMs * 2 ** (current.attempts - 1));
        this.db.prepare("UPDATE jobs SET status='queued',available_at=?,token=NULL,lease_until=NULL WHERE id=?").run(now+delay,j.id);
        this.event(j.id,'retry_scheduled',now,JSON.stringify({delay,reason}));
      }
      return true;
    });
  }
  inspect(id) {
    const status = this.db.prepare('SELECT id,status,attempts,max_attempts,created_at,available_at FROM jobs WHERE id=?').get(id);
    if (!status) return null;
    return { ...status,
      receipt: this.db.prepare('SELECT label,created_at FROM receipts WHERE job_id=?').get(id) ?? null,
      events: this.db.prepare('SELECT seq,kind,at,detail FROM events WHERE job_id=? ORDER BY seq').all(id)
    };
  }
  close() { this.db.close(); }
}

export function tick(queue, afterReceipt = () => {}) {
  const j = queue.claim();
  if (!j) return false;
  if (j.attempts <= j.payload.failAttempts) queue.fail(j,'simulated transient failure');
  else if (queue.writeReceipt(j)) {
    afterReceipt(j);
    queue.complete(j);
  }
  return true;
}

