import { createServer } from 'node:http';
import { Conflict, Queue, tick } from './queue.mjs';
import { pathToFileURL } from 'node:url';

const limit = 8192;
class BadRequest extends Error {
  constructor(status, message) { super(message); this.status = status; }
}
function readBody(req) {
  return new Promise((resolve,reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', chunk => {
      size += chunk.length;
      if (size <= limit) chunks.push(chunk);
    });
    req.on('error', reject);
    req.on('end', () => {
      if (size > limit) return reject(new BadRequest(413,'Request body exceeds 8 KB'));
      try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8'))); }
      catch { reject(new BadRequest(400,'Expected JSON')); }
    });
  });
}
function valid(data) {
  if (!data || typeof data !== 'object' || Array.isArray(data)) throw new BadRequest(400,'Expected JSON object');
  const { label, failAttempts = 0, maxAttempts = 3 } = data;
  if (typeof label !== 'string' || label.trim().length < 1 || label.length > 80 ||
    !Number.isInteger(failAttempts) || failAttempts < 0 || failAttempts > 5 ||
    !Number.isInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > 5 ||
    Object.keys(data).some(k => !['label','failAttempts','maxAttempts'].includes(k))) {
    throw new BadRequest(400,'Use label (1–80 chars), failAttempts (0–5), maxAttempts (1–5)');
  }
  return { payload: { label: label.trim(), failAttempts }, maxAttempts };
}
export function makeServer(queue) {
  return createServer({ requestTimeout: 15000, headersTimeout: 10000 }, async (req,res) => {
    const send = (code, value, headers = {}) => {
      res.writeHead(code,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store',...headers});
      res.end(JSON.stringify(value));
    };
    try {
      const path = new URL(req.url,'http://localhost').pathname;
      if (req.method === 'GET' && path === '/health') return send(200,{status:'ok'});
      if (req.method === 'POST' && path === '/jobs') {
        const key = req.headers['idempotency-key'];
        if (typeof key !== 'string' || !/^[a-zA-Z0-9_.:-]{1,100}$/.test(key)) {
          throw new BadRequest(400,'A valid Idempotency-Key header is required');
        }
        if (req.headers['content-type']?.split(';')[0].trim().toLowerCase() !== 'application/json') {
          throw new BadRequest(415,'Use application/json');
        }
        const { payload,maxAttempts } = valid(await readBody(req));
        const result = queue.put(key,payload,maxAttempts);
        return send(result.created ? 201 : 200,result,{Location:'/jobs/'+result.id});
      }
      const match = /^\/jobs\/([0-9a-f-]{36})$/.exec(path);
      if (req.method === 'GET' && match) {
        const job = queue.inspect(match[1]);
        return job ? send(200,job) : send(404,{error:'Job not found'});
      }
      return send(404,{error:'Route not found'});
    } catch (error) {
      if (error instanceof Conflict) return send(409,{error:error.message});
      if (error instanceof BadRequest) return send(error.status,{error:error.message});
      console.error(error);
      return send(500,{error:'Internal error'});
    }
  });
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  const queue = new Queue(process.env.RETRYBENCH_DB ?? 'retrybench.db');
  const server = makeServer(queue);
  const worker = process.argv.includes('--no-worker') ? null : setInterval(() => {
    try { tick(queue); } catch (err) { console.error('worker tick failed',err); }
  },75);
  server.listen(Number(process.env.PORT ?? 3000),'127.0.0.1',() => console.log('RetryBench on http://127.0.0.1:'+server.address().port));
  const shut = () => {
    if (worker) clearInterval(worker);
    server.close(() => queue.close());
  };
  process.once('SIGINT',shut);
  process.once('SIGTERM',shut);
}

