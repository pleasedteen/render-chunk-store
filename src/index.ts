/**
 * Process entry point for the render-cache local object store.
 *
 * Environment:
 *   HOST            bind address (default 127.0.0.1)
 *   PORT            listen port (default 8080; 0 = OS-assigned, printed in
 *                   the STORAGE_READY line)
 *   DATA_DIR        state + segment directory (default ./data)
 *   FAULT_* / *_THROTTLE_MS / GC_STEP_DELAY_MS   fault fixtures (see faults.ts)
 */

import http from 'node:http';
import { resolve } from 'node:path';
import { Store } from './store.ts';
import { createApp } from './server.ts';
import { loadFaultConfig } from './faults.ts';
import { DownloadLeases, type GcResult } from './gc.ts';

function main(): void {
  const dataDir = resolve(process.env.DATA_DIR || 'data');
  const host = process.env.HOST || '127.0.0.1';
  const port = Number(process.env.PORT || 8080);
  const faults = loadFaultConfig(process.env);

  const store = new Store(dataDir);
  store.init();

  const leases = new DownloadLeases();
  const lastGc: { current: GcResult | null } = { current: null };
  const app = createApp({ store, faults, leases, lastGc });

  const server = http.createServer((req, res) => {
    app(req, res).catch((err) => {
      // Last-resort guard; createApp already maps errors to responses.
      // eslint-disable-next-line no-console
      console.error('[server] handler failure:', err);
      if (!res.headersSent) {
        res.writeHead(500, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'INTERNAL_ERROR' } }));
      } else {
        res.destroy();
      }
    });
  });

  server.on('clientError', (err, socket) => {
    // Malformed HTTP / reset connections must not kill the process.
    if (socket.writable) socket.end('HTTP/1.1 400 Bad Request\r\n\r\n');
    else socket.destroy();
    // eslint-disable-next-line no-console
    console.warn('[server] clientError:', (err as Error).message);
  });

  server.listen(port, host, () => {
    const address = server.address();
    const actualPort = typeof address === 'object' && address ? address.port : port;
    // Stable readiness marker consumed by the test harness / fixtures.
    console.log(`STORAGE_READY url=http://${host}:${actualPort} dataDir=${dataDir}`);
  });

  let shuttingDown = false;
  const shutdown = (signal: string): void => {
    if (shuttingDown) return;
    shuttingDown = true;
    // eslint-disable-next-line no-console
    console.log(`[server] received ${signal}, closing`);
    server.close(() => {
      try {
        store.close();
      } finally {
        process.exit(0);
      }
    });
    // Hard fallback if keep-alive connections linger.
    setTimeout(() => process.exit(0), 4000).unref();
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));

  process.on('uncaughtException', (err) => {
    // eslint-disable-next-line no-console
    console.error('[server] uncaughtException (kept alive):', err);
  });
  process.on('unhandledRejection', (err) => {
    // eslint-disable-next-line no-console
    console.error('[server] unhandledRejection (kept alive):', err);
  });
}

main();
