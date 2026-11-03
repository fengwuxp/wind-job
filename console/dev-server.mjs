/** 本地控制台宿主：静态资源与固定 Server 的同源代理，不参与调度或自动重试写入。 */
import http from 'node:http';
import https from 'node:https';
import { readFile } from 'node:fs/promises';

const upstream = new URL(process.env.TIANSHU_SERVER_URL || 'http://127.0.0.1:8080');
if (!['http:', 'https:'].includes(upstream.protocol) || upstream.username || upstream.password
    || upstream.pathname !== '/' || upstream.search || upstream.hash) {
  throw new Error('TIANSHU_SERVER_URL 必须是 HTTP/HTTPS 根地址');
}
const port = Number(process.env.PORT || 8090);
if (!Number.isInteger(port) || port < 0 || port > 65535) throw new Error('PORT 不合法');
const files = new Map([
  ['/', ['index.html', 'text/html; charset=utf-8']],
  ['/index.html', ['index.html', 'text/html; charset=utf-8']],
  ['/styles.css', ['styles.css', 'text/css; charset=utf-8']],
  ['/app.js', ['app.js', 'text/javascript; charset=utf-8']],
]);
const server = http.createServer(async (request, response) => {
  response.setHeader('X-Content-Type-Options', 'nosniff');
  response.setHeader('Cache-Control', 'no-store');
  if (request.url.startsWith('/management/v1/')) {
    const transport = upstream.protocol === 'https:' ? https : http;
    const forward = transport.request({
      protocol: upstream.protocol, hostname: upstream.hostname, port: upstream.port,
      path: request.url, method: request.method,
      headers: { 'content-type': request.headers['content-type'] || 'application/json', accept: 'application/json' },
    }, result => {
      response.writeHead(result.statusCode, { 'Content-Type': result.headers['content-type'] || 'application/json' });
      result.on('error', () => response.destroy());
      result.pipe(response);
    });
    const fail = () => {
      if (!response.headersSent) {
        response.writeHead(503, { 'Content-Type': 'application/json' });
        response.end('{"version":1,"error":"UNAVAILABLE"}');
      } else response.destroy();
    };
    forward.on('error', fail);
    forward.setTimeout(15000, () => forward.destroy(new Error('Server 请求超时')));
    request.on('aborted', () => forward.destroy());
    response.on('close', () => { if (!response.writableEnded) forward.destroy(); });
    let bytes = 0;
    request.on('data', chunk => {
      bytes += chunk.length;
      if (bytes > 1024 * 1024 && !response.headersSent) {
        response.writeHead(413, { 'Content-Type': 'application/json' });
        response.end('{"version":1,"error":"REQUEST_CONFLICT"}');
        forward.destroy();
      }
    });
    request.pipe(forward);
    return;
  }
  const entry = files.get(request.url.split('?')[0]);
  if (!entry || !['GET', 'HEAD'].includes(request.method)) {
    response.writeHead(404); response.end(); return;
  }
  try {
    const body = await readFile(new URL(entry[0], import.meta.url));
    response.writeHead(200, { 'Content-Type': entry[1],
      'Content-Security-Policy': "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'" });
    response.end(request.method === 'HEAD' ? undefined : body);
  } catch {
    response.writeHead(503); response.end('控制台资源不可用');
  }
});
server.listen(port, '127.0.0.1', () => console.log(`TIANSHU_CONSOLE http://127.0.0.1:${server.address().port}`));
process.on('SIGTERM', () => server.close());
process.on('SIGINT', () => server.close());
