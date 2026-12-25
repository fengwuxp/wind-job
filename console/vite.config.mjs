import { defineConfig, loadEnv } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), 'WIND_JOB_');
  const target = new URL(process.env.WIND_JOB_SERVER_URL || env.WIND_JOB_SERVER_URL || 'http://127.0.0.1:8080');
  if (!['http:', 'https:'].includes(target.protocol) || target.username || target.password
      || target.pathname !== '/' || target.search || target.hash) {
    throw new Error('WIND_JOB_SERVER_URL 必须是 HTTP/HTTPS 根地址');
  }
  const proxy = { '/wind-job/api/v1/': { target: target.origin, changeOrigin: true, proxyTimeout: 15000 } };
  return {
    plugins: [react()],
    build: {
      rolldownOptions: {
        output: {
          codeSplitting: {
            groups: [{ name: 'react', test: /node_modules[\\/](react|react-dom|scheduler)[\\/]/ }],
          },
        },
      },
    },
    server: { host: '127.0.0.1', port: 8090, strictPort: true, proxy },
    preview: {
      host: '127.0.0.1', port: 8090, strictPort: true, proxy,
      headers: {
        'Content-Security-Policy': "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
        'X-Content-Type-Options': 'nosniff',
      },
    },
  };
});
