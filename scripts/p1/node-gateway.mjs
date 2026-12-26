// Keep the deployed gateway source unchanged. Stamp the call to the upstream HTTP client.
import http from 'node:http';
import { gateway } from '../../deploy/gateway/server.mjs';
const original = http.request;
http.request = function (origin, options, ...rest) {
    if (options?.headers?.['x-vf-gateway-at']) options.headers['x-p0-dispatch'] = String(Date.now());
    return original.call(this, origin, options, ...rest);
};
const server = gateway({ store: 'http://fixture:8080', hot: 'http://fixture:8081', timing: true });
server.listen({ port: 8080, host: '0.0.0.0', backlog: 4096 });
process.on('SIGTERM', () => server.close());
