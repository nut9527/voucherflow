import { gateway } from './server.mjs';

const [mode, store, hot] = process.argv.slice(2);
const port = value => /^\d{1,5}$/.test(value) && Number(value) > 0 && Number(value) <= 65535;
if (mode !== '--bench' || process.argv.length !== 5 || !port(store) || !port(hot) || Number(store) === Number(hot))
    throw new Error('Expected --bench and two different local API ports');

// Use the same socket budgets as the container gateway for the isolated host comparison.
const server = gateway({
    store: 'http://127.0.0.1:' + Number(store),
    hot: 'http://127.0.0.1:' + Number(hot),
    timing: true
});
let closing = false;

function shutdown() {
    if (closing) return;
    closing = true;
    server.close();
    // Allow outstanding HTTP responses to drain, including bounded result waits.
    setTimeout(() => server.closeAllConnections(), 12000).unref();
}

server.listen({ host: '127.0.0.1', port: 0, backlog: 4096 }, () => {
    process.stdin.once('end', shutdown);
    process.stdin.resume();
    process.once('SIGTERM', shutdown);
    process.once('SIGINT', shutdown);
    console.info('VF_HOST_GATEWAY_READY', server.address().port);
});
