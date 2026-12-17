// ===== BEGIN M1 BENCHMARK =====
'use strict';

const dns = require('node:dns').promises;
const http = require('node:http');
const { isIPv4 } = require('node:net');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { createHash } = require('node:crypto');

const service = 'currencyservice';
const timeoutMs = 1500;
const digest = rates => createHash('sha256').update(JSON.stringify(rates)).digest('hex');

function makeShard (self, addresses) {
  if (addresses.length !== 2 || addresses.some(ip => !isIPv4(ip)) ||
      addresses[0] === addresses[1] || !addresses.includes(self)) {
    throw new Error('Expected exactly two distinct IPv4 addresses including POD_IP');
  }
  const members = [...addresses].sort();
  const shard = members.indexOf(self);
  const peer = members[1 - shard];

  // Parse once per membership change. Keep only local rates and the expected
  // digest of the remote half, never a cached copy of the other member's data.
  const entries = Object.entries(JSON.parse(readFileSync(
    join(__dirname, 'data/currency_conversion.json'), 'utf8'
  )));
  const cut = Math.ceil(entries.length / 2);
  const halves = [entries.slice(0, cut), entries.slice(cut)].map(Object.fromEntries);
  return {
    identity: { service, self, peer, shard },
    rates: halves[shard],
    expected: digest(halves[1 - shard]),
    codes: new Set(entries.map(([code]) => code))
  };
}

function requestPeer (member, port, path) {
  const { self, peer, shard } = member.identity;
  return new Promise((resolve, reject) => {
    const req = http.get({
      host: peer, localAddress: self, port, path,
      headers: { 'x-boutique-shard': 1 - shard },
      signal: AbortSignal.timeout(timeoutMs)
    }, res => {
      if (res.statusCode !== 200) {
        res.resume();
        return reject(new Error('Currency peer returned HTTP ' + res.statusCode));
      }
      let body = '';
      res.setEncoding('utf8');
      res.on('error', reject);
      res.on('data', chunk => {
        body += chunk;
        if (body.length > 16384) res.destroy(new Error('Oversized currency response'));
      });
      res.on('end', () => {
        try {
          const remote = JSON.parse(body);
          if (remote.service !== service || remote.self !== peer ||
              remote.peer !== self || remote.shard !== 1 - shard) {
            throw new Error('Currency membership mismatch');
          }
          if (path === '/shard' && (!remote.rates || digest(remote.rates) !== member.expected)) {
            throw new Error('Invalid or incomplete currency shard');
          }
          resolve(remote.rates);
        } catch (err) {
          reject(err);
        }
      });
    });
    req.on('error', reject);
  });
}

function createShards (env, lookup = dns.lookup) {
  const self = env.POD_IP;
  const port = Number(env.PEER_PORT || 9099);
  if (!isIPv4(self) || !Number.isInteger(port) || port < 1 || port > 65535 ||
      (!env.PEER_IPS && !env.PEER_SERVICE)) {
    throw new Error('Set POD_IP, PEER_SERVICE or PEER_IPS, and a valid PEER_PORT');
  }
  let member = null;
  let timer;
  const counts = { outbound: 0, inbound: 0, errors: 0 };

  async function refresh () {
    let deadline;
    try {
      // Use the Pod's resolver search path for short Kubernetes Service names.
      const ips = env.PEER_IPS ? env.PEER_IPS.split(',').map(ip => ip.trim()) :
        (await Promise.race([
          lookup(env.PEER_SERVICE, { all: true, family: 4 }),
          new Promise((_, reject) => {
            deadline = setTimeout(() => reject(new Error('Discovery timeout')), timeoutMs);
          })
        ])).map(item => item.address);
      if (!member || ips.length !== 2 || !ips.includes(self) || !ips.includes(member.identity.peer)) {
        member = makeShard(self, ips);
      }
    } catch (err) {
      // Fail closed immediately. Leave diagnostics and discovery running so that
      // a first replica can start before its peer without a restart loop.
      member = null;
      counts.errors++;
    } finally {
      clearTimeout(deadline);
    }
  }

  async function rates (request) {
    const current = member;
    if (!current) throw new Error('Currency pair unavailable');
    if (request !== undefined) {
      const codes = [request?.from?.currency_code, request?.to_code];
      if (codes.some(code => !current.codes.has(code))) {
        throw Object.assign(new Error('Unknown currency code'), { invalidCurrency: true });
      }
      if (codes.every(code => Object.hasOwn(current.rates, code))) return current.rates;
    }

    // A list request or a conversion missing either rate needs one peer read.
    counts.outbound++;
    try {
      const remote = await requestPeer(current, port, '/shard');
      if (member !== current) throw new Error('Currency membership changed during request');
      return current.identity.shard === 0 ? { ...current.rates, ...remote } :
        { ...remote, ...current.rates };
    } catch (err) {
      counts.errors++;
      throw err;
    }
  }

  // Only the public RPC handlers call rates(). The private endpoint never
  // forwards a request, even if a client supplied a stale membership view.
  const server = http.createServer(async (req, res) => {
    function reply (status, payload) {
      res.writeHead(status, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      res.end(JSON.stringify(payload));
    }
    if (req.method !== 'GET') return reply(405, { error: 'GET only' });
    const current = member;
    if (req.url === '/readyz' || req.url === '/stats') {
      let ready = !!current;
      // Probe identity only. Health checks never transfer rates or contribute
      // to the data-plane counters.
      if (current && req.url === '/readyz') {
        try {
          await requestPeer(current, port, '/identity');
          ready = member === current;
        } catch {
          ready = false;
        }
      }
      const identity = member?.identity || { service, self, peer: null, shard: null };
      return reply(req.url === '/readyz' && !ready ? 503 : 200,
        { ...identity, ...counts, ...(req.url === '/readyz' ? { ready } : {}) });
    }
    if (!['/identity', '/shard'].includes(req.url)) return reply(404, { error: 'Unknown path' });
    if (!current) return reply(503, { error: 'Currency pair unavailable' });
    if (req.socket.remoteAddress !== current.identity.peer ||
        req.headers['x-boutique-shard'] !== String(current.identity.shard)) {
      return reply(409, { error: 'Currency membership mismatch' });
    }
    if (req.url === '/identity') return reply(200, current.identity);
    counts.inbound++;
    reply(200, { ...current.identity, rates: current.rates });
  });

  return {
    rates,
    refresh,
    async start () {
      await new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, self, resolve);
      });
      await refresh();
      if (!env.PEER_IPS) {
        timer = setInterval(refresh, 3000);
        timer.unref();
      }
    },
    close () {
      clearInterval(timer);
      return new Promise(resolve => server.close(resolve));
    }
  };
}

module.exports = { createShards, makeShard };
// ===== END M1 BENCHMARK =====
