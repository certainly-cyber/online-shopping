// ===== BEGIN M1 BENCHMARK =====
'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const { once } = require('node:events');
const { createShards, makeShard } = require('./currency-shards');
const expected = require('./data/currency_conversion.json');

const a = '127.0.0.3';
const b = '127.0.0.4';

async function freePort () {
  const temp = http.createServer();
  temp.listen(0, a);
  await once(temp, 'listening');
  const port = temp.address().port;
  await new Promise(resolve => temp.close(resolve));
  return port;
}

function read (host, port, path) {
  return new Promise((resolve, reject) => {
    http.get({ host, port, path }, res => {
      let body = '';
      res.on('data', chunk => { body += chunk; });
      res.on('end', () => resolve({ status: res.statusCode, body: JSON.parse(body) }));
      res.on('error', reject);
    }).on('error', reject);
  });
}

test('membership is deterministic and rejects unexpected endpoints', () => {
  const high = '10.0.0.2';
  const low = '10.0.0.10';
  const first = makeShard(low, [high, low]);
  const second = makeShard(high, [low, high]);
  assert.equal(first.identity.shard, 0);
  assert.equal(second.identity.shard, 1);
  assert.equal(Object.keys(first.rates).length, Math.ceil(Object.keys(expected).length / 2));
  assert.deepEqual(Object.keys(first.rates).concat(Object.keys(second.rates)), Object.keys(expected));
  for (const ips of [[], [a], [a, a], [a, b, '127.0.0.5'], [b, high], [a, 'bad'], [a, '::1']]) {
    assert.throws(() => makeShard(a, ips), /two distinct/);
  }
});

test('two real listeners exchange only local rates with no recursion or partial success', async t => {
  const port = await freePort();
  const env = { PEER_IPS: b + ',' + a, PEER_PORT: port };
  const first = createShards({ ...env, POD_IP: a });
  const second = createShards({ ...env, POD_IP: b });
  await first.start();
  t.after(() => first.close());
  assert.equal((await read(a, port, '/readyz')).status, 503);
  await second.start();
  t.after(() => second.close());
  for (const ip of [a, b]) {
    const response = await read(ip, port, '/readyz');
    assert.equal(response.status, 200);
    assert.equal(response.body.ready, true);
    assert.equal(response.body.inbound, 0);
    assert.equal(response.body.outbound, 0);
  }
  assert.equal((await read(a, port, '/shard')).status, 409);
  for (const current of [first, second]) {
    const rates = await current.rates();
    assert.deepEqual(rates, expected);
    assert.deepEqual(Object.keys(rates), Object.keys(expected));
  }
  const conversion = (from, to) => ({ from: { currency_code: from }, to_code: to });
  // Both local, one remote, then both remote: 0 + 1 + 1 outbound requests.
  assert.equal((await first.rates(conversion('EUR', 'USD'))).USD, expected.USD);
  assert.equal((await first.rates(conversion('USD', 'CNY'))).CNY, expected.CNY);
  assert.equal((await first.rates(conversion('CNY', 'ZAR'))).ZAR, expected.ZAR);
  await assert.rejects(first.rates(conversion('EUR', 'XYZ')), /Unknown currency/);
  const left = (await read(a, port, '/stats')).body;
  const right = (await read(b, port, '/stats')).body;
  assert.deepEqual([left.inbound, left.outbound, left.errors], [1, 3, 0]);
  assert.deepEqual([right.inbound, right.outbound, right.errors], [3, 1, 0]);
  await second.close();
  await assert.rejects(first.rates());
  await assert.rejects(first.rates(conversion('EUR', 'CNY')));
  assert.equal((await read(a, port, '/readyz')).status, 503);
  assert.equal((await read(a, port, '/stats')).body.errors, 2);
});

test('a failed DNS refresh invalidates the old shard until membership recovers', async t => {
  const port = await freePort();
  let ips = [a, b];
  const first = createShards({ POD_IP: a, PEER_SERVICE: 'currencyservice-peers', PEER_PORT: port },
    async (name, options) => {
      assert.equal(name, 'currencyservice-peers');
      assert.deepEqual(options, { all: true, family: 4 });
      if (ips === null) throw new Error('DNS unavailable');
      return ips.map(address => ({ address, family: 4 }));
    });
  await first.start();
  t.after(() => first.close());
  const local = { from: { currency_code: 'EUR' }, to_code: 'USD' };
  assert.equal((await first.rates(local)).USD, expected.USD);
  for (ips of [null, [a], [a, b, '127.0.0.7']]) {
    await first.refresh();
    await assert.rejects(first.rates(local), /unavailable/);
    assert.equal((await read(a, port, '/readyz')).status, 503);
    assert.equal((await read(a, port, '/stats')).body.peer, null);
  }
  ips = [b, a];
  await first.refresh();
  assert.equal((await first.rates(local)).USD, expected.USD);
});

test('wrong membership and incomplete shard responses never reach the caller', async t => {
  const port = await freePort();
  const first = createShards({ POD_IP: a, PEER_IPS: a + ',' + b, PEER_PORT: port });
  const payload = { service: 'currencyservice', self: b, peer: a, shard: 0, rates: { CNY: expected.CNY } };
  const mock = http.createServer((req, res) => res.end(JSON.stringify(payload)));
  mock.listen(port, b);
  await once(mock, 'listening');
  t.after(() => new Promise(resolve => mock.close(resolve)));
  await first.start();
  t.after(() => first.close());
  await assert.rejects(first.rates(), /membership mismatch/);
  payload.shard = 1;
  await assert.rejects(first.rates(), /incomplete/);
  assert.equal((await read(a, port, '/stats')).body.errors, 2);
});
// ===== END M1 BENCHMARK =====
