'use strict';

// Run with: node --test npm/ledgerdb/test/postinstall.test.js
const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const { PassThrough } = require('node:stream');
const test = require('node:test');

const { headersForRedirect, parseExpectedSha256, request } = require('../scripts/postinstall.js');

const RELEASE_URL = 'https://github.com/o/r/releases/download/v1.2.3/ledgerdb-linux-amd64';
const STORAGE_URL = 'https://release-assets.githubusercontent.com/signed/ledgerdb?sig=abc';

// fakeTransport stands in for node:https: it answers from a route table keyed
// by URL and records the headers each request carried.
function fakeTransport(routes) {
  const calls = [];
  return {
    calls,
    request(url, options, onResponse) {
      const href = new URL(url).href;
      calls.push({ url: href, headers: { ...options.headers } });
      const req = new EventEmitter();
      req.end = () => {
        process.nextTick(() => {
          const route = routes[href];
          if (!route) {
            req.emit('error', new Error(`unexpected request to ${href}`));
            return;
          }
          const res = new PassThrough();
          res.statusCode = route.status;
          res.headers = route.headers || {};
          onResponse(res);
          res.end(route.body || '');
        });
      };
      return req;
    },
  };
}

async function fetchBody(url, headers, transport) {
  const res = await request(url, headers, 5, transport);
  let body = '';
  res.setEncoding('utf8');
  for await (const chunk of res) body += chunk;
  return body;
}

test('drops Authorization when a redirect leaves the origin', async () => {
  const transport = fakeTransport({
    [RELEASE_URL]: { status: 302, headers: { location: STORAGE_URL } },
    [STORAGE_URL]: { status: 200, body: 'binary' },
  });

  const body = await fetchBody(RELEASE_URL, { Authorization: 'token secret', 'User-Agent': 'ua' }, transport);

  assert.equal(body, 'binary');
  assert.deepEqual(transport.calls.map((c) => c.url), [RELEASE_URL, STORAGE_URL]);
  assert.equal(transport.calls[0].headers.Authorization, 'token secret');
  assert.equal(transport.calls[1].headers.Authorization, undefined);
  assert.equal(transport.calls[1].headers['User-Agent'], 'ua');
});

test('keeps Authorization on a same-origin redirect and resolves relative locations', async () => {
  const moved = 'https://github.com/o/r/releases/download/v1.2.3/moved';
  const transport = fakeTransport({
    [RELEASE_URL]: { status: 301, headers: { location: '/o/r/releases/download/v1.2.3/moved' } },
    [moved]: { status: 200, body: 'ok' },
  });

  await fetchBody(RELEASE_URL, { Authorization: 'token secret' }, transport);

  assert.equal(transport.calls[1].url, moved);
  assert.equal(transport.calls[1].headers.Authorization, 'token secret');
});

test('never restores Authorization after leaving the origin', async () => {
  const back = 'https://github.com/o/r/releases/download/v1.2.3/back';
  const transport = fakeTransport({
    [RELEASE_URL]: { status: 302, headers: { location: STORAGE_URL } },
    [STORAGE_URL]: { status: 302, headers: { location: back } },
    [back]: { status: 200, body: 'ok' },
  });

  await fetchBody(RELEASE_URL, { authorization: 'token secret' }, transport);

  assert.equal(transport.calls.length, 3);
  assert.equal(transport.calls[1].headers.authorization, undefined);
  assert.equal(transport.calls[2].headers.authorization, undefined);
});

test('refuses to follow a redirect to plain HTTP', async () => {
  const transport = fakeTransport({
    [RELEASE_URL]: { status: 302, headers: { location: 'http://evil.example/ledgerdb' } },
  });

  await assert.rejects(request(RELEASE_URL, { Authorization: 'token secret' }, 5, transport), /non-HTTPS/);
  assert.equal(transport.calls.length, 1);
});

test('stops following redirects at the limit', async () => {
  const transport = fakeTransport({
    [RELEASE_URL]: { status: 302, headers: { location: RELEASE_URL } },
  });

  await assert.rejects(request(RELEASE_URL, {}, 2, transport), /HTTP 302/);
  assert.equal(transport.calls.length, 3);
});

test('headersForRedirect scopes every credential header to its origin', () => {
  const headers = { Authorization: 'a', 'Proxy-Authorization': 'b', Cookie: 'c', Accept: '*/*' };
  const from = new URL(RELEASE_URL);

  assert.deepEqual(headersForRedirect(headers, from, new URL(STORAGE_URL)), { Accept: '*/*' });
  assert.equal(headersForRedirect(headers, from, new URL('https://github.com/other')), headers);
  assert.deepEqual(headersForRedirect(headers, from, new URL('https://github.com:8443/x')), { Accept: '*/*' });
});

test('parseExpectedSha256 matches the asset entry', () => {
  const sums = [
    'AAAA  dist/ledgerdb-darwin-arm64',
    'BBBB  dist/ledgerdb-linux-amd64',
    'CCCC  ledgerdb-windows-amd64.exe',
  ].join('\n');

  assert.equal(parseExpectedSha256(sums, 'ledgerdb-linux-amd64'), 'bbbb');
  assert.equal(parseExpectedSha256(sums, 'ledgerdb-windows-amd64.exe'), 'cccc');
  assert.equal(parseExpectedSha256(sums, 'ledgerdb-linux-arm64'), null);
});
