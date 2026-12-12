import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, X509Certificate } from 'node:crypto';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { createInterface } from 'node:readline';
import { chromium, expect } from '@playwright/test';

const cert = new X509Certificate(await readFile('cert.pem'));
const spki = cert.publicKey.export({ type: 'spki', format: 'der' });
const pin = createHash('sha256').update(spki).digest('base64');
const demo = spawn('./demo', ['-tls'], { stdio: ['ignore', 'pipe', 'inherit'] });
const closed = once(demo, 'close');
const lines = createInterface({ input: demo.stdout });
const errors = [];
let browser;

async function open(origin, user) {
  const page = await browser.newPage();
  page.setDefaultTimeout(10000);
  page.on('pageerror', error => errors.push(error.message));
  const sockets = [];
  const frames = [];
  const unsubscribed = [];
  page.on('websocket', socket => {
    sockets.push(socket);
    socket.on('framereceived', ({ payload }) => frames.push(JSON.parse(payload.toString())));
    socket.on('framesent', ({ payload }) => {
      const frame = JSON.parse(payload.toString());
      if (frame.event === 'pusher:unsubscribe') unsubscribed.push(frame.data.channel);
    });
  });
  await page.addInitScript(() => {
    window.WebSocket = class extends WebSocket {
      constructor(...args) {
        super(...args);
        window.demoSocket = this;
      }
    };
  });
  await page.goto(origin + '/?user=' + user);
  await ready(page, user === 'guest' ? 'denied' : 'ready');
  assert.equal(new URL(sockets[0].url()).protocol, 'wss:');
  return { page, sockets, frames, unsubscribed };
}

async function ready(page, access = 'ready') {
  await expect(page.locator('#status')).toHaveAttribute('data-state', 'ready');
  for (const id of ['room', 'vault']) {
    await expect(page.locator('#' + id)).toHaveAttribute('data-state', access);
  }
}

async function publish(page, mode, text, status = 204) {
  const [actual, gateway] = await page.evaluate(async fields => {
    const response = await fetch('/publish', { method: 'POST', body: new URLSearchParams(fields) });
    return [response.status, response.headers.get('X-Gateway-Status')];
  }, { user: 'alice', mode, text });
  assert.equal(actual, status, mode);
  assert.equal(gateway, status === 204 ? '200' : String(status), 'Expected a response from the gateway');
}

const incoming = (page, mode) => page.locator('#messages [data-direction=received][data-mode=' + mode + '] .body');

try {
  const [origin] = await Promise.race([
    once(lines, 'line', { signal: AbortSignal.timeout(15000) }),
    closed.then(() => { throw new Error('Demo terminated before startup'); }),
  ]);
  assert.match(origin, /^http:\/\/127\.0\.0\.1:\d+$/);
  browser = await chromium.launch({ args: ['--ignore-certificate-errors-spki-list=' + pin] });
  const alice = await open(origin, 'alice');
  const bob = await open(origin, 'bob');
  const guest = await open(origin, 'guest');
  await expect(guest.page.locator('[data-event=denied]')).toHaveCount(2);
  console.log('PASS WSS, private grants and guest denial');

  await alice.page.fill('#text', 'Hello Bob');
  await expect(bob.page.locator('[data-event=whisper]')).toContainText('Alice is typing');
  await alice.page.click('#send');
  await expect(incoming(bob.page, 'plain')).toHaveText(['Hello Bob']);
  await alice.page.check('#encrypted');
  await alice.page.fill('#text', 'Inside the envelope');
  await alice.page.click('#send');
  await expect(incoming(bob.page, 'encrypted')).toHaveText(['Inside the envelope']);
  const wire = bob.frames.find(frame => frame.channel === 'private-encrypted-vault' && frame.event === 'Message');
  assert.deepEqual(Object.keys(JSON.parse(wire.data)).sort(), ['ciphertext', 'nonce']);
  assert.ok(!wire.data.includes('Inside the envelope'));
  await publish(alice.page, 'marker', 'sender check');
  await expect(alice.page.locator('[data-event=marker]')).toContainText('sender check');
  assert.ok(!alice.frames.some(frame => ['client-typing', 'Message'].includes(frame.event)));
  console.log('PASS whisper, private delivery, source exclusion and Echo decryption');

  await publish(alice.page, 'plaintext-probe', 'reject me', 400);
  await publish(alice.page, 'wrapped', 'Wrapped base64');
  await expect(incoming(bob.page, 'encrypted')).toHaveText(['Inside the envelope', 'Wrapped base64']);
  console.log('PASS plaintext refusal and normalized ciphertext');

  const firstID = await bob.page.textContent('#socket-id');
  await bob.page.evaluate(() => window.demoSocket.close(4100, 'test reconnect'));
  await expect(bob.page.locator('#socket-id')).toHaveText(/^\d+\.\d+$/);
  await expect(bob.page.locator('#socket-id')).not.toHaveText(firstID);
  await ready(bob.page);
  const secondID = await bob.page.textContent('#socket-id');
  assert.match(secondID, /^\d+\.\d+$/);
  assert.ok(bob.sockets.length > 1);
  await publish(alice.page, 'plain', 'After reconnect');
  await expect(incoming(bob.page, 'plain')).toHaveText(['Hello Bob', 'After reconnect']);
  console.log('PASS automatic reconnect, new socket ID, fresh grants and delivery');

  const before = bob.frames.length;
  const current = bob.sockets.at(-1);
  // Drop the first acknowledgment after the host has already revoked access.
  await bob.page.route('**/revoke', async route => {
    const result = await route.fetch();
    assert.equal(result.status(), 204);
    await route.fulfill({ status: 502, body: 'Lost acknowledgment' });
  }, { times: 1 });
  await bob.page.click('#revoke');
  await ready(bob.page, 'unconfirmed');
  await expect(bob.page.locator('#send')).toBeDisabled();
  await expect(bob.page.locator('#revoke')).toHaveText('Retry revocation');
  await bob.page.click('#revoke');
  await ready(bob.page, 'revoked');
  await expect(bob.page.locator('#error')).toBeEmpty();
  await publish(alice.page, 'plain', 'After revoke');
  await publish(alice.page, 'encrypted', 'Also withheld');
  await publish(alice.page, 'marker', 'Still connected');
  await expect(incoming(alice.page, 'plain').last()).toHaveText('After revoke');
  await expect(incoming(alice.page, 'encrypted').last()).toHaveText('Also withheld');
  for (const viewer of [guest, bob]) {
    await expect(viewer.page.locator('[data-event=marker]').first()).toContainText('Still connected');
  }
  assert.equal(current.isClosed(), false);
  assert.equal(await bob.page.textContent('#socket-id'), secondID);
  assert.deepEqual(bob.unsubscribed, [], 'A local unsubscribe would hide failed server revocation');
  assert.ok(!bob.frames.slice(before).some(frame => frame.event === 'Message'));
  assert.ok(!guest.frames.some(frame => frame.event === 'Message' || frame.event === 'client-typing'));
  console.log('PASS revocation on a live socket with public marker and authorized recipient');

  await bob.page.evaluate(() => window.demoSocket.close(4100, 'reconnect after revocation'));
  await expect(bob.page.locator('[data-event=denied]')).toHaveCount(2);
  await ready(bob.page, 'revoked');
  assert.notEqual(await bob.page.textContent('#socket-id'), secondID);
  await expect(bob.page.locator('#error')).toBeEmpty();
  await expect(bob.page.locator('#send')).toBeDisabled();
  assert.deepEqual(errors, []);
  console.log('PASS revoked client reconnects with only public access');
} finally {
  try {
    await browser?.close();
  } finally {
    if (demo.exitCode === null) demo.kill('SIGTERM');
    const [code, signal] = await closed;
    assert.equal(code, 0, 'Demo shutdown failed ' + (signal ?? code));
  }
}
