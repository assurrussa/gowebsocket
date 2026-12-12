'use strict';

const el = id => document.getElementById(id);
const names = { alice: 'Alice', bob: 'Bob', guest: 'Guest' };
const requested = new URLSearchParams(location.search).get('user');
const user = Object.hasOwn(names, requested) ? requested : 'alice';
const peer = user === 'alice' ? 'bob' : 'alice';
el('user').value = user;
el('user').onchange = event => location.search = '?user=' + event.target.value;
el('second-tab').href = '/?user=' + peer;
el('second-tab').textContent = 'Open ' + names[peer] + '’s tab ↗';

function journal(event, text) {
  const item = document.createElement('li');
  item.dataset.event = event;
  const time = document.createElement('time');
  time.textContent = new Date().toTimeString().slice(0, 8);
  item.append(time, text);
  el('journal').prepend(item);
  if (el('journal').childElementCount > 100) el('journal').lastChild.remove();
}

function report(error) {
  el('error').textContent = error.message;
  journal('error', error.message);
}

async function post(url, fields) {
  const response = await fetch(url, { method: 'POST', body: new URLSearchParams({ user, ...fields }) });
  if (!response.ok) {
    const error = new Error(url + ' returned HTTP ' + response.status);
    error.status = response.status;
    throw error;
  }
  return response;
}

function message(direction, mode, payload) {
  const item = document.createElement('li');
  item.dataset.direction = direction;
  item.dataset.mode = mode;
  const sender = document.createElement('small');
  sender.textContent = (names[payload.user] || 'Unknown') + (mode === 'encrypted' ? ' · Encrypted' : '');
  const body = document.createElement('div');
  body.className = 'body';
  body.textContent = payload.text;
  item.append(sender, body);
  const list = el('messages');
  list.append(item);
  if (list.childElementCount > 100) list.firstChild.remove();
  list.scrollTop = list.scrollHeight;
  journal(direction, direction + ' · ' + mode);
}

const ready = id => el(id).dataset.state === 'ready';
let publishing = false;
let revocation = '';
function updateControls() {
  const available = !revocation && ready(el('encrypted').checked ? 'vault' : 'room');
  el('text').disabled = !available;
  el('send').disabled = !available || publishing;
  el('revoke').textContent = revocation === 'unconfirmed' ? 'Retry revocation' : 'Revoke my access';
  el('revoke').disabled = revocation ? revocation !== 'unconfirmed' : !ready('room') && !ready('vault');
}

function state(id, value) {
  if (revocation && (id === 'room' || id === 'vault')) value = revocation;
  el(id).dataset.state = value;
  el(id).textContent = value;
  updateControls();
}

// A 403 is already shown in the journal. The badge can also read "revoked".
const expectedDenials = new Set();
function observe(id, channel) {
  return channel.subscribed(() => {
    state(id, 'ready');
    journal('ready', id + ' subscribed');
  }).error(() => {
    if (expectedDenials.delete(id)) return;
    state(id, 'error');
    report(new Error('Could not subscribe to ' + id));
  });
}

async function start() {
  const response = await fetch('/config');
  if (!response.ok) throw new Error('Unable to load the demo configuration');
  const { key, host, port, tls } = await response.json();
  const client = new Pusher(key, {
    cluster: 'mt1', wsHost: host, wsPort: port, wssPort: port,
    enabledTransports: ['ws', 'wss'], forceTLS: tls, disableStats: true,
    channelAuthorization: {
      async customHandler({ socketId, channelName }, done) {
        const current = () => client.connection.state === 'connected' && client.connection.socket_id === socketId;
        let grant;
        try {
          const res = await post('/broadcasting/auth', { socket_id: socketId, channel_name: channelName });
          grant = await res.json();
        } catch (error) {
          if (!current()) return;
          if (error.status === 403) {
            const id = channelName === 'private-room' ? 'room' : 'vault';
            expectedDenials.add(id);
            state(id, 'denied');
            journal('denied', id + ' denied · HTTP 403');
          }
          done(error, null);
          return;
        }
        // A reconnect starts another grant request for the new socket ID.
        if (current()) done(null, grant);
      },
    },
  });
  const echo = new window.Echo.default({ broadcaster: 'reverb', client });
  function connection(current) {
    const offline = current === 'disconnected' || current === 'failed';
    state('connection', current);
    el('socket-id').textContent = current === 'connected' ? client.connection.socket_id : '';
    el('connect').hidden = !offline;
    el('connect').disabled = !offline;
    el('disconnect').hidden = offline;
    el('typing').textContent = '';
    for (const id of ['room', 'vault', 'status']) state(id, offline ? 'offline' : 'pending');
    journal('connection', current + (tls ? ' · WSS' : ' · WS'));
  }
  client.connection.bind('state_change', ({ current }) => connection(current));
  connection(client.connection.state);
  el('disconnect').onclick = () => echo.disconnect();
  el('connect').onclick = () => client.connect();

  let typingTimer;
  const room = observe('room', echo.private('room'));
  room.listen('.Message', data => message('received', 'plain', data));
  room.listenForWhisper('typing', data => {
    const text = (names[data.user] || 'Someone') + ' is typing…';
    el('typing').textContent = text;
    journal('whisper', text);
    clearTimeout(typingTimer);
    typingTimer = setTimeout(() => { el('typing').textContent = ''; }, 2000);
  });
  observe('vault', echo.encryptedPrivate('vault')).listen('.Message', data => message('received', 'encrypted', data));
  observe('status', echo.channel('status')).listen('.Marker', data => journal('marker', JSON.stringify(data)));

  let lastWhisper = 0;
  el('text').oninput = () => {
    if (ready('room') && !el('encrypted').checked && Date.now() - lastWhisper > 400) {
      room.whisper('typing', { user });
      lastWhisper = Date.now();
    }
  };
  el('encrypted').onchange = updateControls;
  el('composer').onsubmit = async event => {
    event.preventDefault();
    const text = el('text').value.trim();
    if (!text || publishing) return;
    const mode = el('encrypted').checked ? 'encrypted' : 'plain';
    publishing = true;
    updateControls();
    el('error').textContent = '';
    try {
      await post('/publish', { text, mode, socket_id: echo.socketId() });
      message('sent', mode, { user, text });
      if (el('text').value.trim() === text) el('text').value = '';
    } catch (error) {
      report(error);
    } finally {
      publishing = false;
      updateControls();
    }
  };
  el('revoke').onclick = async () => {
    revocation = 'revoking';
    el('error').textContent = '';
    state('room', revocation);
    state('vault', revocation);
    try {
      await post('/revoke', {});
      // Keep the socket and its listeners alive so a late delivery is visible.
      revocation = 'revoked';
      journal('revoked', names[user] + ' lost private access');
    } catch (error) {
      revocation = 'unconfirmed';
      report(error);
    } finally {
      state('room', revocation);
      state('vault', revocation);
    }
  };
}

start().catch(report);
