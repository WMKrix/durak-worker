// Cloudflare Worker: WebSocket relay for Durak and 101.
// Existing Durable Object binding and migration are preserved.
const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type',
  'Cache-Control': 'no-store'
};
const ROOM = /^[A-Z0-9]{4}$/;
const RESERVED = new Set(['welcome', 'system', 'pong']);
const json = (data, status = 200) => new Response(JSON.stringify(data), {
  status, headers: { ...CORS, 'Content-Type': 'application/json; charset=utf-8' }
});

export class GameRoom {
  constructor(state, env) {
    this.state = state;
    this.players = new Map(); // socket -> {name, token}
    this.identities = new Map(); // reconnect identity, bounded per room
  }

  send(socket, payload) {
    if (socket.readyState !== 1) return;
    try { socket.send(JSON.stringify(payload)); } catch (_) {}
  }

  broadcast(payload, exclude = null) {
    for (const socket of this.players.keys()) {
      if (socket !== exclude) this.send(socket, payload);
    }
  }

  system(message) {
    const players = [...this.players.values()].map(p => p.name);
    this.broadcast({ type: 'system', message, playersCount: players.length,
      players, host: players[0] || null, protocol: 2 });
  }

  remove(socket) {
    const player = this.players.get(socket);
    if (!player) return;
    this.players.delete(socket);
    this.system(`${player.name} покинул игру`);
  }

  async fetch(request) {
    const url = new URL(request.url);
    if ((request.headers.get('Upgrade') || '').toLowerCase() !== 'websocket') {
      return json({ error: 'Expected WebSocket' }, 426);
    }
    // Session tokens are optional. The legacy Durak client need not supply one.
    const rawToken = url.searchParams.get('session') || '';
    const token = /^[a-f0-9]{32}$/i.test(rawToken) ? rawToken : null;
    const previous = token ? [...this.players].find(([, p]) => p.token === token) : null;
    if (this.players.size >= 4 && !previous) return json({ error: 'Комната заполнена' }, 403);

    const used = new Set([...this.players.values()].map(p => p.name));
    const reserved = new Set(this.identities.values());
    const requested = (url.searchParams.get('name') || 'Игрок').trim().slice(0, 24) || 'Игрок';
    let name = previous?.[1].name || (token && this.identities.get(token)) || requested;
    if (!previous && (used.has(name) || (!this.identities.has(token) && reserved.has(name)))) {
      let i = 2;
      do { name = `${requested.slice(0, 24 - String(i).length - 1)}#${i++}`; }
      while (used.has(name) || reserved.has(name));
    }
    if (token) {
      this.identities.set(token, name);
      if (this.identities.size > 128) {
        for (const key of this.identities.keys()) {
          if (key !== token && ![...this.players.values()].some(p => p.token === key)) {
            this.identities.delete(key);
            break;
          }
        }
      }
    }

    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    const player = { name, token };
    if (previous) {
      // Replace a stale socket without moving the host to the end of the roster.
      this.players = new Map([...this.players].map(([sock, p]) =>
        sock === previous[0] ? [server, player] : [sock, p]));
      try { previous[0].close(4001, 'Session replaced'); } catch (_) {}
    } else {
      this.players.set(server, player);
    }

    server.addEventListener('message', event => {
      if (!this.players.has(server) || typeof event.data !== 'string' || event.data.length > 65536) return;
      let data;
      try { data = JSON.parse(event.data); } catch (_) { return; }
      if (!data || typeof data !== 'object' || Array.isArray(data) || typeof data.type !== 'string') return;
      if (data.type === 'ping') { this.send(server, { type: 'pong' }); return; }
      if (RESERVED.has(data.type)) return;
      if (data.type.startsWith('101/')) {
        const host = this.players.values().next().value?.name;
        if (['101/state', '101/error'].includes(data.type) && host !== name) return;
        // Never trust client-provided identity. Preserve the old sender field.
        this.broadcast({ ...data, from: name, sender: name }, server);
      } else {
        // Keep the original relay behavior for existing Durak clients.
        this.broadcast({ ...data, sender: name }, server);
      }
    });
    server.addEventListener('close', () => {
      this.remove(server);
      try { server.close(); } catch (_) {}
    });
    server.addEventListener('error', () => {
      this.remove(server);
      try { server.close(1011, 'Socket error'); } catch (_) {}
    });

    this.send(server, { type: 'welcome', yourName: name, protocol: 2 });
    this.system(`${name} ${previous ? 'восстановил соединение' : 'присоединился к игре'}`);
    return new Response(null, { status: 101, webSocket: client });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS });
    if (url.pathname === '/health') {
      const ok = Boolean(env.ROOMS && typeof env.ROOMS.idFromName === 'function');
      return json({ ok, protocol: 2, binding: ok ? 'ROOMS' : 'missing' }, ok ? 200 : 503);
    }
    if (url.pathname === '/create') {
      if (!['GET', 'POST'].includes(request.method)) return json({ error: 'Method not allowed' }, 405);
      if (!env.ROOMS) return json({ error: 'Durable Object binding ROOMS is missing' }, 503);
      // Four base-36 characters, including leading zeroes.
      const random = crypto.getRandomValues(new Uint32Array(1))[0];
      const roomId = (random % (36 ** 4)).toString(36).padStart(4, '0').toUpperCase();
      return json({ roomId });
    }
    if (url.pathname === '/ws') {
      const room = (url.searchParams.get('room') || '').toUpperCase();
      if (!ROOM.test(room)) return json({ error: 'Invalid room code' }, 400);
      if (!env.ROOMS) return json({ error: 'Durable Object binding ROOMS is missing' }, 503);
      // New 101 rooms are isolated from legacy Durak rooms with the same code.
      const key = url.searchParams.get('game') === '101' ? `101:${room}` : room;
      try { return await env.ROOMS.get(env.ROOMS.idFromName(key)).fetch(request); }
      catch (error) {
        console.error('Room connection failed', error);
        return json({ error: 'Durable Object connection failed' }, 502);
      }
    }
    return new Response('WMKRIX Games Worker — protocol 2 OK', { headers: { ...CORS, 'Content-Type': 'text/plain; charset=utf-8' } });
  }
};
