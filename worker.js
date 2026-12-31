export class GameRoom {
  constructor(state, env) {
    this.state = state;
    this.players = new Map(); // socket -> name
  }

  async fetch(request) {
    const url = new URL(request.url);
    const playerName = url.searchParams.get("name") || "Игрок";

    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket", { status: 426 });
    }

    if (this.players.size >= 4) {
      return new Response("Комната заполнена", { status: 403 });
    }

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    server.accept();

    this.players.set(server, playerName);

    const broadcastAll = (payload, exclude = null) => {
      const msg = JSON.stringify(payload);
      for (const [sock] of this.players) {
        if (sock !== exclude && sock.readyState === 1) {
          sock.send(msg);
        }
      }
    };

    const sendSystem = (text) => {
      const names = Array.from(this.players.values());
      broadcastAll({
        type: "system",
        message: text,
        playersCount: names.length,
        players: names,
      });
    };

    sendSystem(`${playerName} присоединился к игре`);

    server.addEventListener("message", (event) => {
      try {
        const data = JSON.parse(event.data);
        broadcastAll({ ...data, sender: playerName }, server);
      } catch (_) {}
    });

    server.addEventListener("close", () => {
      this.players.delete(server);
      if (this.players.size > 0) {
        sendSystem(`${playerName} покинул игру`);
      }
    });

    return new Response(null, { status: 101, webSocket: client });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const corsHeaders = {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type",
    };

    if (request.method === "OPTIONS") {
      return new Response(null, { headers: corsHeaders });
    }

    if (url.pathname === "/create") {
      const roomId = Math.random().toString(36).substring(2, 6).toUpperCase();
      return new Response(JSON.stringify({ roomId }), {
        headers: { ...corsHeaders, "Content-Type": "application/json" },
      });
    }

    if (url.pathname === "/ws") {
      const roomId = url.searchParams.get("room")?.toUpperCase();
      if (!roomId) return new Response("No room", { status: 400 });

      // Получаем уникальный объект комнаты по её коду (единый для всего мира!)
      const id = env.ROOMS.idFromName(roomId);
      const roomObject = env.ROOMS.get(id);
      return roomObject.fetch(request);
    }

    return new Response("Сервер игры в Дурака (Durable Objects) работает!", { headers: corsHeaders });
  },
};

