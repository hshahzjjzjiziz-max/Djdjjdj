// ===== signaling-server.js =====
// Крошечный сервер-посредник для мультиплеера "Лес Теней".
//
// Что он делает: сводит хоста и гостя по короткому коду комнаты
// (например "WOLF-EMBER-47") и передаёт между ними служебные сообщения
// WebRTC (offer/answer/ICE), чтобы они смогли установить прямое P2P
// соединение. САМА игра (все сообщения игрового процесса) через этот
// сервер НЕ идёт — он нужен только на секунду в момент подключения.
//
// Деплой: Glitch / Render / Railway / любой хостинг с Node.js.
// Локально: node server.js (слушает process.env.PORT || 3001).

const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3001;
const MAX_GUESTS_PER_ROOM = 3;

// code -> { hostWs, guests: Map(guestId -> guestWs), nextGuestId }
const rooms = new Map();

const wss = new WebSocketServer({ port: PORT });
console.log(`[signaling] слушаю порт ${PORT}`);

function safeSend(ws, obj) {
    if (ws && ws.readyState === ws.OPEN) {
        try { ws.send(JSON.stringify(obj)); } catch (e) {}
    }
}

wss.on('connection', (ws) => {
    ws.role = null;   // 'host' | 'guest'
    ws.code = null;
    ws.guestId = null;

    ws.on('message', (raw) => {
        let msg;
        try { msg = JSON.parse(raw); } catch (e) { return; }

        // ---- Хост регистрирует комнату ----
        if (msg.type === 'host') {
            const code = String(msg.code || '').toUpperCase();
            if (!code) return;
            if (rooms.has(code)) {
                safeSend(ws, { type: 'host-error', reason: 'code-taken' });
                return;
            }
            rooms.set(code, { hostWs: ws, guests: new Map(), nextGuestId: 1 });
            ws.role = 'host';
            ws.code = code;
            safeSend(ws, { type: 'host-ok', code });
            return;
        }

        // ---- Гость просится в комнату ----
        if (msg.type === 'join') {
            const code = String(msg.code || '').toUpperCase();
            const room = rooms.get(code);
            if (!room) {
                safeSend(ws, { type: 'join-error', reason: 'not-found' });
                return;
            }
            if (room.guests.size >= MAX_GUESTS_PER_ROOM) {
                safeSend(ws, { type: 'join-error', reason: 'full' });
                return;
            }
            const guestId = room.nextGuestId++;
            room.guests.set(guestId, ws);
            ws.role = 'guest';
            ws.code = code;
            ws.guestId = guestId;
            safeSend(ws, { type: 'join-ok', guestId });
            safeSend(room.hostWs, { type: 'guest-connecting', guestId });
            return;
        }

        // ---- Служебные сообщения WebRTC (offer/answer/ICE) ----
        if (msg.type === 'signal') {
            const room = rooms.get(ws.code);
            if (!room) return;
            if (ws.role === 'host') {
                // хост адресует конкретному гостю по id
                const guestWs = room.guests.get(msg.to);
                safeSend(guestWs, { type: 'signal', payload: msg.payload });
            } else if (ws.role === 'guest') {
                // гость всегда шлёт хосту, сервер подписывает, от кого
                safeSend(room.hostWs, { type: 'signal', from: ws.guestId, payload: msg.payload });
            }
            return;
        }
    });

    ws.on('close', () => {
        if (ws.role === 'host' && ws.code) {
            const room = rooms.get(ws.code);
            if (room) {
                for (const [, guestWs] of room.guests) {
                    safeSend(guestWs, { type: 'host-left' });
                }
                rooms.delete(ws.code);
            }
        } else if (ws.role === 'guest' && ws.code) {
            const room = rooms.get(ws.code);
            if (room) {
                room.guests.delete(ws.guestId);
                safeSend(room.hostWs, { type: 'guest-signal-closed', guestId: ws.guestId });
            }
        }
    });
});
