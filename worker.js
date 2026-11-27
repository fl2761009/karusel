import { connect } from 'cloudflare:sockets';

const USER_ID = '31e8ad52-31a3-453a-85b3-c19b9f3002a0';
const PROXY_IP = '';

export default {
  async fetch(request) {
    const upgradeHeader = request.headers.get('Upgrade');
    if (!upgradeHeader || upgradeHeader !== 'websocket') {
      return new Response('OK v2', { status: 200 });
    }

    const webSocketPair = new WebSocketPair();
    const [client, server] = Object.values(webSocketPair);
    server.accept();

    let remoteSocket = null;
    let writer = null;
    let isHeaderParsed = false;

    server.addEventListener('message', (event) => {
      try {
        const chunk = new Uint8Array(event.data);

        // Если соединение уже открыто — пишем напрямую в постоянный writer (V8 сам держит очередь)
        if (isHeaderParsed && writer) {
          writer.write(chunk).catch(() => {
            if (server.readyState === 1) server.close(1011, 'Write failed');
          });
          return;
        }

        // 1. Проверка минимальной длины заголовка VLESS (24 байта)
        if (chunk.byteLength < 24) {
          server.close(1002, 'Invalid VLESS header');
          return;
        }

        const version = chunk.at(0);

        // 2. Сверка UUID (байты 1..16)
        const receivedUuid = formatUUID(chunk.slice(1, 17));
        if (receivedUuid !== USER_ID.toLowerCase()) {
          server.close(1008, 'Unauthorized UUID');
          return;
        }

        const optLength = chunk.at(17);
        const command = chunk.at(18);
        if (command !== 1) {
          server.close(1003, 'Only TCP supported');
          return;
        }

        // 3. Чтение целевого порта и адреса
        let offset = 19 + optLength;
        const port = (chunk.at(offset) << 8) | chunk.at(offset + 1);
        const addrType = chunk.at(offset + 2);
        offset += 3;

        let host = '';
        if (addrType === 1) {
          // IPv4
          host = `${chunk.at(offset)}.${chunk.at(offset + 1)}.${chunk.at(offset + 2)}.${chunk.at(offset + 3)}`;
          offset += 4;
        } else if (addrType === 2) {
          // Доменное имя
          const domainLen = chunk.at(offset);
          offset += 1;
          host = new TextDecoder().decode(chunk.slice(offset, offset + domainLen));
          offset += domainLen;
        } else if (addrType === 3) {
          // IPv6
          const parts = [];
          for (let i = 0; i < 8; i++) {
            parts.push(((chunk.at(offset + i * 2) << 8) | chunk.at(offset + i * 2 + 1)).toString(16));
          }
          host = parts.join(':');
          offset += 16;
        } else {
          server.close(1003, 'Unsupported address type');
          return;
        }

        isHeaderParsed = true;
        const payload = chunk.slice(offset);

        // 4. Отправляем клиенту подтверждение VLESS
        server.send(new Uint8Array([version, 0]));

        // 5. Открываем исходящий TCP-сокет и один раз захватываем writer
        const targetHost = PROXY_IP || host;
        remoteSocket = connect({ hostname: targetHost, port: port });
        writer = remoteSocket.writable.getWriter();

        if (payload.byteLength > 0) {
          writer.write(payload).catch(() => {
            if (server.readyState === 1) server.close(1011, 'Initial write failed');
          });
        }

        // 6. Перенаправляем входящие данные от целевого сервера обратно в WebSocket
        pipeRemoteToWebSocket(remoteSocket, server);
      } catch (err) {
        server.close(1011, err.message);
      }
    });

    server.addEventListener('close', () => {
      if (writer) {
        writer.releaseLock();
        writer = null;
      }
      if (remoteSocket) {
        remoteSocket.close();
      }
    });

    return new Response(null, { status: 101, webSocket: client });
  }
};

async function pipeRemoteToWebSocket(remoteSocket, ws) {
  try {
    const reader = remoteSocket.readable.getReader();
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (ws.readyState === 1) {
        ws.send(value);
      }
    }
  } catch (e) {
    // close
  } finally {
    if (ws.readyState === 1) ws.close();
  }
}

function formatUUID(bytes) {
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}
