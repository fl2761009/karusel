import { connect } from 'cloudflare:sockets';

const USER_ID = '31e8ad52-31a3-453a-85b3-c19b9f3002a0';

// Резервный
const PROXY_IP = ''; 

export default {
  async fetch(request) {
    const upgradeHeader = request.headers.get('Upgrade');
    
    // Если это обычный HTTP-запрос—отдаем заглушку обычного сайта
    if (!upgradeHeader || upgradeHeader !== 'websocket') {
      return new Response('OK', { status: 200 });
    }

    const webSocketPair = new WebSocketPair();
    const client = webSocketPair;
    const server = webSocketPair;

    server.accept();

    let remoteSocket = null;
    let isHeaderParsed = false;
 
    server.addEventListener('message', async (event) => {
      try {
        const chunk = new Uint8Array(event.data);

        // Если соединение уже установлено—просто пересылаем байты дальше
        if (isHeaderParsed && remoteSocket) {
          const writer = remoteSocket.writable.getWriter();
          await writer.write(chunk);
          writer.releaseLock();
          return;
        }

        if (chunk.byteLength < 24) {
          server.close(1002, 'Invalid VLESS header');
          return;
        }

        const version = chunk; // 0
        
        // Проверка UUID (байты с 1 по 16)
        const receivedUuid = formatUUID(chunk.slice(1, 17));
        if (receivedUuid !== USER_ID.toLowerCase()) {
          server.close(1008, 'Unauthorized UUID');
          return;
        }

        const optLength = chunk;
        const command = chunk; // 1 = TCP, 2 = UDP
        if (command !== 1) {
          server.close(1003, 'Only TCP supported');
          return;
        }

        let offset = 19 + optLength;
        const port = (chunk << 8) | chunk;
        const addrType = chunk;
        offset += 3;

        let host = '';
        if (addrType === 1) { // IPv4
          host = `${chunk}.${chunk}.${chunk}.${chunk}`;
          offset += 4;
        } else if (addrType === 2) { // Доменное имя
          const domainLen = chunk;
          offset += 1;
          host = new TextDecoder().decode(chunk.slice(offset, offset + domainLen));
          offset += domainLen;
        } else if (addrType === 3) { // IPv6
          const parts = [];
          for (let i = 0; i < 8; i++) {
            parts.push(((chunk << 8) | chunk).toString(16));
          }
          host = parts.join(':');
          offset += 16;
        } else {
          server.close(1003, 'Unsupported address type');
          return;
        }

        isHeaderParsed = true;
        const payload = chunk.slice(offset);

        // 2. Отправляем клиенту подтверждение 
        server.send(new Uint8Array([version, 0]));

        // 3. Открываем исходящее TCP-соединение через API
        const targetHost = PROXY_IP || host;
        remoteSocket = connect({ hostname: targetHost, port: port });

        // send
        if (payload.byteLength > 0) {
          const writer = remoteSocket.writable.getWriter();
          await writer.write(payload);
          writer.releaseLock();
        }

        // read
        pipeRemoteToWebSocket(remoteSocket, server);

      } catch (err) {
        server.close(1011, err.message);
      }
    });

    server.addEventListener('close', () => {
      if (remoteSocket) remoteSocket.close();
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
