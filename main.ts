const UUID = Deno.env.get("UUID") || "5ef611bd-7ed9-407e-b3bc-854dabb53c03";
Deno.serve((req) => {
  if (req.headers.get("upgrade") !== "websocket") {
    return new Response("Hello world!", { status: 200 });
  }
  const { socket, response } = Deno.upgradeWebSocket(req);
  let remote: Deno.Conn | null = null;
  let headerDone = false;
  const queue: Uint8Array[] = [];
  socket.binaryType = "arraybuffer";
  socket.onmessage = async (e) => {
    const buf = new Uint8Array(e.data as ArrayBuffer);
    if (!headerDone) {
      if (buf.length < 18) return;
      const uuid = [...buf.slice(1, 17)].map((b, i) => b.toString(16).padStart(2, "0") + ([3,5,7,9].includes(i) ? "-" : "")).join("");
      if (uuid !== UUID) { socket.close(); return; }
      let i = 17;
      const optLen = buf[i]; i += 1 + optLen;
      const cmd = buf[i]; i += 1;
      if (cmd !== 1) { socket.close(); return; }
      const port = (buf[i] << 8) | buf[i + 1]; i += 2;
      const atyp = buf[i]; i += 1;
      let host: string;
      if (atyp === 1) { host = [...buf.slice(i, i + 4)].join("."); i += 4; }
      else if (atyp === 2) { const len = buf[i]; i += 1; host = new TextDecoder().decode(buf.slice(i, i + len)); i += len; }
      else if (atyp === 3) { const parts: string[] = []; for (let j = 0; j < 8; j++) { parts.push(((buf[i] << 8) | buf[i + 1]).toString(16)); i += 2; } host = parts.join(":"); }
      else { socket.close(); return; }
      headerDone = true;
      socket.send(new Uint8Array([buf[0], 0]));
      try {
        remote = await Deno.connect({ hostname: host, port });
      } catch { socket.close(); return; }
      const rest = buf.slice(i);
      if (rest.length) await remote.write(rest);
      for (const q of queue) await remote.write(q);
      queue.length = 0;
      (async () => {
        const rbuf = new Uint8Array(16384);
        try {
          while (true) {
            const n = await remote!.read(rbuf);
            if (n === null) break;
            if (socket.readyState === WebSocket.OPEN) socket.send(rbuf.slice(0, n));
          }
        } catch { }
        try { socket.close(); } catch { }
      })();
    } else if (remote) {
      try { await remote.write(buf); } catch { socket.close(); }
    } else {
      queue.push(buf);
    }
  };
  socket.onclose = () => { try { remote?.close(); } catch { } };
  return response;
});
