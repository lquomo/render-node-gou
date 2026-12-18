const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');
const UUID = process.env.UUID || '5ef611bd-7ed9-407e-b3bc-854dabb53c03';
const PORT = process.env.PORT || 10000;
const server = http.createServer((req,res)=>{res.writeHead(200,{'Content-Type':'text/plain'});res.end('Hello world!');});
const wss = new WebSocketServer({ server });
wss.on('connection', (ws)=>{
  let remote=null, headerDone=false; const queue=[];
  ws.on('message', (data)=>{
    const buf = Buffer.isBuffer(data)?data:Buffer.from(data);
    if(!headerDone){
      if(buf.length<18) return;
      const uuid=[...buf.slice(1,17)].map((b,i)=>b.toString(16).padStart(2,'0')+([3,5,7,9].includes(i)?'-':'')).join('');
      if(uuid!==UUID){ws.close();return;}
      let i=17; const optLen=buf[i]; i+=1+optLen;
      const cmd=buf[i]; i+=1; if(cmd!==1){ws.close();return;}
      const port=(buf[i]<<8)|buf[i+1]; i+=2;
      const atyp=buf[i]; i+=1; let host;
      if(atyp===1){host=[...buf.slice(i,i+4)].join('.');i+=4;}
      else if(atyp===2){const len=buf[i];i+=1;host=buf.slice(i,i+len).toString();i+=len;}
      else if(atyp===3){const parts=[];for(let j=0;j<8;j++){parts.push(((buf[i]<<8)|buf[i+1]).toString(16));i+=2;}host=parts.join(':');}
      else {ws.close();return;}
      headerDone=true;
      ws.send(Buffer.from([buf[0],0]));
      remote=net.connect(port,host,()=>{
        const rest=buf.slice(i); if(rest.length) remote.write(rest);
        for(const q of queue) remote.write(q); queue.length=0;
      });
      remote.on('data',d=>{ if(ws.readyState===1) ws.send(d); });
      remote.on('error',()=>{try{ws.close()}catch{}});
      remote.on('close',()=>{try{ws.close()}catch{}});
    } else if(remote && remote.writable){ remote.write(buf); }
    else queue.push(buf);
  });
  ws.on('close',()=>{try{remote&&remote.destroy()}catch{}});
  ws.on('error',()=>{try{remote&&remote.destroy()}catch{}});
});
server.listen(PORT,()=>console.log('listening',PORT));
