const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const PORT=process.env.PORT||3000;
const IDX=path.join(__dirname,'public','index.html');
const srv=http.createServer((req,res)=>{
  if(req.url==='/health'){res.writeHead(200);return res.end('ok')}
  fs.readFile(IDX,(e,d)=>{if(e){res.writeHead(500);return res.end('missing index')}res.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-cache'});res.end(d)})});
const wss=new WebSocketServer({server:srv,maxPayload:64*1024});
const rooms=new Map(); // code -> {docs:Map, clients:Set, chat:[]}
function room(c){if(!rooms.has(c))rooms.set(c,{doc:null,clients:new Set(),chat:[],touched:Date.now()});const r=rooms.get(c);r.touched=Date.now();return r}
function send(ws,o){if(ws.readyState===1)ws.send(JSON.stringify(o))}
wss.on('connection',ws=>{
  ws.alive=true;ws.on('pong',()=>ws.alive=true);ws.room=null;ws.pid=null;
  ws.on('message',buf=>{let m;try{m=JSON.parse(buf)}catch(e){return}
    if(m.t==='join'){const c=String(m.code||'').toUpperCase().slice(0,8);if(!c)return;ws.pid=String(m.pid||'').slice(0,24);ws.room=c;const r=room(c);r.clients.add(ws);
      send(ws,{t:'state',doc:r.doc,exists:r.doc!==null});send(ws,{t:'chat',msgs:r.chat.slice(-40)});return}
    const r=ws.room&&rooms.get(ws.room);if(!r)return;
    if(m.t==='getdoc'){send(ws,{t:'doc',id:m.id,doc:r.doc,exists:r.doc!==null});return}
    if(m.t==='setdoc'){if(typeof m.doc!=='object'||!m.doc)return;r.doc=m.doc;r.clients.forEach(c=>send(c,{t:'state',doc:r.doc,exists:true}));return}
    if(m.t==='chat'){const x={n:String(m.n||'Guest').slice(0,14),t:String(m.text||'').slice(0,300),ts:Date.now()};r.chat.push(x);if(r.chat.length>100)r.chat.shift();r.clients.forEach(c=>send(c,{t:'chat',msgs:r.chat.slice(-40)}));return}
    if(m.t==='ev'){ // room events: relay to everyone else; 'to' filtering done client-side
      const out=JSON.stringify({t:'ev',topic:String(m.topic).slice(0,12),data:m.data,from:ws.pid});
      r.clients.forEach(c=>{if(c!==ws&&c.readyState===1)c.send(out)});return}
  });
  ws.on('close',()=>{if(ws.room&&rooms.has(ws.room))rooms.get(ws.room).clients.delete(ws)});
});
setInterval(()=>{wss.clients.forEach(ws=>{if(!ws.alive)return ws.terminate();ws.alive=false;ws.ping()});
  const now=Date.now();rooms.forEach((r,c)=>{if(!r.clients.size&&now-r.touched>6*3600e3)rooms.delete(c)})},25000);
srv.listen(PORT,()=>console.log('Call Break on '+PORT));
