// Сервер игры: отдаёт index.html и пересылает данные между игроками
const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const server=http.createServer((req,res)=>{
 if(!['/','/index.html'].includes(req.url.split('?')[0])){res.writeHead(404);return res.end()}
 res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});fs.createReadStream(path.join(__dirname,'index.html')).pipe(res)});
const wss=new WebSocketServer({server,maxPayload:512}),players=new Map();let next=1;
const out=(ws,d)=>{if(ws.readyState===1)ws.send(JSON.stringify(d))};
function all(d,skip){for(const [id,ws] of players)if(id!==skip)out(ws,d)}
wss.on('connection',ws=>{
 if(players.size>=16)return ws.close();
 const id=String(next++);players.set(id,ws);
 ws.on('message',m=>{let d;try{d=JSON.parse(m)}catch(e){return}
  if(!d||!['s','hit','kill'].includes(d.t))return;d.from=id;
  if(d.t==='s')all(d,id);else if(players.has(d.to)&&d.to!==id)out(players.get(d.to),d)});
 ws.on('error',()=>{});
 ws.on('close',()=>{players.delete(id);all({t:'bye',from:id})})});
server.listen(process.env.PORT||3000,()=>console.log('Тулево запущено, порт '+(process.env.PORT||3000)));
