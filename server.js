// Сервер игры: отдаёт index.html и пересылает данные между игроками
const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const crypto=require('crypto'),{DatabaseSync}=require('node:sqlite');
// учёт игроков: id аккаунта = статик
const db=new DatabaseSync(process.env.DB_PATH||path.join(__dirname,'tavern.db'));
db.exec('CREATE TABLE IF NOT EXISTS accounts(id INTEGER PRIMARY KEY AUTOINCREMENT,nick TEXT NOT NULL,nick_key TEXT NOT NULL UNIQUE,salt TEXT NOT NULL,hash TEXT NOT NULL,created_at TEXT DEFAULT CURRENT_TIMESTAMP,last_login TEXT)');
const server=http.createServer((req,res)=>{
 const url=req.url.split('?')[0],name=url==='/'?'index.html':url.slice(1);
 const type={'index.html':'text/html; charset=utf-8','whistle.mp3':'audio/mpeg'}[name],file=path.join(__dirname,name);
 if(!type||!fs.existsSync(file)){res.writeHead(404);return res.end()}
 res.writeHead(200,{'Content-Type':type,'Cache-Control':'no-cache'});fs.createReadStream(file).pipe(res)});
const wss=new WebSocketServer({server,maxPayload:16384}),players=new Map();let next=1;
// пароль админки задаётся только в настройках хостинга (ADMIN_PASSWORD); без него админка выключена
const ADMIN=process.env.ADMIN_PASSWORD;
// убираем отпечатки браузера, если они успели сохраниться
if(db.prepare('PRAGMA table_info(accounts)').all().some(c=>c.name==='fp'))db.exec('ALTER TABLE accounts DROP COLUMN fp');
const out=(ws,d)=>{if(ws.readyState===1)ws.send(JSON.stringify(d))};
function all(d,skip){for(const [id,ws] of players)if(id!==skip&&ws.acc)out(ws,d)}
// Список «статик + ник» лежит в GitHub Gist и переживает перезапуски Render. Паролей в нём нет.
const {GIST_ID,GH_TOKEN}=process.env,USE_GIST=!!(GIST_ID&&GH_TOKEN);let ready=!USE_GIST,saving=Promise.resolve();
async function gist(method,body){const r=await fetch('https://api.github.com/gists/'+GIST_ID,{method,body,signal:AbortSignal.timeout(10000),
 headers:{Authorization:'Bearer '+GH_TOKEN,Accept:'application/vnd.github+json','User-Agent':'tavern-dm'}});
 if(!r.ok)throw Error('GitHub ответил '+r.status);return r.json()}
async function loadList(){try{
 const f=(await gist('GET')).files['players.json'],list=JSON.parse(f&&f.content.trim()||'[]');
 const add=db.prepare("INSERT OR IGNORE INTO accounts(id,nick,nick_key,salt,hash) VALUES(?,?,?,'','')");
 for(const a of list)add.run(a.id,a.nick,a.nick.toLowerCase());
 ready=true;console.log('Список игроков загружен: '+list.length)}
 catch(e){console.error('Не удалось загрузить список: '+e.message);setTimeout(loadList,10000)}}
function saveList(){if(!USE_GIST)return;saving=saving.then(async()=>{
 const content=JSON.stringify(db.prepare('SELECT id,nick FROM accounts ORDER BY id').all(),null,1);
 await gist('PATCH',JSON.stringify({files:{'players.json':{content}}}))})
 .catch(e=>{console.error('Не удалось сохранить список: '+e.message);setTimeout(saveList,30000)})}
if(USE_GIST)loadList();else console.log('GIST_ID и GH_TOKEN не заданы: список пропадёт при перезапуске');
function auth(ws,d){
 const no=err=>out(ws,{t:'auth',ok:false,err});
 if(ws.acc||Date.now()-(ws.tried||0)<1000)return;ws.tried=Date.now();
 if(!ready)return no('Список игроков ещё загружается, попробуй через минуту');
 const nick=String(d.n||'').replace(/[^\p{L}\p{N}_ -]/gu,'').trim().slice(0,16),pw=d.pw;
 if(!nick||typeof pw!=='string'||pw.length<4||pw.length>64)return no('Нужен ник и пароль от 4 символов');
 const key=nick.toLowerCase(),find=db.prepare('SELECT * FROM accounts WHERE nick_key=?');let a=find.get(key);
 const salt=a&&a.salt?a.salt:crypto.randomBytes(16).toString('hex'),hash=crypto.scryptSync(pw,salt,32);
 if(!a){db.prepare('INSERT INTO accounts(nick,nick_key,salt,hash) VALUES(?,?,?,?)').run(nick,key,salt,hash.toString('hex'));a=find.get(key);saveList()}
 // ник из списка после перезапуска: пароль задаётся заново при первом входе
 else if(!a.hash)db.prepare('UPDATE accounts SET salt=?,hash=? WHERE id=?').run(salt,hash.toString('hex'),a.id)
 else if(!crypto.timingSafeEqual(hash,Buffer.from(a.hash,'hex')))return no('Неверный пароль для этого ника');
 if([...players.values()].some(o=>o.acc&&o.acc.id===a.id))return no('Этот ник уже в игре');
 db.prepare('UPDATE accounts SET last_login=CURRENT_TIMESTAMP WHERE id=?').run(a.id);
 const peers=[...players].filter(([,o])=>o.acc).map(([id])=>id);
 ws.acc={id:Number(a.id),nick:a.nick};out(ws,{t:'auth',ok:true,nick:a.nick,st:ws.acc.id,peers});online()}
function online(){all({t:'online',n:[...players.values()].filter(o=>o.acc).length})}
wss.on('connection',ws=>{
 if(players.size>=16)return ws.close();
 const id=String(next++);players.set(id,ws);
 setTimeout(()=>{if(!ws.acc)ws.close()},15000);
 ws.on('message',m=>{let d;try{d=JSON.parse(m)}catch(e){return}
  if(!d)return;if(d.t==='auth')return auth(ws,d);if(!ws.acc)return;
  if(d.t==='rtc'){const to=players.get(d.to);if(to&&to.acc&&to!==ws)out(to,{t:'rtc',from:id,sdp:d.sdp,ice:d.ice});return}
  if(m.length>1024)return;
  if(d&&d.t==='admin'){ws.admin=!!ADMIN&&d.pw===ADMIN;return out(ws,{t:'admin',ok:ws.admin})}
  if(d&&d.t==='chat'){const now=Date.now();if(typeof d.m!=='string'||now-(ws.said||0)<800)return;ws.said=now;
   return all({t:'chat',from:id,n:ws.acc.nick,st:ws.acc.id,m:d.m.slice(0,100)},id)}
  if(!d||!['s','hit','kill'].includes(d.t))return;d.from=id;if(d.t==='s')d.n=ws.acc.nick;
  if(d.t==='s'){if(!ws.admin)delete d.inv;all(d,id)}else if(players.has(d.to)&&d.to!==id)out(players.get(d.to),d)});
 ws.on('error',()=>{});
 ws.on('close',()=>{players.delete(id);all({t:'bye',from:id});online()})});
server.listen(process.env.PORT||3000,()=>console.log('Пивная Таверна ДМ запущена, порт '+(process.env.PORT||3000)));
