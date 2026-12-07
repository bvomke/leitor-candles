// Servidor do Leitor de Candles: busca preços reais e envia ao app em tempo real.
// Requer Node.js 18+. Uso: npm install && npm start  ->  abra http://localhost:3000
const http = require('http'), fs = require('fs'), path = require('path'), WebSocket = require('ws');
const PORT = process.env.PORT || 3000;
const TDK = process.env.TWELVEDATA_KEY || '';      // chave da Twelve Data (forex, ouro, ações)
const TDWS = process.env.TD_STREAM === '1';        // 1 = WebSocket (plano Pro); senão consulta a cada 10 s

const CRY = { 'BTC/USD': 'BTCUSDT', 'ETH/USD': 'ETHUSDT', 'LTC/USD': 'LTCUSDT', 'XRP/USD': 'XRPUSDT', 'SOL/USD': 'SOLUSDT', 'ADA/USD': 'ADAUSDT', 'DOGE/USD': 'DOGEUSDT', 'BNB/USD': 'BNBUSDT' };
const TD = { 'Ouro': 'XAU/USD', 'Prata': 'XAG/USD', 'Apple': 'AAPL', 'Tesla': 'TSLA', 'Amazon': 'AMZN', 'Google': 'GOOGL', 'Microsoft': 'MSFT', 'Meta': 'META', 'Netflix': 'NFLX', 'Nvidia': 'NVDA', 'Nike': 'NKE', 'Coca-Cola': 'KO', 'Intel': 'INTC', 'Alibaba': 'BABA' };
const FX = /^[A-Z]{3}\/[A-Z]{3}$/;

function route(a) {
  if (CRY[a]) return { p: 'Binance', s: CRY[a] };
  const s = TD[a] || (FX.test(a) ? a : null);
  return s && TDK ? { p: 'Twelve Data', s } : null;
}

const feeds = new Map();
const send = (f, o) => { o.asset = f.a; const m = JSON.stringify(o); f.subs.forEach(w => w.readyState === 1 && w.send(m)); };
function setC(f, c) {
  let i = f.c.length - 1;
  while (i >= 0 && f.c[i].t > c.t) i--;
  if (i >= 0 && f.c[i].t === c.t) f.c[i] = c;
  else if (i === f.c.length - 1) { f.c.push(c); if (f.c.length > 6000) f.c.shift(); }
  else f.c.splice(i + 1, 0, c);
  (f.p || (f.p = new Map())).set(c.t, c); // envia em lotes a cada 200 ms
}
setInterval(() => feeds.forEach(f => { if (f.p && f.p.size) { send(f, { type: 'c', cs: [...f.p.values()] }); f.p.clear(); } }), 200);
function tick(f, price, ms) {
  const t = Math.floor(ms / 60000) * 60000, L = f.c[f.c.length - 1];
  if (L && t < L.t) return; // negócio atrasado de um minuto já fechado
  if (L && L.t === t) setC(f, { t, o: L.o, h: Math.max(L.h, price), l: Math.min(L.l, price), c: price });
  else setC(f, { t, o: L ? L.c : price, h: price, l: price, c: price });
}

async function histB(s) {
  let end = Date.now(), out = [];
  for (let i = 0; i < 4; i++) {
    const r = await (await fetch(`https://api.binance.com/api/v3/klines?symbol=${s}&interval=1m&limit=1000&endTime=${end}`)).json();
    if (!Array.isArray(r) || !r.length) break;
    out = r.map(k => ({ t: k[0], o: +k[1], h: +k[2], l: +k[3], c: +k[4] })).concat(out);
    end = r[0][0] - 1;
  }
  return out;
}
async function histT(s) {
  const j = await (await fetch(`https://api.twelvedata.com/time_series?symbol=${encodeURIComponent(s)}&interval=1min&outputsize=5000&order=asc&timezone=UTC&apikey=${TDK}`)).json();
  if (!j.values) throw new Error(j.message || 'sem dados');
  return j.values.map(v => ({ t: Date.parse(v.datetime.replace(' ', 'T') + 'Z'), o: +v.open, h: +v.high, l: +v.low, c: +v.close }));
}

function liveB(f) {
  const s = f.r.s.toLowerCase(), w = new WebSocket(`wss://stream.binance.com:9443/stream?streams=${s}@kline_1m/${s}@aggTrade`);
  w.on('message', d => { const k = JSON.parse(d).data; if (!k) return; if (k.e === 'aggTrade') tick(f, +k.p, k.T); else if (k.e === 'kline' && (k.k.x || !f.c.some(c => c.t === k.k.t))) { const q = k.k; setC(f, { t: q.t, o: +q.o, h: +q.h, l: +q.l, c: +q.c }); } });
  w.on('close', () => setTimeout(() => liveB(f), 3000));
  w.on('error', () => {});
}
function liveT(f) {
  if (TDWS) {
    const w = new WebSocket(`wss://ws.twelvedata.com/v1/quotes/price?apikey=${TDK}`);
    w.on('open', () => w.send(JSON.stringify({ action: 'subscribe', params: { symbols: f.r.s } })));
    w.on('message', d => { const m = JSON.parse(d); if (m.event === 'price') tick(f, +m.price, (m.timestamp || Date.now() / 1000) * 1000); });
    w.on('close', () => setTimeout(() => liveT(f), 3000));
    w.on('error', () => {});
  } else tdF.add(f);
}
const tdF = new Set(); let tdi = 0;
setInterval(async () => { // plano gratuito: 1 consulta a cada 9 s, revezando entre os ativos
  const a = [...tdF].filter(f => f.subs.size); if (!a.length) return;
  const f = a[tdi++ % a.length];
  try { const j = await (await fetch(`https://api.twelvedata.com/price?symbol=${encodeURIComponent(f.r.s)}&apikey=${TDK}`)).json(); if (j.price) tick(f, +j.price, Date.now()); } catch (e) {}
}, 9000);

async function addSub(w, a) {
  const r = route(a), bad = () => w.readyState === 1 && w.send(JSON.stringify({ type: 'err', asset: a }));
  if (!r) return bad();
  let f = feeds.get(a);
  if (!f) {
    f = { a, r, c: [], subs: new Set() };
    f.rd = (async () => { f.c = r.p === 'Binance' ? await histB(r.s) : await histT(r.s); r.p === 'Binance' ? liveB(f) : liveT(f); })();
    feeds.set(a, f);
  }
  try { await f.rd; } catch (e) { feeds.delete(a); console.log(a, 'erro:', e.message); return bad(); }
  if (w.readyState !== 1 || !w.want.has(a) || w.subs.has(f)) return;
  f.subs.add(w); w.subs.add(f);
  w.send(JSON.stringify({ type: 'hist', asset: a, provider: r.p, candles: f.c }));
}

const srv = http.createServer((q, s) => {
  const icon = q.url.startsWith('/icon.png');
  fs.readFile(path.join(__dirname, icon ? 'icon.png' : 'leitor-v3.html'), (e, d) => {
    s.writeHead(e ? 404 : 200, { 'Content-Type': icon ? 'image/png' : 'text/html; charset=utf-8' });
    s.end(d);
  });
});
const wss = new WebSocket.Server({ server: srv, path: '/ws' });
wss.on('connection', w => {
  w.subs = new Set(); w.want = new Set();
  w.on('message', async m => {
    try {
      const j = JSON.parse(m); if (!j.sub) return;
      const list = [].concat(j.sub).slice(0, 12);
      w.want = new Set(list);
      w.subs.forEach(f => { if (!w.want.has(f.a)) { f.subs.delete(w); w.subs.delete(f); } });
      for (const a of list) {
        if ([...w.subs].some(f => f.a === a)) continue;
        const r = route(a); await addSub(w, a);
        if (r && r.p === 'Twelve Data') await new Promise(k => setTimeout(k, 7500)); // respeita o limite do plano gratuito
      }
    } catch (e) {}
  });
  w.on('close', () => w.subs.forEach(f => f.subs.delete(w)));
});
srv.listen(PORT, () => console.log('Pronto. Abra http://localhost:' + PORT + (TDK ? '' : '  (sem TWELVEDATA_KEY: só cripto ao vivo)')));
