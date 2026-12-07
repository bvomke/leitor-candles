'use strict';

// Leitor de Candles — servidor para Render/Node.js 18+.
// Instalação: npm install | Inicialização: npm start
const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT = Number(process.env.PORT || 3000);
const TWELVEDATA_KEY = process.env.TWELVEDATA_KEY || '';
const TWELVEDATA_STREAM = process.env.TD_STREAM === '1';
const INDEX_FILE = path.join(__dirname, 'index.html');
const MAX_ASSETS_PER_CLIENT = 12;

const CRYPTO_SYMBOLS = {
  'BTC/USD': 'BTCUSDT', 'ETH/USD': 'ETHUSDT', 'LTC/USD': 'LTCUSDT',
  'XRP/USD': 'XRPUSDT', 'SOL/USD': 'SOLUSDT', 'ADA/USD': 'ADAUSDT',
  'DOGE/USD': 'DOGEUSDT', 'BNB/USD': 'BNBUSDT'
};
const TWELVEDATA_SYMBOLS = {
  'Ouro': 'XAU/USD', 'Prata': 'XAG/USD',
  'Apple': 'AAPL', 'Tesla': 'TSLA', 'Amazon': 'AMZN',
  'Google': 'GOOGL', 'Microsoft': 'MSFT', 'Meta': 'META',
  'Netflix': 'NFLX', 'Nvidia': 'NVDA', 'Nike': 'NKE',
  'Coca-Cola': 'KO', 'Intel': 'INTC', 'Alibaba': 'BABA'
};
const FOREX_PAIR = /^[A-Z]{3}\/[A-Z]{3}$/;

function resolveFeed(asset) {
  if (CRYPTO_SYMBOLS[asset]) return { provider: 'Binance', symbol: CRYPTO_SYMBOLS[asset] };
  const symbol = TWELVEDATA_SYMBOLS[asset] || (FOREX_PAIR.test(asset) ? asset : null);
  if (symbol && TWELVEDATA_KEY) return { provider: 'Twelve Data', symbol };
  return null;
}

const feeds = new Map();
const twelveDataFeeds = new Set();

function sendToSubscribers(feed, message) {
  const payload = JSON.stringify({ ...message, asset: feed.asset });
  for (const client of feed.subscribers) {
    if (client.readyState === WebSocket.OPEN) client.send(payload);
  }
}

function storeCandle(feed, candle) {
  let i = feed.candles.length - 1;
  while (i >= 0 && feed.candles[i].t > candle.t) i--;

  if (i >= 0 && feed.candles[i].t === candle.t) {
    feed.candles[i] = candle;
  } else if (i === feed.candles.length - 1) {
    feed.candles.push(candle);
    if (feed.candles.length > 6000) feed.candles.shift();
  } else {
    feed.candles.splice(i + 1, 0, candle);
    if (feed.candles.length > 6000) feed.candles.shift();
  }

  // Agrupa atualizações rápidas para evitar excesso de mensagens WebSocket.
  if (!feed.pending) feed.pending = new Map();
  feed.pending.set(candle.t, candle);
}

setInterval(() => {
  for (const feed of feeds.values()) {
    if (feed.pending && feed.pending.size) {
      sendToSubscribers(feed, { type: 'c', cs: [...feed.pending.values()] });
      feed.pending.clear();
    }
  }
}, 200);

function updateFromPrice(feed, price, timestamp) {
  if (!Number.isFinite(price) || price <= 0) return;
  const minute = Math.floor(timestamp / 60000) * 60000;
  const last = feed.candles[feed.candles.length - 1];
  if (last && minute < last.t) return; // ignora negócio atrasado

  if (last && last.t === minute) {
    storeCandle(feed, {
      t: minute, o: last.o, h: Math.max(last.h, price),
      l: Math.min(last.l, price), c: price
    });
  } else {
    storeCandle(feed, {
      t: minute, o: last ? last.c : price,
      h: price, l: price, c: price
    });
  }
}

async function fetchJson(url) {
  const response = await fetch(url, { headers: { 'User-Agent': 'Leitor-de-Candles/1.0' } });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return response.json();
}

async function loadBinanceHistory(symbol) {
  let endTime = Date.now();
  let candles = [];
  for (let page = 0; page < 4; page++) {
    const url = `https://api.binance.com/api/v3/klines?symbol=${symbol}&interval=1m&limit=1000&endTime=${endTime}`;
    const rows = await fetchJson(url);
    if (!Array.isArray(rows) || rows.length === 0) break;
    candles = rows.map(k => ({
      t: Number(k[0]), o: Number(k[1]), h: Number(k[2]),
      l: Number(k[3]), c: Number(k[4])
    })).concat(candles);
    endTime = Number(rows[0][0]) - 1;
  }
  if (!candles.length) throw new Error('A Binance não retornou candles para este ativo.');
  return candles;
}

async function loadTwelveDataHistory(symbol) {
  if (!TWELVEDATA_KEY) throw new Error('Configure TWELVEDATA_KEY para consultar Forex.');
  // 1.500 candles de 1 minuto oferecem histórico suficiente para os gráficos de 5/15 min.
  const url = `https://api.twelvedata.com/time_series?symbol=${encodeURIComponent(symbol)}&interval=1min&outputsize=1500&order=asc&timezone=UTC&apikey=${encodeURIComponent(TWELVEDATA_KEY)}`;
  const data = await fetchJson(url);
  if (!Array.isArray(data.values)) throw new Error(data.message || 'A Twelve Data não retornou candles.');
  return data.values.map(v => ({
    t: Date.parse(v.datetime.replace(' ', 'T') + 'Z'),
    o: Number(v.open), h: Number(v.high), l: Number(v.low), c: Number(v.close)
  })).filter(c => Number.isFinite(c.t) && [c.o, c.h, c.l, c.c].every(Number.isFinite));
}

function startBinanceStream(feed) {
  const symbol = feed.route.symbol.toLowerCase();
  const url = `wss://stream.binance.com:9443/stream?streams=${symbol}@kline_1m/${symbol}@aggTrade`;
  const socket = new WebSocket(url);
  feed.socket = socket;
  socket.on('message', raw => {
    try {
      const packet = JSON.parse(raw);
      const event = packet.data;
      if (!event) return;
      if (event.e === 'aggTrade') {
        updateFromPrice(feed, Number(event.p), Number(event.T));
      } else if (event.e === 'kline' && event.k) {
        const k = event.k;
        if (k.x || !feed.candles.some(c => c.t === Number(k.t))) {
          storeCandle(feed, {
            t: Number(k.t), o: Number(k.o), h: Number(k.h),
            l: Number(k.l), c: Number(k.c)
          });
        }
      }
    } catch (error) {
      console.error(`Mensagem inválida da Binance (${feed.asset}):`, error.message);
    }
  });
  socket.on('close', () => {
    if (feeds.get(feed.asset) === feed) setTimeout(() => startBinanceStream(feed), 3000);
  });
  socket.on('error', error => console.error(`WebSocket Binance (${feed.asset}):`, error.message));
}

function startTwelveDataFeed(feed) {
  if (TWELVEDATA_STREAM) {
    const socket = new WebSocket(`wss://ws.twelvedata.com/v1/quotes/price?apikey=${encodeURIComponent(TWELVEDATA_KEY)}`);
    feed.socket = socket;
    socket.on('open', () => socket.send(JSON.stringify({
      action: 'subscribe', params: { symbols: feed.route.symbol }
    })));
    socket.on('message', raw => {
      try {
        const message = JSON.parse(raw);
        if (message.event === 'price') {
          updateFromPrice(feed, Number(message.price), Number(message.timestamp || Date.now() / 1000) * 1000);
        }
      } catch (error) {
        console.error(`Mensagem inválida da Twelve Data (${feed.asset}):`, error.message);
      }
    });
    socket.on('close', () => {
      if (feeds.get(feed.asset) === feed) setTimeout(() => startTwelveDataFeed(feed), 3000);
    });
    socket.on('error', error => console.error(`WebSocket Twelve Data (${feed.asset}):`, error.message));
  } else {
    // No plano sem streaming, consulta um ativo por vez para respeitar limites de API.
    twelveDataFeeds.add(feed);
  }
}

setInterval(async () => {
  const active = [...twelveDataFeeds].filter(feed => feed.subscribers.size > 0);
  if (!active.length) return;
  const feed = active.shift();
  twelveDataFeeds.delete(feed);
  twelveDataFeeds.add(feed);
  try {
    const url = `https://api.twelvedata.com/price?symbol=${encodeURIComponent(feed.route.symbol)}&apikey=${encodeURIComponent(TWELVEDATA_KEY)}`;
    const data = await fetchJson(url);
    if (data.price) updateFromPrice(feed, Number(data.price), Date.now());
    else if (data.message) console.warn(`Twelve Data (${feed.asset}): ${data.message}`);
  } catch (error) {
    console.error(`Falha ao atualizar ${feed.asset}:`, error.message);
  }
}, 9000);

async function addSubscription(client, asset) {
  const route = resolveFeed(asset);
  const sendError = message => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(JSON.stringify({ type: 'err', asset, message }));
    }
  };
  if (!route) {
    return sendError(TWELVEDATA_KEY
      ? 'Ativo sem integração de cotação neste servidor.'
      : 'Forex exige a variável TWELVEDATA_KEY no Render.');
  }

  let feed = feeds.get(asset);
  if (!feed) {
    feed = { asset, route, candles: [], subscribers: new Set(), pending: new Map() };
    feed.historyPromise = (async () => {
      feed.candles = route.provider === 'Binance'
        ? await loadBinanceHistory(route.symbol)
        : await loadTwelveDataHistory(route.symbol);
      if (route.provider === 'Binance') startBinanceStream(feed);
      else startTwelveDataFeed(feed);
    })();
    feeds.set(asset, feed);
  }

  try {
    await feed.historyPromise;
  } catch (error) {
    if (feeds.get(asset) === feed) feeds.delete(asset);
    twelveDataFeeds.delete(feed);
    console.error(`Não foi possível carregar ${asset}:`, error.message);
    return sendError(error.message);
  }

  if (client.readyState !== WebSocket.OPEN || !client.wantedAssets.has(asset) || client.subscribedFeeds.has(feed)) return;
  feed.subscribers.add(client);
  client.subscribedFeeds.add(feed);
  client.send(JSON.stringify({
    type: 'hist', asset, provider: route.provider, candles: feed.candles
  }));
}

const server = http.createServer((request, response) => {
  const pathname = new URL(request.url, 'http://localhost').pathname;
  if (pathname === '/health') {
    response.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
    response.end(JSON.stringify({ ok: true, service: 'leitor-de-candles' }));
    return;
  }
  if (pathname !== '/' && pathname !== '/index.html') {
    response.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    response.end('Não encontrado');
    return;
  }
  fs.readFile(INDEX_FILE, (error, content) => {
    if (error) {
      response.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
      response.end('Não foi possível carregar index.html.');
      return;
    }
    response.writeHead(200, {
      'Content-Type': 'text/html; charset=utf-8',
      'Cache-Control': 'no-store'
    });
    response.end(content);
  });
});

const webSocketServer = new WebSocket.Server({ server, path: '/ws' });
webSocketServer.on('connection', client => {
  client.subscribedFeeds = new Set();
  client.wantedAssets = new Set();

  client.on('message', async raw => {
    try {
      const message = JSON.parse(raw.toString());
      if (!message.sub) return;
      const requested = [...new Set([].concat(message.sub).filter(x => typeof x === 'string'))];
      const selected = requested.slice(0, MAX_ASSETS_PER_CLIENT);
      client.wantedAssets = new Set(selected);

      for (const feed of client.subscribedFeeds) {
        if (!client.wantedAssets.has(feed.asset)) {
          feed.subscribers.delete(client);
          client.subscribedFeeds.delete(feed);
        }
      }
      for (const excess of requested.slice(MAX_ASSETS_PER_CLIENT)) {
        if (client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify({ type: 'err', asset: excess, message: `Limite de ${MAX_ASSETS_PER_CLIENT} ativos monitorados por conexão.` }));
        }
      }

      for (const asset of selected) {
        if ([...client.subscribedFeeds].some(feed => feed.asset === asset)) continue;
        const route = resolveFeed(asset);
        await addSubscription(client, asset);
        // O intervalo reduzido evita exceder o limite comum de chamadas da Twelve Data.
        if (route && route.provider === 'Twelve Data' && !TWELVEDATA_STREAM) {
          await new Promise(resolve => setTimeout(resolve, 7500));
        }
      }
    } catch (error) {
      console.error('Mensagem WebSocket inválida:', error.message);
    }
  });

  client.on('close', () => {
    for (const feed of client.subscribedFeeds) feed.subscribers.delete(client);
    client.subscribedFeeds.clear();
  });
});

server.listen(PORT, () => {
  console.log(`Leitor de Candles disponível na porta ${PORT}.`);
  console.log(TWELVEDATA_KEY
    ? 'Integração Twelve Data habilitada para Forex e ativos configurados.'
    : 'TWELVEDATA_KEY não configurada: Forex ficará sem cotação real; cripto usa Binance.');
});
