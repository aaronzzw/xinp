import express from 'express';
import cors from 'cors';
import { WebSocketServer, WebSocket } from 'ws';
import http from 'http';
import path from 'path';
import { fileURLToPath } from 'url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const GAMMA_API = 'https://gamma-api.polymarket.com';
const CLOB_API = 'https://clob.polymarket.com';
const CLOB_WS = 'wss://ws-subscriptions-clob.polymarket.com/ws/market';
const BTC_UPDOWN_SLUG = 'btc-updown-15m';

let currentRoundInfo = null;
let polymarketWs = null;
let reconnectTimer = null;
let msgCount = 0;
let lastMsgTime = Date.now();

let liveOrderbook = {
  yes: { bid: 0, ask: 0 },
  no: { bid: 0, ask: 0 },
  ts: 0
};

let pingInterval = null;
let pongReceived = true;

let botStats = {
  balance: 1000.00,
  totalPnl: 0,
  todayPnl: 0,
  wins: 0,
  losses: 0,
  trades: [],
  positionSize: 10,
  profile: 'Core',
  isRunning: false,
  lastUpdate: new Date().toISOString()
};

function computeCurrentRoundSlug() {
  const now = Math.floor(Date.now() / 1000);
  const roundStart = Math.floor(now / 900) * 900;
  return `btc-updown-15m-${roundStart}`;
}

function computeRoundInfo(roundStart) {
  const now = Math.floor(Date.now() / 1000);
  const roundEnd = roundStart + 900;
  const timeToEnd = Math.max(0, roundEnd - now);
  const baseRound = Math.floor(roundStart / 900);
  return { roundEnd, timeToEnd, roundNumber: baseRound % 100 };
}

async function fetchBtcUpdownRound() {
  try {
    const slug = computeCurrentRoundSlug();
    
    const response = await fetch(`${GAMMA_API}/markets?slug=${slug}`, {
      headers: { 'Accept': 'application/json' }
    });
    
    if (!response.ok) {
      throw new Error(`Gamma API returned ${response.status}`);
    }
    
    const data = await response.json();
    if (!data || data.length === 0) {
      return null;
    }
    
    const market = data[0];
    
    let clobTokenIds = [];
    try {
      clobTokenIds = JSON.parse(market.clobTokenIds || '[]');
    } catch (e) {}
    
    const yesTokenId = clobTokenIds[0] || '';
    const noTokenId = clobTokenIds[1] || '';
    
    const roundStart = parseInt(slug.split('-').pop());
    const { roundEnd, timeToEnd, roundNumber } = computeRoundInfo(roundStart);
    
    return {
      slug: market.slug,
      question: market.question,
      roundNumber,
      yesTokenId,
      noTokenId,
      yesPrice: liveOrderbook.yes.bid || 0,
      noPrice: liveOrderbook.no.bid || 0,
      endTime: new Date(roundEnd * 1000).toISOString(),
      timeToEndMs: timeToEnd * 1000,
      timeToEndSec: timeToEnd,
      updatedAt: new Date().toISOString(),
    };
  } catch (error) {
    console.error('Fetch round error:', error.message);
    return null;
  }
}

async function updateCurrentRound() {
  const newRound = await fetchBtcUpdownRound();
  if (newRound) {
    const oldTokenId = currentRoundInfo?.yesTokenId;
    currentRoundInfo = newRound;
    
    if (oldTokenId && oldTokenId !== newRound.yesTokenId) {
      console.log(`[ROUND CHANGE] ${oldTokenId?.slice(0, 16)}... -> ${newRound.yesTokenId?.slice(0, 16)}...`);
      broadcastToAll({ type: 'round_change', round: newRound });
      reconnectPolymarketWs();
    }
  }
  return currentRoundInfo;
}

function broadcastToAll(data) {
  const msg = JSON.stringify(data);
  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(msg);
    }
  });
}

function connectPolymarketWs() {
  if (!currentRoundInfo?.yesTokenId) {
    console.log('No token IDs, skipping WS connect');
    return;
  }
  
  if (polymarketWs) {
    polymarketWs.isIntentionalClose = true;
    polymarketWs.close();
    polymarketWs = null;
  }
  
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
  
  console.log('[WS] Connecting to Polymarket CLOB...');
  const ws = new WebSocket(CLOB_WS, {
    perMessageDeflate: false
  });
  ws.isIntentionalClose = false;
  polymarketWs = ws;
  
  let connectionTime = null;
  let messageCount = 0;
  
  ws.on('open', () => {
    connectionTime = Date.now();
    console.log('[WS] Connected to Polymarket CLOB');
    
    if (ws._socket) {
      ws._socket.setNoDelay(true);
    }
    
    const subscribeMsg = {
      type: 'market',
      assets_ids: [currentRoundInfo.yesTokenId, currentRoundInfo.noTokenId]
    };
    ws.send(JSON.stringify(subscribeMsg));
    console.log(`[WS] Subscribed: YES=${currentRoundInfo.yesTokenId.slice(0,16)}... NO=${currentRoundInfo.noTokenId.slice(0,16)}...`);
    
    if (pingInterval) clearInterval(pingInterval);
  });
  
  ws.on('message', (data) => {
    msgCount++;
    messageCount++;
    const now = Date.now();
    
    try {
      const msg = JSON.parse(data.toString());
      const eventType = msg.event_type;
      const assetId = msg.asset_id;
      
      const isYes = assetId === currentRoundInfo?.yesTokenId;
      const isNo = assetId === currentRoundInfo?.noTokenId;
      
      if (eventType === 'price_change' && msg.price_changes) {
        for (const change of msg.price_changes) {
          const bid = parseFloat(change.best_bid || 0);
          const ask = parseFloat(change.best_ask || 0);
          const changeAsset = change.asset_id;
          
          if (changeAsset === currentRoundInfo?.yesTokenId) {
            if (bid > 0) liveOrderbook.yes.bid = bid;
            if (ask > 0) liveOrderbook.yes.ask = ask;
          } else if (changeAsset === currentRoundInfo?.noTokenId) {
            if (bid > 0) liveOrderbook.no.bid = bid;
            if (ask > 0) liveOrderbook.no.ask = ask;
          }
        }
        liveOrderbook.ts = now;
      }
      
      if (eventType === 'book') {
        const bids = msg.bids || [];
        const asks = msg.asks || [];
        
        let bestBid = 0, bestAsk = 0;
        for (const b of bids) {
          const p = parseFloat(b.price || 0);
          if (p > bestBid) bestBid = p;
        }
        for (const a of asks) {
          const p = parseFloat(a.price || 0);
          if (bestAsk === 0 || p < bestAsk) bestAsk = p;
        }
        
        if (isYes) {
          if (bestBid > 0) liveOrderbook.yes.bid = bestBid;
          if (bestAsk > 0) liveOrderbook.yes.ask = bestAsk;
        } else if (isNo) {
          if (bestBid > 0) liveOrderbook.no.bid = bestBid;
          if (bestAsk > 0) liveOrderbook.no.ask = bestAsk;
        }
        liveOrderbook.ts = now;
      }
      
      broadcastToAll({
        type: 'orderbook',
        yes: liveOrderbook.yes,
        no: liveOrderbook.no,
        ts: liveOrderbook.ts,
        msgRate: Math.round(msgCount / ((now - lastMsgTime) / 1000)) || 0
      });
      
    } catch (e) {}
  });
  
  ws.on('error', (err) => {
    console.error('[WS] Error:', err.message);
  });
  
  ws.on('close', (code, reason) => {
    if (pingInterval) {
      clearInterval(pingInterval);
      pingInterval = null;
    }
    if (!ws.isIntentionalClose) {
      const lifetime = connectionTime ? Date.now() - connectionTime : 0;
      console.log(`[WS] Disconnected (code=${code}, msgs=${messageCount}, lifetime=${lifetime}ms), reconnecting in 5s...`);
      reconnectTimer = setTimeout(connectPolymarketWs, 5000);
    }
  });
}

function reconnectPolymarketWs() {
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
  if (polymarketWs) {
    polymarketWs.isIntentionalClose = true;
    polymarketWs.close();
    polymarketWs = null;
  }
  setTimeout(connectPolymarketWs, 100);
}

setInterval(() => {
  lastMsgTime = Date.now();
  msgCount = 0;
}, 1000);

function startRoundWatcher() {
  updateCurrentRound().then(() => {
    connectPolymarketWs();
  });
  
  setInterval(async () => {
    const timeToEnd = currentRoundInfo?.timeToEndSec || 900;
    if (timeToEnd < 120) {
      await updateCurrentRound();
    }
  }, 5000);
  
  setInterval(updateCurrentRound, 30000);
}

app.get('/api/btc-round', async (req, res) => {
  if (!currentRoundInfo) {
    await updateCurrentRound();
  }
  
  const enriched = {
    ...currentRoundInfo,
    yesPrice: liveOrderbook.yes.bid,
    noPrice: liveOrderbook.no.bid,
    yesBid: liveOrderbook.yes.bid,
    yesAsk: liveOrderbook.yes.ask,
    noBid: liveOrderbook.no.bid,
    noAsk: liveOrderbook.no.ask,
  };
  res.json(enriched);
});

app.get('/api/stats', (req, res) => {
  res.json(botStats);
});

app.get('/api/config/status', (req, res) => {
  res.json({
    api_key: !!process.env.POLYMARKET_API_KEY,
    api_secret: !!process.env.POLYMARKET_API_SECRET,
    passphrase: !!process.env.POLYMARKET_PASSPHRASE,
    wallet_key: !!process.env.WALLET_PRIVATE_KEY
  });
});

app.post('/api/stats', (req, res) => {
  botStats = { ...botStats, ...req.body, lastUpdate: new Date().toISOString() };
  broadcastToAll({ type: 'stats_update', stats: botStats });
  res.json(botStats);
});

app.post('/api/trade', (req, res) => {
  const trade = req.body;
  if (!trade.round || trade.entry === undefined || trade.exit === undefined) {
    return res.status(400).json({ error: 'Missing trade data' });
  }
  
  trade.time = trade.time || new Date().toISOString();
  trade.pnl = trade.pnl || 0;
  
  botStats.trades.unshift(trade);
  if (botStats.trades.length > 100) {
    botStats.trades = botStats.trades.slice(0, 100);
  }
  
  if (trade.pnl >= 0) botStats.wins++;
  else botStats.losses++;
  
  botStats.totalPnl += trade.pnl;
  botStats.todayPnl += trade.pnl;
  botStats.balance += trade.pnl;
  botStats.lastUpdate = new Date().toISOString();
  
  broadcastToAll({ type: 'stats_update', stats: botStats });
  broadcastToAll({ type: 'trade', trade });
  res.json({ success: true, stats: botStats });
});

app.post('/api/stats/reset', (req, res) => {
  botStats = {
    balance: req.body.balance || 1000.00,
    totalPnl: 0,
    todayPnl: 0,
    wins: 0,
    losses: 0,
    trades: [],
    positionSize: req.body.positionSize || 10,
    profile: req.body.profile || 'Core',
    isRunning: false,
    lastUpdate: new Date().toISOString()
  };
  broadcastToAll({ type: 'stats_update', stats: botStats });
  res.json(botStats);
});

const server = http.createServer(app);
const wss = new WebSocketServer({ 
  server, 
  path: '/ws',
  perMessageDeflate: false
});

wss.on('connection', (clientWs, req) => {
  console.log('[CLIENT] Connected');
  
  if (clientWs._socket) {
    clientWs._socket.setNoDelay(true);
  }
  
  if (currentRoundInfo) {
    clientWs.send(JSON.stringify({
      type: 'round_info',
      round: {
        ...currentRoundInfo,
        yesPrice: liveOrderbook.yes.bid,
        noPrice: liveOrderbook.no.bid
      }
    }));
  }
  
  clientWs.send(JSON.stringify({
    type: 'orderbook',
    yes: liveOrderbook.yes,
    no: liveOrderbook.no,
    ts: liveOrderbook.ts
  }));
  
  clientWs.on('message', (message) => {
    try {
      const data = JSON.parse(message);
      if (data.action === 'subscribe_btc' && currentRoundInfo) {
        clientWs.send(JSON.stringify({
          type: 'round_info',
          round: currentRoundInfo
        }));
      }
    } catch (e) {}
  });
  
  clientWs.on('close', () => {
    console.log('[CLIENT] Disconnected');
  });
});

const PORT = process.env.PORT || 5000;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`Dashboard server running on port ${PORT}`);
  startRoundWatcher();
});
