// ═══════════════════════════════════════════════════
// PIED DOG — Multiplayer Server
// Handles: REST API + WebSocket game server
// ═══════════════════════════════════════════════════

// Fetch polyfill for Node < 18
if (!globalThis.fetch) {
  import('node-fetch').then(mod => { globalThis.fetch = mod.default; });
}

const express  = require('express');
const cors     = require('cors');
const crypto   = require('crypto');
const http     = require('http');
const { WebSocketServer } = require('ws');
const { createClient } = require('@supabase/supabase-js');

const app    = express();
const server = http.createServer(app);
const wss    = new WebSocketServer({ server });

app.use(cors({
  origin: '*',
  methods: ['GET','POST','PUT','DELETE','OPTIONS'],
  allowedHeaders: ['Content-Type','Authorization','apikey']
}));
app.options('*', cors()); // handle preflight for all routes
app.use(express.json());

const supabase  = createClient(process.env.SUPABASE_URL, process.env.SUPABASE_SERVICE_KEY);
const BOT_TOKEN = process.env.BOT_TOKEN;

// ── In-memory state ───────────────────────────────────
const queues   = {}; // queues[game] = [{ws,userId,username}]
const rooms    = {}; // rooms[roomId] = {game,players,state,...}
const userRoom = {}; // userId -> roomId

const GAME_CONFIG = {
  tictactoe: { entry:500,  prize:'0.1 TON', size:2, moveTime:30 },
  connect4:  { entry:1000, prize:'0.3 TON', size:2, moveTime:30 },
  checkers:  { entry:1500, prize:'0.5 TON', size:2, moveTime:30 },
  chess:     { entry:2000, prize:'1 TON',   size:2, moveTime:30 },
  uno:       { entry:2000, prize:'0.8 TON', size:4, moveTime:30 },
  ludo:      { entry:800,  prize:'0.3 TON', size:2, moveTime:60 },
};

function send(ws, obj) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
}
function broadcastAll(roomId, obj) {
  const room = rooms[roomId];
  if (!room) return;
  room.players.forEach(p => send(p.ws, obj));
}

// ── Tic Tac Toe ───────────────────────────────────────
function checkTTT(board) {
  const lines = [[0,1,2],[3,4,5],[6,7,8],[0,3,6],[1,4,7],[2,5,8],[0,4,8],[2,4,6]];
  for (const [a,b,c] of lines)
    if (board[a] && board[a]===board[b] && board[a]===board[c]) return board[a];
  return board.every(Boolean) ? 'draw' : null;
}
function applyTTT(room, userId, cell) {
  const {board,turn} = room.state;
  if (room.players[turn].userId !== userId) return {error:'Not your turn'};
  if (board[cell]) return {error:'Cell taken'};
  board[cell] = turn===0 ? 'X' : 'O';
  room.state.turn = 1-turn;
  return {board, turn:room.state.turn, winner:checkTTT(board)};
}

// ── Connect Four ──────────────────────────────────────
function checkC4(board) {
  const dirs=[[1,0],[0,1],[1,1],[1,-1]];
  for(let r=0;r<6;r++) for(let c=0;c<7;c++) {
    const v=board[r*7+c]; if(!v) continue;
    for(const [dr,dc] of dirs) {
      let n=1;
      for(let i=1;i<4;i++){const nr=r+dr*i,nc=c+dc*i;if(nr<0||nr>=6||nc<0||nc>=7||board[nr*7+nc]!==v)break;n++;}
      if(n===4) return v;
    }
  }
  return board.every(Boolean)?'draw':null;
}
function applyC4(room, userId, col) {
  const {board,turn} = room.state;
  if(room.players[turn].userId!==userId) return {error:'Not your turn'};
  let row=-1;
  for(let r=5;r>=0;r--){if(!board[r*7+col]){row=r;break;}}
  if(row===-1) return {error:'Column full'};
  board[row*7+col]=turn===0?1:2;
  room.state.turn=1-turn;
  return {board,turn:room.state.turn,winner:checkC4(board),row,col};
}

// ── Matchmaking ───────────────────────────────────────
function tryMatch(game) {
  const cfg=GAME_CONFIG[game], queue=queues[game]||[];
  if(queue.length<cfg.size) return;
  const players=queue.splice(0,cfg.size);
  queues[game]=queue;
  const roomId=crypto.randomUUID();
  let state;
  if(game==='tictactoe') state={board:Array(9).fill(null),turn:0};
  else if(game==='connect4') state={board:Array(42).fill(null),turn:0};
  else if(game==='ludo') state=initLudoState(players);
  else state={board:[],turn:0};
  rooms[roomId]={id:roomId,game,players,state,startedAt:Date.now(),lastMove:Date.now()};
  players.forEach(p=>{userRoom[p.userId]=roomId;});
  players.forEach((p,i)=>{
    send(p.ws,{type:'game_start',roomId,game,
      symbol:game==='tictactoe'?(i===0?'X':'O'):(i===0?1:2),
      playerIndex:i,
      opponent:players[1-i]?.username||'Opponent',
      opponents:players.filter((_,j)=>j!==i).map(q=>q.username),
      yourTurn:i===0,state:rooms[roomId].state,moveTime:cfg.moveTime});
  });
  startTimer(roomId);
  console.log('Room',roomId,game,players.map(p=>p.username).join(' vs '));
}

function startTimer(roomId) {
  const room=rooms[roomId]; if(!room) return;
  clearTimeout(room.timerHandle);
  room.timerHandle=setTimeout(()=>{
    const r=rooms[roomId]; if(!r||r.ended) return;
    const opp=r.players[1-r.state.turn];
    endGame(roomId, opp.userId, 'timeout');
  }, (GAME_CONFIG[rooms[roomId].game].moveTime+2)*1000);
}

function endGame(roomId, winnerUserId, reason) {
  const room=rooms[roomId]; if(!room||room.ended) return;
  room.ended=true; clearTimeout(room.timerHandle);
  const winner=room.players.find(p=>p.userId===winnerUserId);
  const isDraw=winnerUserId==='draw';
  const reward=isDraw?50:150;
  broadcastAll(roomId,{type:'game_over',winner:winnerUserId,
    winnerName:winner?.username||'Unknown',reason,cbtReward:reward});
  if(!isDraw && winnerUserId) {
    supabase.from('users').select('score').eq('telegram_id',winnerUserId).single()
      .then(({data})=>{ if(data) supabase.from('users').update({score:data.score+reward}).eq('telegram_id',winnerUserId); });
  }
  setTimeout(()=>{ room.players.forEach(p=>delete userRoom[p.userId]); delete rooms[roomId]; },10000);
}

// ── WebSocket ─────────────────────────────────────────
wss.on('connection', ws=>{
  let userId=null, username=null;
  ws.on('message', raw=>{
    let msg; try{msg=JSON.parse(raw);}catch(e){return;}

    if(msg.type==='auth'){
      userId=String(msg.userId); username=msg.username||'Player';
      send(ws,{type:'auth_ok',userId,username});
      const rid=userRoom[userId];
      if(rid&&rooms[rid]){
        const me=rooms[rid].players.find(p=>p.userId===userId);
        if(me){me.ws=ws;send(ws,{type:'reconnect',roomId:rid,state:rooms[rid].state,game:rooms[rid].game});}
      }
      return;
    }
    if(!userId){send(ws,{type:'error',msg:'Not authenticated'});return;}

    if(msg.type==='join_queue'){
      const game=msg.game;
      if(!GAME_CONFIG[game]){send(ws,{type:'error',msg:'Unknown game'});return;}
      if(userRoom[userId]){send(ws,{type:'error',msg:'Already in a game'});return;}
      if(!queues[game]) queues[game]=[];
      if(!queues[game].find(p=>p.userId===userId)) queues[game].push({ws,userId,username});
      send(ws,{type:'queue_joined',game,position:queues[game].length});
      // For 4-player games, tell everyone in queue how many are waiting
      if(GAME_CONFIG[game].size>2){
        queues[game].forEach(p=>{
          send(p.ws,{type:'queue_update',game,players:queues[game].map(q=>({username:q.username})),waiting:queues[game].length,need:GAME_CONFIG[game].size});
        });
      }
      tryMatch(game);
      return;
    }

    if(msg.type==='leave_queue'){
      const game=msg.game;
      if(queues[game]) queues[game]=queues[game].filter(p=>p.userId!==userId);
      send(ws,{type:'queue_left',game});
      return;
    }

    if(msg.type==='move'){
      const roomId=userRoom[userId]; if(!roomId){send(ws,{type:'error',msg:'Not in a game'});return;}
      const room=rooms[roomId]; if(!room||room.ended){send(ws,{type:'error',msg:'Game not active'});return;}
      let result;
      if(room.game==='tictactoe') result=applyTTT(room,userId,msg.cell);
      else if(room.game==='connect4') result=applyC4(room,userId,msg.col);
      else if(room.game==='ludo') result=applyLudo(room,userId,msg.action,msg.tokenIndex);
      else{send(ws,{type:'error',msg:'Not implemented'});return;}
      if(result.error){send(ws,{type:'error',msg:result.error});return;}
      broadcastAll(roomId,{type:'move_made',...result,byUserId:userId});
      if(result.winner){
        if(result.winner==='draw') endGame(roomId,'draw','draw');
        else if(room.game==='ludo') endGame(roomId,result.winner,'win');
        else{
          const wi=result.winner==='X'||result.winner===1?0:1;
          endGame(roomId,room.players[wi].userId,'win');
        }
      } else startTimer(roomId);
      return;
    }

    if(msg.type==='resign'){
      const rid=userRoom[userId];
      if(rid&&rooms[rid]){const opp=rooms[rid].players.find(p=>p.userId!==userId);if(opp)endGame(rid,opp.userId,'resign');}
      return;
    }

    if(msg.type==='queue_status'){
      const s={};Object.keys(queues).forEach(g=>{s[g]=(queues[g]||[]).length;});
      send(ws,{type:'queue_status',status:s});
      return;
    }
  });

  ws.on('close',()=>{
    if(!userId) return;
    Object.keys(queues).forEach(g=>{if(queues[g])queues[g]=queues[g].filter(p=>p.userId!==userId);});
    const rid=userRoom[userId];
    if(rid&&rooms[rid]&&!rooms[rid].ended){
      setTimeout(()=>{const r=rooms[rid];if(r&&!r.ended){const opp=r.players.find(p=>p.userId!==userId);if(opp)endGame(rid,opp.userId,'disconnect');}},5000);
    }
  });
});

// ── REST endpoints ────────────────────────────────────

app.get('/api/queues',(req,res)=>{
  const s={};
  Object.keys(GAME_CONFIG).forEach(g=>{
    s[g]={waiting:(queues[g]||[]).length, config:GAME_CONFIG[g]};
  });
  res.json(s);
});

app.post('/api/sync', async (req,res) => {
  const {
    telegramId, username, fullName, photoUrl,
    score, totalTaps, level, perTap,
    completedTasks, referralCode, nfts,
    unclaimed, plan, planExpiry
  } = req.body;
  if (!telegramId) return res.status(400).json({error:'Missing telegramId'});

  const {data:ex} = await supabase.from('users')
    .select('score, last_seen')
    .eq('telegram_id', telegramId).single();

  const useScore = (!ex || score >= (ex.score||0)) ? score : (ex.score||0);

  const {error} = await supabase.from('users').upsert({
    telegram_id:    telegramId,
    username:       username || 'unknown',
    full_name:      fullName  || null,
    photo_url:      photoUrl  || null,
    score:          useScore,
    total_taps:     totalTaps || 0,
    level:          level     || 1,
    per_tap:        perTap    || 1,
    completed_tasks: completedTasks || [],
    referral_code:  referralCode,
    nfts:           nfts      || [],
    unclaimed:      unclaimed || 0,
    plan:           plan      || 'free',
    plan_expiry:    planExpiry ? new Date(planExpiry).toISOString() : null,
    last_seen:      new Date().toISOString(),
  }, {onConflict:'telegram_id'});

  if (error) return res.status(500).json({error: error.message});
  res.json({ok:true, serverScore:useScore, prevLastSeen: ex?.last_seen || null});
});

app.get('/api/leaderboard', async (req,res) => {
  const {data,error} = await supabase.from('users')
    .select('username, full_name, photo_url, score, level')
    .order('score', {ascending:false})
    .limit(50);
  if (error) return res.status(500).json({error:error.message});
  res.json(data);
});

// ── 3-level pyramid referral ──────────────────────────
app.post('/api/referral', async (req,res) => {
  const {newUserId, referralCode} = req.body;
  if (!newUserId || !referralCode) return res.status(400).json({error:'Missing fields'});

  const {data:l1} = await supabase.from('users')
    .select('telegram_id, score, referral_count, referred_by')
    .eq('referral_code', referralCode).single();
  if (!l1) return res.json({ok:false, reason:'Code not found'});
  if (l1.telegram_id === newUserId) return res.json({ok:false, reason:'Self-referral'});

  const {data:existing} = await supabase.from('users')
    .select('joined_via').eq('telegram_id', newUserId).single();
  if (existing && existing.joined_via) return res.json({ok:false, reason:'Already referred'});

  // Mark new user as referred
  await supabase.from('users').upsert({
    telegram_id: newUserId,
    joined_via:  referralCode,
    referred_by: referralCode,
    last_seen:   new Date().toISOString()
  }, {onConflict:'telegram_id'});

  // L1 — direct referrer +5000
  await supabase.from('users').update({
    score: l1.score + 5000,
    referral_count: (l1.referral_count||0) + 1
  }).eq('telegram_id', l1.telegram_id);
  await supabase.from('referrals').insert({
    referrer_id: l1.telegram_id, referred_id: newUserId,
    level:1, bonus:5000, created_at: new Date().toISOString()
  });

  // L2 — who referred L1 +2500
  if (l1.referred_by) {
    const {data:l2} = await supabase.from('users')
      .select('telegram_id, score, referred_by')
      .eq('referral_code', l1.referred_by).single();
    if (l2 && l2.telegram_id !== newUserId) {
      await supabase.from('users').update({score: l2.score+2500}).eq('telegram_id', l2.telegram_id);
      await supabase.from('referrals').insert({
        referrer_id: l2.telegram_id, referred_id: newUserId,
        level:2, bonus:2500, created_at: new Date().toISOString()
      });
      // L3 — who referred L2 +1000
      if (l2.referred_by) {
        const {data:l3} = await supabase.from('users')
          .select('telegram_id, score')
          .eq('referral_code', l2.referred_by).single();
        if (l3 && l3.telegram_id !== newUserId) {
          await supabase.from('users').update({score: l3.score+1000}).eq('telegram_id', l3.telegram_id);
          await supabase.from('referrals').insert({
            referrer_id: l3.telegram_id, referred_id: newUserId,
            level:3, bonus:1000, created_at: new Date().toISOString()
          });
        }
      }
    }
  }
  res.json({ok:true});
});

// ── TON payment verification ──────────────────────────
app.post('/api/verify-payment', async (req,res) => {
  const {telegramId, comment, expectedTon, pkgId} = req.body;
  if (!telegramId || !comment) return res.status(400).json({error:'Missing fields'});

  const TON_WALLET = 'UQA-mwc02FB09xxMm-rcpXE9uXl3cyjLiWP_1WNrBnLNFlD7';

  try {
    const tonRes = await fetch(
      `https://toncenter.com/api/v2/getTransactions?address=${TON_WALLET}&limit=20&api_key=${process.env.TONCENTER_API_KEY||''}`
    );
    const tonData = await tonRes.json();
    if (!tonData.ok || !tonData.result) return res.json({confirmed:false, reason:'TON API error'});

    const tenMinAgo = Math.floor(Date.now()/1000) - 600;
    const match = tonData.result.find(tx => {
      if (tx.utime < tenMinAgo) return false;
      const msgComment = tx.in_msg && tx.in_msg.message
        ? Buffer.from(tx.in_msg.message, 'hex').toString('utf8').replace(/^\x00/, '')
        : '';
      return msgComment === comment;
    });

    if (!match) return res.json({confirmed:false});

    const paidTon = match.in_msg.value / 1e9;
    if (paidTon < expectedTon * 0.99) return res.json({confirmed:false, reason:'Amount mismatch'});

    // Prevent double-processing
    const {data:alreadyDone} = await supabase.from('payments')
      .select('id').eq('comment', comment).single();
    if (alreadyDone) return res.json({confirmed:false, reason:'Already processed'});

    const {data:user} = await supabase.from('users')
      .select('score').eq('telegram_id', telegramId).single();

    const PACKAGES = {
      starter:5000, popular:12000, pro:65000, whale:150000,
      'membership-pro':0, 'membership-elite':0
    };
    const pied = PACKAGES[pkgId] || 0;

    if (pied > 0) {
      await supabase.from('users').update({
        score: (user?.score||0) + pied
      }).eq('telegram_id', telegramId);
    }

    if (pkgId === 'membership-pro' || pkgId === 'membership-elite') {
      const plan = pkgId.replace('membership-','');
      await supabase.from('users').update({
        plan:        plan,
        plan_expiry: new Date(Date.now() + 30*24*60*60*1000).toISOString()
      }).eq('telegram_id', telegramId);
    }

    await supabase.from('payments').insert({
      telegram_id:   telegramId,
      comment:       comment,
      ton_amount:    paidTon,
      pied_credited: pied,
      pkg_id:        pkgId,
      tx_hash:       match.transaction_id?.hash || '',
      created_at:    new Date().toISOString()
    });

    return res.json({confirmed:true, pied});
  } catch(e) {
    console.error('Payment error:', e.message);
    return res.json({confirmed:false, reason:'Server error'});
  }
});

app.get('/health', (req,res) => res.json({
  ok:     true,
  rooms:  Object.keys(rooms).length,
  queues: Object.fromEntries(Object.entries(queues).map(([g,q])=>[g,q.length]))
}));

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log('Pied Dog server on port', PORT);
  // Log env status (not values) for debugging
  console.log('ENV CHECK:',
    'SUPABASE_URL:', process.env.SUPABASE_URL ? 'SET' : 'MISSING',
    'SUPABASE_SERVICE_KEY:', process.env.SUPABASE_SERVICE_KEY ? 'SET' : 'MISSING',
    'BOT_TOKEN:', process.env.BOT_TOKEN ? 'SET' : 'MISSING'
  );
});

// ── Ludo multiplayer logic ────────────────────────────
const LUDO_PATH_SERVER = [
  [6,14],[6,13],[6,12],[6,11],[6,10],
  [5,9],[4,9],[3,9],[2,9],[1,9],[0,9],
  [0,8],[0,7],[0,6],
  [1,6],[2,6],[3,6],[4,6],[5,6],
  [6,5],[6,4],[6,3],[6,2],[6,1],[6,0],
  [7,0],[8,0],
  [8,1],[8,2],[8,3],[8,4],[8,5],
  [9,6],[10,6],[11,6],[12,6],[13,6],[14,6],
  [14,7],[14,8],
  [13,8],[12,8],[11,8],[10,8],[9,8],
  [8,9],[8,10],[8,11],[8,12],[8,13],[8,14],
  [7,14]
];
const LUDO_SAFE_SERVER   = [0,8,13,21,26,34,39,47];
const LUDO_START_SERVER  = [0,13,26,39];
const LUDO_ENTRY_SERVER  = [50,11,24,37];
const LUDO_HOME_COLS_SERVER = [
  [[7,13],[7,12],[7,11],[7,10],[7,9],[7,8]],
  [[1,7],[2,7],[3,7],[4,7],[5,7],[6,7]],
  [[7,1],[7,2],[7,3],[7,4],[7,5],[7,6]],
  [[13,7],[12,7],[11,7],[10,7],[9,7],[8,7]],
];

function initLudoState(players) {
  const tokens = [];
  for (let p=0; p<players.length; p++) {
    for (let t=0; t<4; t++) {
      tokens.push({player:p, index:t, pos:-1, homeStep:-1, finished:false});
    }
  }
  return {tokens, current:0, dice:0, rolled:false, score:0, scores:players.map(()=>0)};
}

function applyLudo(room, userId, action, tokenIndex) {
  const state = room.state;
  const playerIdx = room.players.findIndex(p=>p.userId===userId);
  if (playerIdx !== state.current) return {error:'Not your turn'};

  if (action === 'roll') {
    if (state.rolled) return {error:'Already rolled'};
    const dice = Math.floor(Math.random()*6)+1;
    state.dice = dice;
    state.rolled = true;
    // Check if any move possible
    const tokens = state.tokens.filter(t=>t.player===playerIdx&&!t.finished);
    const canMove = tokens.some(t=>{
      if (t.pos===-1) return dice===6;
      if (t.homeStep>=0) return t.homeStep+dice<=5;
      return true;
    });
    if (!canMove) {
      // No moves — advance turn
      state.rolled = false;
      state.current = (state.current+1) % room.players.length;
      return {board:state, nextPlayer:state.current, game:'ludo'};
    }
    return {board:state, nextPlayer:playerIdx, game:'ludo'};
  }

  if (action === 'token') {
    if (!state.rolled) return {error:'Roll first'};
    const token = state.tokens.find(t=>t.player===playerIdx&&t.index===tokenIndex);
    if (!token||token.finished) return {error:'Invalid token'};

    const moved = ludoMoveTokenServer(state, token, state.dice, playerIdx);
    if (!moved) return {error:'Cannot move that token'};

    state.rolled = false;
    // Check win — all 4 tokens finished
    const allDone = state.tokens.filter(t=>t.player===playerIdx).every(t=>t.finished);
    if (allDone) {
      return {board:state, winner:userId, nextPlayer:playerIdx, game:'ludo'};
    }

    // If rolled 6, same player goes again
    if (state.dice !== 6) {
      state.current = (state.current+1) % room.players.length;
    }
    return {board:state, nextPlayer:state.current, game:'ludo'};
  }

  return {error:'Unknown action'};
}

function ludoMoveTokenServer(state, token, dice, playerIdx) {
  if (token.pos === -1) {
    if (dice !== 6) return false;
    token.pos = LUDO_START_SERVER[token.player];
    ludoCaptureServer(state, token);
    return true;
  }
  if (token.homeStep >= 0) {
    if (token.homeStep + dice > 5) return false;
    token.homeStep += dice;
    if (token.homeStep === 5) {
      token.finished = true;
      state.scores[playerIdx] = (state.scores[playerIdx]||0) + 50;
    }
    return true;
  }
  // Check home entry crossing
  const entry = LUDO_ENTRY_SERVER[token.player];
  let crossed = false;
  for (let i=1; i<=dice; i++) {
    if ((token.pos+i)%52 === entry) {
      const rem = dice - i;
      if (rem > 5) return false;
      token.pos = entry;
      token.homeStep = rem;
      if (rem === 5) {
        token.finished = true;
        state.scores[playerIdx] = (state.scores[playerIdx]||0) + 50;
      }
      crossed = true;
      break;
    }
  }
  if (!crossed) {
    token.pos = (token.pos + dice) % 52;
    ludoCaptureServer(state, token);
  }
  return true;
}

function ludoCaptureServer(state, token) {
  if (LUDO_SAFE_SERVER.includes(token.pos)) return;
  state.tokens.forEach(other => {
    if (other.player === token.player) return;
    if (other.finished || other.homeStep >= 0) return;
    if (other.pos === token.pos) {
      other.pos = -1;
      state.scores[token.player] = (state.scores[token.player]||0) + 20;
    }
  });
}

// ── Admin endpoints ────────────────────────────────
const ADMIN_PWD = process.env.ADMIN_PASSWORD || 'pieddog2026';

app.post('/api/admin-credit', async (req,res) => {
  const {telegramId, amount, reason, adminPwd} = req.body;
  if (adminPwd !== ADMIN_PWD) return res.status(403).json({error:'Unauthorized'});
  if (!telegramId || !amount || amount < 1) return res.status(400).json({error:'Invalid params'});
  const {data:user} = await supabase.from('users').select('score').eq('telegram_id',String(telegramId)).single();
  if (!user) return res.status(404).json({error:'User not found'});
  const {error} = await supabase.from('users')
    .update({score: (user.score||0) + amount})
    .eq('telegram_id', String(telegramId));
  if (error) return res.status(500).json({error: error.message});
  console.log('Admin credit:', telegramId, '+'+amount, reason);
  res.json({ok:true, newScore: (user.score||0)+amount});
});

app.post('/api/admin-membership', async (req,res) => {
  const {telegramId, plan, days, adminPwd} = req.body;
  if (adminPwd !== ADMIN_PWD) return res.status(403).json({error:'Unauthorized'});
  if (!telegramId || !plan) return res.status(400).json({error:'Invalid params'});
  const expiry = new Date(Date.now() + (days||30)*24*60*60*1000).toISOString();
  const {error} = await supabase.from('users')
    .update({plan: plan, plan_expiry: expiry, plan_started: new Date().toISOString()})
    .eq('telegram_id', String(telegramId));
  if (error) return res.status(500).json({error: error.message});
  res.json({ok:true});
});
