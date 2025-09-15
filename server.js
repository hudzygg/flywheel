/* server.js — Cult of DAO (fast holders scan + partial on timeout + cache + safe airdrop) */
import 'dotenv/config';
import fs from 'fs';
import path from 'path';
import express from 'express';
import cors from 'cors';
import cookieParser from 'cookie-parser';
import crypto from 'crypto';
import bs58 from 'bs58';
import {
  Connection, PublicKey, Keypair, LAMPORTS_PER_SOL,
  VersionedTransaction, Transaction, ComputeBudgetProgram,
} from '@solana/web3.js';
import {
  getAssociatedTokenAddress,
  createAssociatedTokenAccountInstruction,
  createBurnCheckedInstruction,
  createTransferCheckedInstruction,
  TOKEN_PROGRAM_ID,
} from '@solana/spl-token';
import { createServer } from 'http';
import { Server } from 'socket.io';

/* -------------------- App / Sockets -------------------- */
const app = express();
const server = createServer(app);
const io = new Server(server, { cors: { origin: '*', methods: ['GET','POST'] } });

app.use(cors());
app.use(express.json());
app.use(cookieParser());
app.use(express.static('public', {
  setHeaders(res){ res.setHeader('Cache-Control','no-store, max-age=0'); }
}));

/* -------------------- ENV -------------------- */
const {
  RPC_URL = 'https://mainnet.helius-rpc.com/?api-key=d6022852-81ce-4895-a680-0861da7e08b5',
  TOKEN_MINT,
  DEV_SECRET_KEY_BASE58,
  SLIPPAGE_PCT = '30.0',
  PRIORITY_FEE = '0.0005',
  POOL = 'auto',
  RESERVE_LAMPORTS = '200000',
  COOLDOWN_SECONDS = '300',
  PORT = '8787',
  RESET_KEY = 'change-me',
  BONDING_CURVE_CUTOFF_PCT = '80',
  EXCLUDE_WALLETS = '',
  HOLDERS_TTL_MS = '60000',
  HOLDERS_MODE = 'auto',
  HOLDERS_TIMEOUT_MS = '30000',
  HOLDERS_PARTIAL_OK = '1',
  HOLDERS_TOP_CAP = '0', // 0 = no cap; otherwise cap eligible list length
} = process.env;

if (!DEV_SECRET_KEY_BASE58) {
  console.error('Missing DEV_SECRET_KEY_BASE58 in .env');
  process.exit(1);
}

/* -------------------- RPC / Wallet -------------------- */
const conn = new Connection(RPC_URL, 'confirmed');
const DEV = Keypair.fromSecretKey(bs58.decode(DEV_SECRET_KEY_BASE58));
const PUMPPORTAL_LOCAL = 'https://pumpportal.fun/api/trade-local';

/* retry helper */
async function withRpcRetry(fn, { tries = 5, base = 350 } = {}) {
  let last;
  for (let i=0;i<tries;i++){
    try { return await fn(); }
    catch (e) {
      const m = String(e?.message || e);
      last = e;
      if (/429|rate\s*limit|temporar|timeout|ETIMEDOUT|ECONNRESET|blockhash/i.test(m)) {
        await new Promise(r => setTimeout(r, base * Math.pow(1.8, i)));
        continue;
      }
      break;
    }
  }
  throw last;
}
const pTimeout = (p, ms, msg='timeout') =>
  Promise.race([ p, new Promise((_,r)=>setTimeout(()=>r(new Error(msg)), ms)) ]);

/* -------------------- Tiny DB -------------------- */
const DATA_DIR = path.join(process.cwd(), 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');
if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
if (!fs.existsSync(DB_FILE)) {
  fs.writeFileSync(DB_FILE, JSON.stringify({
    users:{}, recent:[], votes:{burn:0, airdrop:0}, userVotes:{}, sessionVotes:{}, ipVotes:{},
    phase:'voting', voteWindowEndsAt: 0, lastError: null,
    stats:{ totalCycles:0,totalWins:0,totalSpendSol:0,totalBurnTokens:0,totalAirdropTokens:0,
            totalAirdropRecipients:0,burnWins:0,airdropWins:0,lastWinner:null,lastSpendSol:0,
            lastBurnTokens:0,log24h:[] },
    supply:{ initialRaw:null, lastRaw:null, updatedAt:0 }
  }, null, 2));
}
const readDB = () => JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
const writeDB = (db) => fs.writeFileSync(DB_FILE, JSON.stringify(db, null, 2));
const ensureStats = (db) => {
  db.stats ??= { totalCycles:0,totalWins:0,totalSpendSol:0,totalBurnTokens:0,totalAirdropTokens:0,totalAirdropRecipients:0,burnWins:0,airdropWins:0,lastWinner:null,lastSpendSol:0,lastBurnTokens:0,log24h:[] };
  db.supply ??= { initialRaw:null,lastRaw:null,updatedAt:0 };
};

/* -------------------- Helpers -------------------- */
const voteWindowMs = Number(COOLDOWN_SECONDS) * 1000;
const nowMs = () => Date.now();
const sanitizeName = (n) => (n?.toString()?.trim()?.slice(0,24) || 'Anon').replace(/[<>]/g,'');
const getClientIP = (req) => (req.headers['x-forwarded-for']?.split(',')[0]?.trim() || req.socket?.remoteAddress || '');
const hashIP = (ip) => crypto.createHash('sha256').update(ip).digest('hex');

function startNewVoteWindow(note=null){
  const db = readDB(); ensureStats(db);
  db.votes = { burn:0, airdrop:0 };
  db.userVotes = {}; db.sessionVotes = {}; db.ipVotes = {};
  db.phase = 'voting'; db.lastError = note;
  db.voteWindowEndsAt = nowMs() + voteWindowMs;
  writeDB(db);
}
/* recover */
(function boot(){
  const db = readDB(); ensureStats(db);
  const tooOld = (Date.now() - (db.voteWindowEndsAt || 0)) > (2*60*1000);
  if (!db.voteWindowEndsAt || (db.phase !== 'voting' && tooOld)) startNewVoteWindow('Recovered from stale phase');
})();

/* -------------------- Socket (visitors + chat) -------------------- */
let activeVisitors = 0, chatMessages = [];
const MAX_CHAT_MESSAGES = 100;
io.on('connection', (socket) => {
  activeVisitors++; io.emit('visitor-count', activeVisitors);
  if (chatMessages.length) socket.emit('chat-history', chatMessages.slice(-20));
  socket.on('chat-message', (m)=>{
    if (!m?.author || !m?.text) return;
    const msg = { author:String(m.author).slice(0,20), text:String(m.text).slice(0,200), timestamp:Date.now(), type:'user' };
    chatMessages.push(msg); if (chatMessages.length>MAX_CHAT_MESSAGES) chatMessages = chatMessages.slice(-MAX_CHAT_MESSAGES);
    io.emit('chat-message', msg);
  });
  socket.on('disconnect', ()=>{ activeVisitors=Math.max(0,activeVisitors-1); io.emit('visitor-count', activeVisitors); });
});

/* -------------------- On-chain utils -------------------- */
async function postTradeLocal(body){
  const r = await fetch(PUMPPORTAL_LOCAL, { method:'POST', headers:{'content-type':'application/json'}, body: JSON.stringify(body) });
  if (!r.ok) throw new Error(`PumpPortal ${r.status}: ${await r.text()}`);
  return new Uint8Array(await r.arrayBuffer());
}
async function sendV0Tx(bytes){
  if (!bytes?.length) throw new Error('Empty transaction bytes');
  const tx = VersionedTransaction.deserialize(bytes);
  tx.sign([DEV]);
  const sig = await withRpcRetry(()=>conn.sendTransaction(tx, { preflightCommitment:'confirmed' }));
  await withRpcRetry(()=>conn.confirmTransaction(sig,'confirmed'));
  return sig;
}
const getDecimals  = async (mint) => (await withRpcRetry(()=>conn.getTokenSupply(mint))).value.decimals;
const getSupplyRaw = async (mint) => BigInt((await withRpcRetry(()=>conn.getTokenSupply(mint))).value.amount);
async function fetchMintAuthorities(mintPk){
  const info = await withRpcRetry(()=>conn.getParsedAccountInfo(mintPk));
  const parsed = info?.value?.data?.parsed?.info || {};
  return { mintAuthority: parsed.mintAuthority || null, freezeAuthority: parsed.freezeAuthority || null };
}

/* -------------------- Holders scan (fast full-scan + partial on timeout + cache + fallback) -------------------- */
const HOLDERS_TTL = Number(HOLDERS_TTL_MS) || 60000;
const RETURN_PARTIAL = String(HOLDERS_PARTIAL_OK ?? '1') === '1';
const TOP_CAP = Number(HOLDERS_TOP_CAP || '0'); // 0 = no cap
let holdersCache = { at: 0, payload: null };
let holdersInFlight = null;

const fresh = (t) => Date.now() - t < HOLDERS_TTL;

// decode owner+amount from raw SPL token account (165 bytes)
function decodeTokenAccountOwnerAndAmountFromBase64Pair(dataPair) {
  if (!dataPair?.[0]) return null;
  const buf = Buffer.from(dataPair[0], 'base64');
  if (buf.length < 72) return null;
  const owner = new PublicKey(buf.slice(32, 64));
  const amount = buf.readBigUInt64LE(64);
  return { owner, amount };
}
function decodeTokenAccountOwnerAndAmountFromAccountInfo(info) {
  // web3js AccountInfo has .data as Buffer for getMultipleAccountsInfo; for getAccountInfo it may be {data:[b64,encoding]}
  if (!info) return null;
  if (Array.isArray(info.data)) return decodeTokenAccountOwnerAndAmountFromBase64Pair(info.data);
  if (Buffer.isBuffer(info.data)) {
    const buf = info.data;
    if (buf.length < 72) return null;
    const owner = new PublicKey(buf.slice(32, 64));
    const amount = buf.readBigUInt64LE(64);
    return { owner, amount };
  }
  return null;
}

async function fullScanFast(mintPk, { deadlineMs }) {
  const accounts = await withRpcRetry(()=>conn.getProgramAccounts(TOKEN_PROGRAM_ID, {
    dataSlice:{ offset:0, length:0 },
    filters:[ { dataSize:165 }, { memcmp:{ offset:0, bytes: mintPk.toBase58() } } ],
    commitment:'confirmed',
  }));

  const pubkeys = accounts.map(a => a.pubkey);
  const byOwner = new Map();
  const CHUNK = 100;
  const start = Date.now();

  for (let i=0;i<pubkeys.length;i+=CHUNK){
    if (Date.now() - start > deadlineMs) break;
    const batch = pubkeys.slice(i, i+CHUNK);
    const infos = await withRpcRetry(()=>conn.getMultipleAccountsInfo(batch, { commitment:'confirmed' }));
    for (const info of infos) {
      if (!info) continue;
      const parsed = decodeTokenAccountOwnerAndAmountFromAccountInfo(info);
      if (!parsed) continue;
      if (parsed.amount <= 0n) continue;
      const k = parsed.owner.toBase58();
      const prev = byOwner.get(k) || { owner: parsed.owner, raw: 0n };
      prev.raw += parsed.amount;
      byOwner.set(k, prev);
    }
  }

  return [...byOwner.values()];
}

async function largestOnly(mintPk) {
  const largest = await withRpcRetry(()=>conn.getTokenLargestAccounts(mintPk));
  const out = [];
  for (const entry of (largest?.value || [])){
    try{
      const info = await withRpcRetry(()=>conn.getAccountInfo(entry.address, { commitment:'confirmed' }));
      if (!info) continue;
      const parsed = decodeTokenAccountOwnerAndAmountFromAccountInfo(info);
      if (!parsed) continue;
      if (parsed.amount <= 0n) continue;
      out.push({ owner: parsed.owner, raw: parsed.amount });
    } catch {}
  }
  return out;
}

async function fetchHoldersFiltered(mintPk){
  const cutoff = Number(BONDING_CURVE_CUTOFF_PCT || '80');
  const excludeSet = new Set((EXCLUDE_WALLETS || '').split(',').map(s=>s.trim()).filter(Boolean));
  const { mintAuthority, freezeAuthority } = await fetchMintAuthorities(mintPk);

  const decimals = await getDecimals(mintPk);
  const supplyRaw = await getSupplyRaw(mintPk);
  const threshold = supplyRaw / 200n; // 0.5%

  const mode = (HOLDERS_MODE || 'auto').toLowerCase();
  const deadlineMs = Number(HOLDERS_TIMEOUT_MS || '30000');

  let holders = [];
  let hadTimeout = false;

  try{
    if (mode === 'largest') {
      holders = await largestOnly(mintPk);
    } else {
      const start = Date.now();
      holders = await fullScanFast(mintPk, { deadlineMs });
      hadTimeout = (Date.now() - start) > deadlineMs;
      if (holders.length === 0) holders = await largestOnly(mintPk);
    }
  } catch(e){
    if (mode === 'full') throw e;
    const m = String(e?.message || e);
    if (/410|501|not available|disabled|Gone|429|rate|limit|timeout/i.test(m)) {
      holders = await largestOnly(mintPk);
    } else { throw e; }
  }

  let filtered = holders
    .filter(h => {
      const o = h.owner.toBase58();
      const pct = Number(h.raw) * 100 / Number(supplyRaw || 1n);
      if (pct >= cutoff) return false;
      if (excludeSet.has(o)) return false;
      if (mintAuthority && o === mintAuthority) return false;
      if (freezeAuthority && o === freezeAuthority) return false;
      if (o === DEV.publicKey.toBase58()) return false;
      return h.raw >= threshold;
    })
    .map(h => ({
      owner: h.owner.toBase58(),
      ui: Number(h.raw) / (10 ** decimals),
      raw: h.raw.toString(),
      percent: Number(h.raw) * 100 / Number(supplyRaw || 1n)
    }))
    .sort((a,b)=> b.percent - a.percent);

  if (TOP_CAP > 0 && filtered.length > TOP_CAP) {
    filtered = filtered.slice(0, TOP_CAP);
    hadTimeout = true; // indicate partial-ish list due to cap
  }

  return {
    supplyRaw,
    eligible: filtered,
    partial: hadTimeout || (mode !== 'largest' && filtered.length < holders.length)
  };
}

/* -------------------- Airdrop batching (creates missing ATAs) -------------------- */
async function ensureAtaIx(mintPk, ownerPk, payerPk) {
  const ata = await getAssociatedTokenAddress(mintPk, ownerPk, false);
  const info = await withRpcRetry(() => conn.getAccountInfo(ata)).catch(() => null);
  if (info) return { ata, ix: null };
  const ix = createAssociatedTokenAccountInstruction(payerPk, ata, ownerPk, mintPk);
  return { ata, ix };
}

async function airdropEqually({ mintPk, decimals, from, recipients, amountRaw }){
  if (recipients.length === 0 || amountRaw <= 0n) return [];
  const each = amountRaw / BigInt(recipients.length);
  const rema = amountRaw - (each * BigInt(recipients.length));
  const sigs = [];

  const BATCH_MAX_IX = 8;
  const priority = Number(PRIORITY_FEE) ? [
    ComputeBudgetProgram.setComputeUnitLimit({ units: 1_000_000 }),
    ComputeBudgetProgram.setComputeUnitPrice({ microLamports: Math.floor(Number(PRIORITY_FEE) * 1e6) })
  ] : [];

  let ixBatch = [];
  const sendBatch = async () => {
    if (!ixBatch.length) return;
    const { blockhash } = await withRpcRetry(()=>conn.getLatestBlockhash('finalized'));
    const tx = new Transaction({ feePayer: from.publicKey, recentBlockhash: blockhash });
    ixBatch.forEach(ix => tx.add(ix));
    tx.sign(from);
    const sig = await withRpcRetry(()=>conn.sendRawTransaction(tx.serialize(), { skipPreflight:false }));
    await withRpcRetry(()=>conn.confirmTransaction(sig,'confirmed'));
    sigs.push(sig);
    ixBatch = [];
  };

  const srcAta = await getAssociatedTokenAddress(mintPk, from.publicKey, false);

  for (let i=0;i<recipients.length;i++){
    const ownerPk = new PublicKey(recipients[i].owner);
    const { ata: destAta, ix: createIx } = await ensureAtaIx(mintPk, ownerPk, from.publicKey);
    if (ixBatch.length === 0 && priority.length) ixBatch.push(...priority);
    if (createIx) ixBatch.push(createIx);
    const amt = each + (i === recipients.length - 1 ? rema : 0n);
    ixBatch.push(createTransferCheckedInstruction(srcAta, mintPk, destAta, from.publicKey, amt, decimals));
    if (ixBatch.length >= BATCH_MAX_IX) await sendBatch();
  }
  await sendBatch();
  return sigs;
}

async function getDevTokenRaw(mintPk){
  const ata = await getAssociatedTokenAddress(mintPk, DEV.publicKey, false);
  const bal = await withRpcRetry(()=>conn.getTokenAccountBalance(ata)).catch(()=>null);
  return { ata, raw: BigInt(bal?.value?.amount || '0'), ui: Number(bal?.value?.uiAmount || 0) };
}
async function waitForTokenIncrease(mintPk, prevRaw, { tries=20, delayMs=900 } = {}){
  for (let i=0;i<tries;i++){
    const now = await getDevTokenRaw(mintPk);
    if (now.raw > prevRaw) return now;
    await new Promise(r=>setTimeout(r, delayMs));
  }
  return null;
}

/* -------------------- Single-flight queue -------------------- */
let current = Promise.resolve();
function enqueue(fn){
  const run = current.then(()=>fn()).finally(()=>{});
  current = run.catch(()=>{});
  return run;
}

/* -------------------- Cookies for vote dedupe -------------------- */
app.use((req,res,next)=>{
  if (!req.cookies.ctf_vote) {
    const token = crypto.randomUUID();
    res.cookie('ctf_vote', token, { httpOnly:true, sameSite:'lax', maxAge:365*24*3600*1000 });
    req.cookies.ctf_vote = token;
  }
  next();
});

/* -------------------- API -------------------- */
app.get('/api/config', (_req,res)=>{
  res.json({ tokenMint: TOKEN_MINT || null, devWallet: DEV.publicKey.toBase58() });
});

app.get('/api/status', (req,res)=>{
  const db = readDB(); ensureStats(db);
  const voteToken = req.cookies.ctf_vote;
  const youVoted = Boolean(db.sessionVotes?.[voteToken]) ||
                   Boolean(db.userVotes?.[req.query.clientId || '']) ||
                   Boolean(db.ipVotes?.[hashIP(getClientIP(req))]);
  res.json({
    ok:true,
    cooldownSeconds: Number(COOLDOWN_SECONDS),
    secondsRemaining: Math.max(0, Math.ceil((db.voteWindowEndsAt - nowMs())/1000)),
    phase: db.phase,
    reason: db.lastError || null,
    votes: db.votes || { burn:0, airdrop:0 },
    youVoted,
    voteWindowEndsAt: db.voteWindowEndsAt
  });
});

app.get('/api/debug/last-error', (_req,res)=>{
  const db = readDB(); ensureStats(db);
  res.json({ lastError: db.lastError });
});

app.get('/api/price', async (_req,res)=>{
  try{
    if (!TOKEN_MINT) return res.status(400).json({ error:'TOKEN_MINT not set' });
    const r = await fetch(`https://api.dexscreener.com/latest/dex/tokens/${TOKEN_MINT}`);
    const j = await r.json();
    const p = j?.pairs?.[0];
    if (!p) return res.json({ priceUsd:null, change24h:null, pairUrl:null, liquidityUsd:null, fdvUsd:null, volume24hUsd:null });
    res.json({
      priceUsd: Number(p.priceUsd || 0),
      change24h: Number(p.priceChange?.h24 ?? p.priceChange24h ?? 0),
      pairUrl: p.url || null,
      liquidityUsd: Number(p.liquidity?.usd ?? p.liquidityUsd ?? 0),
      fdvUsd: Number(p.fdv ?? p.fdvUsd ?? 0),
      volume24hUsd: Number(p.volume?.h24 ?? p.volume24hUsd ?? 0)
    });
  } catch(e){ res.status(500).json({ error:e?.message || String(e) }); }
});

app.get('/api/supply', async (_req,res)=>{
  try{
    if (!TOKEN_MINT) return res.status(400).json({ error:'TOKEN_MINT not set' });
    const mint = new PublicKey(TOKEN_MINT);
    const decimals = await getDecimals(mint);
    const currentRaw = await getSupplyRaw(mint);

    const db = readDB(); ensureStats(db);
    if (db.supply.initialRaw === null) db.supply.initialRaw = currentRaw.toString();
    db.supply.lastRaw = currentRaw.toString();
    db.supply.updatedAt = Date.now();
    writeDB(db);

    const initialRaw = BigInt(db.supply.initialRaw);
    const burnedSinceInitRaw = initialRaw > currentRaw ? (initialRaw - currentRaw) : 0n;
    const toUi = (raw) => Number(raw) / (10 ** decimals);

    res.json({
      decimals,
      updatedAt: db.supply.updatedAt,
      currentRaw: currentRaw.toString(),
      initialRaw: initialRaw.toString(),
      current: toUi(currentRaw),
      initial: toUi(initialRaw),
      netBurnedSinceInit: toUi(burnedSinceInitRaw),
      burnedByApp: readDB().stats?.totalBurnTokens || 0,
      burnedPctSinceInit: (toUi(initialRaw) > 0) ? (toUi(burnedSinceInitRaw) / toUi(initialRaw) * 100) : 0
    });
  } catch(e){ res.status(500).json({ error:e?.message || String(e) }); }
});

/* Holders — cache + single-flight + SWR + fallback (serve partial on timeout) */
app.get('/api/holders', async (req,res)=>{
  try{
    if (!TOKEN_MINT) return res.status(400).json({ ok:false, error:'TOKEN_MINT not set' });

    const serve = (payload, cached=true, stale=false) =>
      res.json({ ok:true, cached, stale, ttlMs: Math.max(0, HOLDERS_TTL - (Date.now() - (holdersCache.at||0))), ...payload });

    const force = String(req.query.force||'') === '1';

    if (!force && holdersCache.payload && fresh(holdersCache.at)) {
      return serve(holdersCache.payload, true, false);
    }

    const mint = new PublicKey(TOKEN_MINT);

    if (!holdersInFlight) {
      holdersInFlight = (async ()=>{
        const payload = await fetchHoldersFiltered(mint);
        const shaped = { updatedAt: Date.now(), supplyRaw: payload.supplyRaw.toString(), eligible: payload.eligible, partial: !!payload.partial };
        holdersCache = { at: Date.now(), payload: shaped };
        return shaped;
      })().finally(()=>{ holdersInFlight = null; });
    }

    if (!force && holdersCache.payload && !fresh(holdersCache.at)) {
      holdersInFlight.catch(()=>{});
      return serve(holdersCache.payload, true, true);
    }

    let shaped;
    try {
      shaped = await pTimeout(holdersInFlight, Number(HOLDERS_TIMEOUT_MS), 'holders route timeout');
    } catch (e) {
      if (holdersCache.payload && RETURN_PARTIAL) {
        return serve({ ...holdersCache.payload, partial: true }, true, false);
      }
      throw e;
    }
    return serve(shaped, false, false);

  } catch (e) {
    const msg = String(e?.message || e);
    if (/429|rate\s*limit|timeout/i.test(msg) && holdersCache.payload && RETURN_PARTIAL) {
      return res.json({ ok:true, cached:true, stale:true, partial:true, ...holdersCache.payload });
    }
    const hint = /410|disabled|Gone/i.test(msg)
      ? 'RPC disabled full scan. Fallback to largest accounts or upgrade RPC.'
      : '';
    res.status(500).json({ ok:false, error: msg + (hint ? ' ' + hint : '') });
  }
});

/* ---- Register / Vote / Stats / Recent ---- */
app.post('/api/register', (req,res)=>{
  const { clientId, name } = req.body || {};
  if (!clientId) return res.status(400).json({ error:'clientId required' });
  const clean = sanitizeName(name);
  const db = readDB(); ensureStats(db);
  db.users[clientId] ??= { name: clean, wins: 0, createdAt: Date.now() };
  db.users[clientId].name = clean; db.users[clientId].updatedAt = Date.now();
  writeDB(db);
  res.json({ ok:true, profile:{ clientId, name: clean, wins: db.users[clientId].wins } });
});

app.post('/api/vote', (req,res)=>{
  const { clientId, choice } = req.body || {};
  if (!clientId || !['burn','airdrop'].includes(choice))
    return res.status(400).json({ error:'clientId and valid choice required' });
  const db = readDB(); ensureStats(db);
  if (db.phase !== 'voting') return res.status(403).json({ error:'Voting is closed', votes: db.votes, youVoted:true });

  db.votes ??= { burn:0, airdrop:0 }; db.userVotes ??= {}; db.sessionVotes ??= {}; db.ipVotes ??= {};
  const voteToken = req.cookies.ctf_vote;
  const ipHash = hashIP(getClientIP(req));
  if (db.userVotes[clientId] || db.sessionVotes[voteToken] || db.ipVotes[ipHash])
    return res.json({ ok:true, message:'Already voted this round', votes: db.votes, youVoted:true });

  db.userVotes[clientId] = choice; db.sessionVotes[voteToken] = choice; db.ipVotes[ipHash] = choice;
  db.votes[choice] = (db.votes[choice] || 0) + 1;
  writeDB(db);
  res.json({ ok:true, votes: db.votes, youVoted:true });
});

app.get('/api/leaderboard', (_req,res)=>{
  const db = readDB(); ensureStats(db);
  const entries = Object.entries(db.users)
    .map(([id,u]) => ({ clientId:id, name:u.name, wins:u.wins|0 }))
    .sort((a,b)=> b.wins - a.wins || a.name.localeCompare(b.name))
    .slice(0,20);
  res.json({ entries, updatedAt: Date.now() });
});

app.get('/api/recent', (_req,res)=>{
  const db = readDB(); ensureStats(db);
  res.json({ actions: db.recent.slice(-30).reverse() });
});

app.get('/api/stats', (_req,res)=>{
  const db = readDB(); ensureStats(db);
  const cutoff = Date.now() - 24*60*60*1000;
  db.stats.log24h = (db.stats.log24h || []).filter(x => x.t >= cutoff);
  const h24 = db.stats.log24h.reduce((acc,x)=>{ acc.spendSol+=x.spendSol||0; acc.burnTokens+=x.burnTokens||0; acc.cycles+=1; return acc; }, { spendSol:0, burnTokens:0, cycles:0 });
  const avgSpend = db.stats.totalCycles ? (db.stats.totalSpendSol/db.stats.totalCycles) : 0;
  const avgBurn  = db.stats.totalCycles ? (db.stats.totalBurnTokens/db.stats.totalCycles) : 0;
  const uniqueVoters = Object.keys(db.users || {}).length;
  res.json({
    totals: {
      cycles: db.stats.totalCycles, wins: db.stats.totalWins, spendSol: db.stats.totalSpendSol,
      burnTokens: db.stats.totalBurnTokens, airdropTokens: db.stats.totalAirdropTokens || 0,
      airdropRecipients: db.stats.totalAirdropRecipients || 0, burnWins: db.stats.burnWins || 0,
      airdropWins: db.stats.airdropWins || 0, uniqueVoters
    },
    last: { winner: db.stats.lastWinner, spendSol: db.stats.lastSpendSol, burnTokens: db.stats.lastBurnTokens },
    h24, averages: { spendSolPerCycle: avgSpend, burnTokensPerCycle: avgBurn }, updatedAt: Date.now()
  });
});

/* -------------------- Round executor (queued) -------------------- */
let processing = false;
async function executeRound(){
  if (processing) return { skipped:true, reason:'already processing' };
  processing = true;

  let sigClaim=null, sigBuy=null, sigBurn=null;
  let airdropSigs=[], airdropCount=0, spendSol=0;

  try{
    const dbStart = readDB(); ensureStats(dbStart);
    const burnVotes = dbStart.votes?.burn || 0;
    const airVotes  = dbStart.votes?.airdrop || 0;

    if (burnVotes === airVotes) {
      dbStart.recent.push({ t:Date.now(), status:'draw', action:'none', spendSol:0 });
      if (dbStart.recent.length>30) dbStart.recent.shift();
      writeDB(dbStart);
      startNewVoteWindow('Draw — starting a new round');
      processing=false; return { ok:true, status:'draw' };
    }

    if (!TOKEN_MINT) throw new Error('TOKEN_MINT not set');
    const mint = new PublicKey(TOKEN_MINT);

    const db0 = readDB(); ensureStats(db0);
    db0.phase = 'executing'; db0.lastError = null; writeDB(db0);

    // 1) claim fees
    const balBefore = await withRpcRetry(()=>conn.getBalance(DEV.publicKey));
    const claimTx = await postTradeLocal({ publicKey: DEV.publicKey.toBase58(), action:'collectCreatorFee', priorityFee: Number(PRIORITY_FEE) });
    sigClaim = await sendV0Tx(claimTx);

    await new Promise(r=>setTimeout(r, 3500));
    const balAfter = await withRpcRetry(()=>conn.getBalance(DEV.publicKey));
    const claimedLp = Math.max(0, balAfter - balBefore);
    const spendLp   = Math.max(0, claimedLp - Number(RESERVE_LAMPORTS));
    if (spendLp <= 0) {
      const db = readDB(); ensureStats(db);
      db.recent.push({ t:Date.now(), status:'no_fees', action:'none', spendSol:0, sigClaim });
      if (db.recent.length>30) db.recent.shift();
      writeDB(db); startNewVoteWindow('No fees to spend'); processing=false; return { ok:true, status:'no_fees' };
    }
    spendSol = spendLp / LAMPORTS_PER_SOL;

    // 2) buy
    const decimals = await getDecimals(mint);
    const pre = await getDevTokenRaw(mint);
    const buyTx = await postTradeLocal({
      publicKey: DEV.publicKey.toBase58(), action:'buy', mint: mint.toBase58(),
      amount: spendSol, denominatedInSol: true, slippage: Number(SLIPPAGE_PCT),
      priorityFee: Number(PRIORITY_FEE), pool: POOL
    });
    sigBuy = await sendV0Tx(buyTx);

    const after = await waitForTokenIncrease(mint, pre.raw, { tries:22, delayMs:1000 });
    if (!after || after.raw <= pre.raw) {
      const db = readDB(); ensureStats(db);
      db.recent.push({ t:Date.now(), status:'buy_pending_or_failed', action:'none', spendSol, sigClaim, sigBuy, note:'No token balance increase detected' });
      if (db.recent.length>30) db.recent.shift(); writeDB(db);
      startNewVoteWindow('Buy pending or failed — new round');
      processing=false; return { ok:false, error:'No token credit after buy' };
    }

    const boughtRaw = after.raw - pre.raw;
    const voteChoice = (burnVotes > airVotes) ? 'burn' : 'airdrop';

    if (voteChoice === 'burn') {
      const burnIx = createBurnCheckedInstruction(after.ata, mint, DEV.publicKey, boughtRaw, decimals);
      const { blockhash } = await withRpcRetry(()=>conn.getLatestBlockhash('finalized'));
      const burnTx = new Transaction({ feePayer: DEV.publicKey, recentBlockhash: blockhash }).add(burnIx);
      burnTx.sign(DEV);
      sigBurn = await withRpcRetry(()=>conn.sendRawTransaction(burnTx.serialize(), { skipPreflight:false }));
      await withRpcRetry(()=>conn.confirmTransaction(sigBurn,'confirmed'));

      const db = readDB(); ensureStats(db);
      db.stats.totalBurnTokens += Number(boughtRaw) / (10 ** decimals);
      db.stats.burnWins = (db.stats.burnWins || 0) + 1;
      db.stats.totalCycles += 1; db.stats.totalSpendSol += spendSol;
      db.stats.lastWinner = 'burn'; db.stats.lastSpendSol = spendSol;
      db.stats.lastBurnTokens = Number(boughtRaw) / (10 ** decimals);
      db.recent.push({ t:Date.now(), status:'ok', action:'burn', spendSol, boughtRaw: boughtRaw.toString(), sigClaim, sigBuy, sigBurn });
      if (db.recent.length>30) db.recent.shift(); writeDB(db);
    } else {
      const { eligible } = await fetchHoldersFiltered(mint);
      airdropCount = eligible.length;
      if (eligible.length) airdropSigs = await airdropEqually({ mintPk: mint, decimals, from: DEV, recipients: eligible, amountRaw: boughtRaw });
      const db = readDB(); ensureStats(db);
      db.stats.totalAirdropTokens = (db.stats.totalAirdropTokens || 0) + (Number(boughtRaw) / (10 ** decimals));
      db.stats.totalAirdropRecipients = (db.stats.totalAirdropRecipients || 0) + airdropCount;
      db.stats.airdropWins = (db.stats.airdropWins || 0) + 1;
      db.stats.totalCycles += 1; db.stats.totalSpendSol += spendSol;
      db.stats.lastWinner = 'airdrop'; db.stats.lastSpendSol = spendSol; db.stats.lastBurnTokens = 0;
      db.recent.push({ t:Date.now(), status:'ok', action:'airdrop', spendSol, boughtRaw: boughtRaw.toString(), details:{ recipients: airdropCount }, sigClaim, sigBuy, sigBurn: null, sigsAirdrop: airdropSigs });
      if (db.recent.length>30) db.recent.shift(); writeDB(db);
    }

    startNewVoteWindow(`Winner: ${voteChoice}`);
    // Invalidate holders cache so next call refreshes immediately
    holdersCache.at = 0;

    processing=false; return { ok:true };

  } catch(e){
    const db = readDB(); ensureStats(db);
    db.lastError = e?.message || String(e);
    db.recent.push({ t:Date.now(), status:'error', error: db.lastError });
    if (db.recent.length>30) db.recent.shift();
    writeDB(db); startNewVoteWindow('Error — new round started');

    holdersCache.at = 0; // also invalidate on error
    processing=false; return { ok:false, error: db.lastError };
  }
}

/* tick */
setInterval(()=>{
  const db = readDB(); ensureStats(db);
  if (processing) return;
  if (db.phase === 'voting' && Date.now() >= db.voteWindowEndsAt) {
    db.phase = 'calculating'; writeDB(db);
    enqueue(()=>executeRound());
  }
}, 1000);

/* admin */
app.post('/api/reset', (req,res)=>{
  const { key } = req.body || {};
  if (!RESET_KEY || key !== RESET_KEY) return res.status(403).json({ error:'forbidden' });
  startNewVoteWindow('Manual reset'); res.json({ ok:true, phase:'voting' });
});
app.post('/api/trigger', async (_req,res)=>{ res.json(await enqueue(()=>executeRound())); });

/* boot */
server.listen(Number(PORT), ()=>{
  console.log(`Cult of DAO server running on http://localhost:${PORT}`);
  console.log(`Wallet: ${DEV.publicKey.toBase58()}`);
});
