/**
 * HybriOX Professional-Grade Backend Proxy & Asset Management Server (Final Master Version - Synced with HybriX HUD)
 * - Full Multi-Provider Support & High-Speed Racing Architecture (Twelve Data vs Finnhub vs Alpha Vantage)
 * - Strict Master Registry Whitelist (Authorized Instruments)
 * - WSM200InstitutionalStrategy (Top-Down M30 -> M15 -> M5 & Strict Net Profit Minimum $2.00 Validation)
 * - Autonomous Forex Factory News Guard (High-Impact USD Filter - 30 Min Window)
 * - Tier Distribution Pipeline, Tier Limits Sync, AI Strategy Endpoint & WebSocket Integration
 * - ES Module Syntax (Compatible with package.json "type": "module")
 */

import express from 'express';
import cors from 'cors';
import axios from 'axios';
import http from 'http';
import { WebSocket, WebSocketServer } from 'ws';
import admin from 'firebase-admin';

// Inisialisasi Firebase Admin untuk Backend
if (!admin.apps.length) {
    try {
        if (process.env.FIREBASE_SERVICE_ACCOUNT) {
            const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT);
            admin.initializeApp({
                credential: admin.credential.cert(serviceAccount)
            });
        } else {
            admin.initializeApp();
        }
    } catch (e) {
        console.log("Firebase Admin init notice:", e.message);
    }
}
const db = admin.apps.length ? admin.firestore() : null;

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

app.use(cors());
app.use(express.json());

// 1. MASTER REGISTRY WHITELIST
const MASTER_WHITELIST = [
    "EURUSD", "GBPJPY", "XAUUSD"
];

// 2. RUNTIME CONFIGURATION FOR API KEYS, PROVIDERS & TIER LIMITS
let runtimeConfig = {
    twelveApiKey: process.env.TWELVE_DATA_API_KEY || '',
    finnhubKey: process.env.FINNHUB_KEY || '',
    alphaVantageKey: process.env.ALPHA_VANTAGE_KEY || '',
    geminiApiKey: process.env.GEMINI_API_KEY || '',
    tier: 'free',
    selectedVipStrategy: '',
    tierLimits: {
        standardSignalLimit: '',
        standardScanLimit: '',
        premiumSignalLimit: '',
        premiumScanLimit: ''
    }
};

// State Otonom Backend
let BackendState = {
    isRunning: true,
    econCalendarFilterActive: true,
    activeSessions: {
        asia: { start: 5, end: 14 },     // 05:00 - 14:00
        london: { start: 14, end: 22 },  // 14:00 - 22:00
        newYork: { start: 20, end: 4 }   // 20:00 - 04:00
    },
    cachedNewsEvents: [],
    lastNewsFetchTime: 0
};

const backendLastSignalRecord = {};

async function loadGlobalConfigFromFirebase() {
    try {
        if (db) {
            let docSnap = await db.collection('settings').doc('global_config').get();
            if (docSnap.exists) {
                let data = docSnap.data();
                runtimeConfig.twelveApiKey = data.twelveApiKey !== undefined ? data.twelveApiKey : (process.env.TWELVE_DATA_API_KEY || '');
                runtimeConfig.finnhubKey = data.finnhubKey !== undefined ? data.finnhubKey : (process.env.FINNHUB_KEY || '');
                runtimeConfig.alphaVantageKey = data.alphaVantageKey !== undefined ? data.alphaVantageKey : (process.env.ALPHA_VANTAGE_KEY || '');
                runtimeConfig.geminiApiKey = data.geminiApiKey !== undefined ? data.geminiApiKey : (process.env.GEMINI_API_KEY || '');
                runtimeConfig.tier = data.tier || 'free';
                if (data.selectedVipStrategy !== undefined) {
                    runtimeConfig.selectedVipStrategy = data.selectedVipStrategy;
                }
                if (data.tierLimits && typeof data.tierLimits === 'object') {
                    runtimeConfig.tierLimits = { ...runtimeConfig.tierLimits, ...data.tierLimits };
                }
                console.log('[Server Startup] Global API Keys & Tier Config berhasil disinkronkan dari Firebase Firestore.');
            }
        }
    } catch (error) {
        console.log('[Server Startup] Menggunakan konfigurasi default Environment Variables.');
    }
}

loadGlobalConfigFromFirebase();

const PROVIDERS = {
    twelveData: { baseUrl: "https://api.twelvedata.com" },
    binance: { baseUrl: "https://api.binance.com/api/v3" },
    alphaVantage: { baseUrl: "https://www.alphavantage.co/query" },
    finnhub: { baseUrl: "https://finnhub.io/api/v1" }
};

const marketCache = new Map();
const CACHE_TTL = 15000;

// Pembersih Cache Otomatis untuk Mencegah Memory Leak (Produksi)
setInterval(() => {
    const now = Date.now();
    for (const [key, val] of marketCache.entries()) {
        if (now - val.timestamp > CACHE_TTL * 4) {
            marketCache.delete(key);
        }
    }
}, 60000);

function formatSymbolForProvider(cleanSymbol, provider) {
    if (provider === 'twelveData') {
        if (cleanSymbol.length === 6 && !cleanSymbol.includes('/') && !['BTCUSD', 'ETHUSD'].includes(cleanSymbol)) {
            return `${cleanSymbol.slice(0, 3)}/${cleanSymbol.slice(3)}`;
        }
    } else if (provider === 'binance') {
        return cleanSymbol.replace('USD', 'USDT');
    }
    return cleanSymbol;
}

// MODUL PENGAMAN: FOREX FACTORY PUBLIC ECONOMIC CALENDAR (Jendela 30 Menit)
async function fetchAndCacheEconomicCalendar() {
    let now = Date.now();
    if (now - BackendState.lastNewsFetchTime < 14400000 && BackendState.cachedNewsEvents.length > 0) {
        return BackendState.cachedNewsEvents;
    }

    try {
        const response = await axios.get('https://nfs.faireconomy.media/ff_calendar_thisweek.json', { timeout: 10000 });
        if (Array.isArray(response.data)) {
            BackendState.cachedNewsEvents = response.data;
            BackendState.lastNewsFetchTime = now;
            console.log(`[News Guard] Berhasil menyinkronkan ${response.data.length} jadwal berita ekonomi global.`);
        }
    } catch (e) {
        console.log('[News Guard Warning] Gagal menarik data kalender ekonomi publik:', e.message);
    }
    return BackendState.cachedNewsEvents;
}

async function isHighImpactNewsBlackout() {
    if (!BackendState.econCalendarFilterActive) return false;

    let events = await fetchAndCacheEconomicCalendar();
    if (!events || events.length === 0) return false;

    let currentTime = Date.now();
    let blackoutWindowMs = 30 * 60 * 1000; // 30 Menit sebelum & sesudah berita

    for (let ev of events) {
        if (ev.country === 'USD' && ev.impact && ev.impact.toLowerCase() === 'high') {
            let eventTime = new Date(ev.date).getTime();
            if (!isNaN(eventTime)) {
                let timeDiff = eventTime - currentTime;
                if (timeDiff >= -blackoutWindowMs && timeDiff <= blackoutWindowMs) {
                    console.log(`[News Blackout Active] Berita High-Impact USD terdeteksi: "${ev.title}" pada pukul ${ev.date}. Sinyal ditahan.`);
                    return true;
                }
            }
        }
    }
    return false;
}

// MACRO CACHE M30 DARI FIRESTORE
async function getMacroCache400(pairSymbol) {
    try {
        if (db) {
            let docSnap = await db.collection('macro_candles').doc('latest_m30').get();
            if (docSnap.exists) {
                let data = docSnap.data();
                let cleanSym = (pairSymbol || "").toUpperCase();
                
                if (data.candles && Array.isArray(data.candles[cleanSym]) && data.candles[cleanSym].length > 0) {
                    return data.candles[cleanSym].slice(-400);
                }
            }
        }
    } catch (e) {
        console.log(`[Macro Cache Warning] Gagal memuat cache Firestore untuk ${pairSymbol}:`, e.message);
    }
    return [];
}

const delay = (ms) => new Promise(resolve => setTimeout(resolve, ms));

// =============================
// SISTEM RACING + SAFE RETRY 
// =============================
async function fetchCandlesWithRacing(pairSymbol, timeframeMinutes, maxRetries = 2) {
    let cleanSymbol = pairSymbol.toUpperCase();
    let intervalParam = timeframeMinutes === 15 ? '15min' : '5min';
    let resolutionParam = timeframeMinutes === 15 ? '15' : '5';

    const taskTwelve = async () => {
        let activeKey = runtimeConfig.twelveApiKey || process.env.TWELVE_DATA_API_KEY;
        if (!activeKey) throw new Error("Twelve Data key kosong");
        let formattedSym = formatSymbolForProvider(cleanSymbol, 'twelveData');
        let url = `${PROVIDERS.twelveData.baseUrl}/time_series?symbol=${encodeURIComponent(formattedSym)}&interval=${intervalParam}&outputsize=200&apikey=${activeKey}`;
        let res = await axios.get(url, { timeout: 6000 });
        let data = res.data;
        if (data && data.values && Array.isArray(data.values)) {
            let candles = data.values.reverse().map(item => [
                new Date(item.datetime).getTime(),
                parseFloat(item.open), parseFloat(item.high), parseFloat(item.low), parseFloat(item.close), parseFloat(item.volume || 100)
            ]);
            if (candles.length > 0) return { provider: 'TwelveData', candles };
        }
        throw new Error("Twelve Data format invalid");
    };

    const taskFinnhub = async () => {
        let apiKey = runtimeConfig.finnhubKey || process.env.FINNHUB_KEY;
        if (!apiKey) throw new Error("Finnhub key kosong");
        let isFx = cleanSymbol.length === 6 || cleanSymbol.includes('XAU');
        let finnhubSym = cleanSymbol.includes('XAU') ? 'XAU_USD' : cleanSymbol;
        let now = Math.floor(Date.now() / 1000);
        let fromTime = now - (5 * 24 * 60 * 60); 
        let url = isFx 
            ? `${PROVIDERS.finnhub.baseUrl}/forex/candle?symbol=OANDA:${finnhubSym}&resolution=${resolutionParam}&from=${fromTime}&to=${now}&token=${apiKey}`
            : `${PROVIDERS.finnhub.baseUrl}/stock/candle?symbol=${cleanSymbol}&resolution=${resolutionParam}&from=${fromTime}&to=${now}&token=${apiKey}`;
        let res = await axios.get(url, { timeout: 6000 });
        let data = res.data;
        if (data && data.s === 'ok' && Array.isArray(data.t)) {
            let candles = data.t.map((t, idx) => [
                t * 1000,
                parseFloat(data.o[idx]), parseFloat(data.h[idx]), parseFloat(data.l[idx]), parseFloat(data.c[idx]), parseFloat(data.v[idx] || 100)
            ]);
            if (candles.length > 0) return { provider: 'Finnhub', candles };
        }
        throw new Error("Finnhub format invalid");
    };

    const taskAlpha = async () => {
        let apiKey = runtimeConfig.alphaVantageKey || process.env.ALPHA_VANTAGE_KEY;
        if (!apiKey) throw new Error("Alpha Vantage key kosong");
        let isFx = cleanSymbol.length === 6 || cleanSymbol.includes('XAU');
        let base = cleanSymbol.slice(0, 3);
        let quote = cleanSymbol.slice(3);
        if (cleanSymbol.includes('XAU')) { base = 'XAU'; quote = 'USD'; }
        let url = isFx
            ? `${PROVIDERS.alphaVantage.baseUrl}?function=FX_INTRADAY&from_symbol=${base}&to_symbol=${quote}&interval=${intervalParam}&outputsize=full&apikey=${apiKey}`
            : `${PROVIDERS.alphaVantage.baseUrl}?function=TIME_SERIES_INTRADAY&symbol=${cleanSymbol}&interval=${intervalParam}&outputsize=full&apikey=${apiKey}`;
        let res = await axios.get(url, { timeout: 7000 });
        let data = res.data;
        let timeSeriesKey = Object.keys(data).find(k => k.includes('Time Series'));
        if (timeSeriesKey && data[timeSeriesKey]) {
            let tsData = data[timeSeriesKey];
            let candles = Object.entries(tsData).map(([timestamp, vals]) => [
                new Date(timestamp).getTime(),
                parseFloat(vals['1. open']), parseFloat(vals['2. high']), parseFloat(vals['3. low']), parseFloat(vals['4. close']), parseFloat(vals['5. volume'] || 100)
            ]).sort((a, b) => a[0] - b[0]);
            if (candles.length > 0) return { provider: 'AlphaVantage', candles };
        }
        throw new Error("Alpha Vantage format invalid");
    };

    for (let attempt = 1; attempt <= maxRetries; attempt++) {
        try {
            let winner = await Promise.any([taskTwelve(), taskFinnhub(), taskAlpha()]);
            if (winner && winner.candles && winner.candles.length > 0) {
                return winner.candles;
            }
        } catch (aggregateError) {
            if (attempt < maxRetries) {
                await delay(3000);
            }
        }
    }

    return [];
}

// MESIN INSTITUSIONAL
async function runInstitutionalEnginePipeline(pairSymbol, timeframe) {
    if (!BackendState.isRunning) {
        return null;
    }

    try {
        let [m15Candles, m5Candles] = await Promise.all([
            fetchCandlesWithRacing(pairSymbol, 15),
            fetchCandlesWithRacing(pairSymbol, 5)
        ]);

        let m30MacroCandles = await getMacroCache400(pairSymbol);

        if (m15Candles.length < 50 || m30MacroCandles.length < 50 || m5Candles.length < 10) {
            return { status: 'NO_SIGNAL', reason: 'Data multi-timeframe belum lengkap.' };
        }

        let signalResult = evaluateWSM200InstitutionalStrategy(m30MacroCandles, m15Candles, m5Candles, pairSymbol);

        if (signalResult && signalResult.status === 'TRIGGERED') {
            let currentCandleTime = m15Candles[m15Candles.length - 1][0];
            let currentPrice = m15Candles[m15Candles.length - 1][4];
            let stratContextKey = `${pairSymbol}_wsm200_sniper_m5`;
            let lastStratRecord = backendLastSignalRecord[stratContextKey];

            if (lastStratRecord && currentCandleTime <= lastStratRecord.candleTime) {
                return { status: 'NO_SIGNAL' };
            }

            backendLastSignalRecord[stratContextKey] = {
                candleTime: currentCandleTime,
                price: currentPrice
            };
            return signalResult;
        }

        return signalResult;
    } catch (e) {
        console.error('[Engine Pipeline Error]:', e.message);
        return null;
    }
}

// WSM-200 GOLD STRICT ENGINE (Dengan Validasi Net Profit Minimal $2.00 & Tanpa Fallback)
function evaluateWSM200InstitutionalStrategy(candlesM30, candlesM15, candlesM5, pairSymbol) {
    let cleanSym = (pairSymbol || "").toUpperCase();
    let isGold = cleanSym.includes("XAU") || cleanSym.includes("GOLD");
    if (!isGold) return { status: 'NO_SIGNAL' };

    let currentPrice = candlesM5[candlesM5.length - 1][4];

    // 1. MAKRO M30: Menentukan Bias Arah (Discount Buy / Premium Sell)
    let m30Sample = candlesM30.slice(-400);
    let m30High = m30Sample.length > 0 ? Math.max(...m30Sample.map(c => c[2])) : currentPrice;
    let m30Low = m30Sample.length > 0 ? Math.min(...m30Sample.map(c => c[3])) : currentPrice;
    let m30Equilibrium = (m30High + m30Low) / 2;
    let macroBias = currentPrice < m30Equilibrium ? 'DISCOUNT_BUY' : 'PREMIUM_SELL';

    // 2. STRUKTUR M15: Penentuan S/R untuk Target TP
    let m15Sample = candlesM15.slice(-200);
    let m15Supports = [];
    let m15Resistances = [];

    for (let i = 2; i < m15Sample.length - 2; i++) {
        let h = m15Sample[i][2];
        let l = m15Sample[i][3];
        if (h > m15Sample[i-1][2] && h > m15Sample[i-2][2] && h > m15Sample[i+1][2] && h > m15Sample[i+2][2]) {
            m15Resistances.push(h);
        }
        if (l < m15Sample[i-1][3] && l < m15Sample[i-2][3] && l < m15Sample[i+1][3] && l < m15Sample[i+2][3]) {
            m15Supports.push(l);
        }
    }

    // 3. STRUKTUR M5: Penentuan S/R Mikro untuk Basis Stop Loss (SL)
    let m5Sample = candlesM5.slice(-200);
    let m5Supports = [];
    let m5Resistances = [];

    for (let i = 2; i < m5Sample.length - 2; i++) {
        let h = m5Sample[i][2];
        let l = m5Sample[i][3];
        if (h > m5Sample[i-1][2] && h > m5Sample[i-2][2] && h > m5Sample[i+1][2] && h > m5Sample[i+2][2]) {
            m5Resistances.push(h);
        }
        if (l < m5Sample[i-1][3] && l < m5Sample[i-2][3] && l < m5Sample[i+1][3] && l < m5Sample[i+2][3]) {
            m5Supports.push(l);
        }
    }

    let actionType = null;
    let targetSupport = null;
    let targetResistance = null;
    let zoneThreshold = 4.0;

    // 4. EKSEKUSI M5: Konfirmasi Titik Entry
    if (macroBias === 'DISCOUNT_BUY') {
        let validSupports = m15Supports.filter(s => s < currentPrice);
        if (validSupports.length > 0) {
            targetSupport = Math.max(...validSupports);
            let m5RecentLows = candlesM5.length >= 6 ? Math.min(...candlesM5.slice(-6).map(c => c[3])) : currentPrice;
            if (Math.abs(m5RecentLows - targetSupport) <= zoneThreshold || (currentPrice >= targetSupport && currentPrice <= targetSupport + (zoneThreshold * 1.5))) {
                actionType = 'BUY_LIMIT';
            }
        }
    } else {
        let validResistances = m15Resistances.filter(r => r > currentPrice);
        if (validResistances.length > 0) {
            targetResistance = Math.min(...validResistances);
            let m5RecentHighs = candlesM5.length >= 6 ? Math.max(...candlesM5.slice(-6).map(c => c[2])) : currentPrice;
            if (Math.abs(m5RecentHighs - targetResistance) <= zoneThreshold || (currentPrice <= targetResistance && currentPrice >= targetResistance - (zoneThreshold * 1.5))) {
                actionType = 'SELL_LIMIT';
            }
        }
    }

    if (!actionType) {
        return { status: 'NO_SIGNAL' };
    }

    let entryPrice = currentPrice;

    // 5. STOP LOSS M5 DINAMIS + BUFFER ATR
    let trList = [];
    for (let i = 1; i < candlesM5.length; i++) {
        let high = candlesM5[i][2], low = candlesM5[i][3], prevClose = candlesM5[i - 1][4];
        trList.push(Math.max(high - low, Math.abs(high - prevClose), Math.abs(low - prevClose)));
    }

    let effectiveLookback = 80;
    for (let p = 80; p <= 100; p += 5) {
        if (trList.length >= p) {
            effectiveLookback = p;
        }
    }

    let baseAtr = trList.length >= effectiveLookback 
        ? (trList.slice(-effectiveLookback).reduce((a, b) => a + b, 0) / effectiveLookback) 
        : (currentPrice * 0.001);
    
    let clampedAtr = Math.max(7.5, Math.min(20, baseAtr * 0.75));
    let goldStructuralBuffer = Math.max(1.5, clampedAtr);

    let sl = 0;
    let rawTargets = [];

    if (actionType === 'BUY_LIMIT') {
        let validM5Supports = m5Supports.filter(s => s < entryPrice);
        let baseM5Support = validM5Supports.length > 0 ? Math.max(...validM5Supports) : (entryPrice - 2.0);
        sl = Number((baseM5Support - goldStructuralBuffer).toFixed(2));

        let upperResistances = m15Resistances.filter(r => r > entryPrice).sort((a, b) => a - b);
        rawTargets = upperResistances;
    } else {
        let validM5Resistances = m5Resistances.filter(r => r > entryPrice);
        let baseM5Resistance = validM5Resistances.length > 0 ? Math.min(...validM5Resistances) : (entryPrice + 2.0);
        sl = Number((baseM5Resistance + goldStructuralBuffer).toFixed(2));

        let lowerSupports = m15Supports.filter(s => s < entryPrice).sort((a, b) => b - a);
        rawTargets = lowerSupports;
    }

    // 6. VALIDASI STRICT: TARGET BERSIH MINIMAL $2.00 BERDASARKAN SNR M15 TANPA FALLBACK
    let brokerSpread = 0.36;     // Spread riil MT5 ($0.36)
    let brokerCommission = 0.07; // Komisi broker standar ($0.07)
    let safetyBuffer = 0.25;     // Buffer pengaman ($0.25)
    let totalCostDeduction = brokerSpread + brokerCommission + safetyBuffer; // Total $0.68

    let targetNetMinimumUsd = 2.0; // Target bersih minimal $2.00

    let validTargets = [];
    for (let targetPrice of rawTargets) {
        let rawDistanceUsd = Math.abs(targetPrice - entryPrice);
        let netDistanceUsd = rawDistanceUsd - totalCostDeduction;

        if (netDistanceUsd >= targetNetMinimumUsd) {
            validTargets.push(targetPrice);
        }
    }

    if (validTargets.length === 0) {
        return { 
            status: 'NO_SIGNAL', 
            reason: 'Ditolak: Struktur SNR M15 tidak memenuhi syarat minimum net profit $2.00 setelah dikurangi biaya transaksi.' 
        };
    }

    let tp1 = validTargets[0] || null;
    let tp2 = validTargets.length > 1 ? validTargets[1] : null;
    let tp3 = validTargets.length > 2 ? validTargets[2] : null;
    let tpCount = validTargets.length;

    return {
        signalId: 'WSM200_GOLD_STRICT_' + Date.now(),
        pair: pairSymbol,
        timeframe: '15',
        timeframeDetail: 'M30->M15(Strict TP)->M5(SL M5+ATR)',
        status: 'TRIGGERED',
        strategyName: 'WSM-200 Gold Strict Engine (No Fallback TP)',
        actionType: actionType,
        price: Number(entryPrice.toFixed(2)),
        entryZone: Number(entryPrice.toFixed(2)),
        sl: sl,
        targets: validTargets.filter(Boolean),
        tpCount: tpCount,
        tp1: tp1,
        tp2: tp2,
        tp3: tp3,
        bepTrigger: tp1,
        bepActive: false,
        timestamp: Date.now()
    };
}


// REST API ENDPOINTS
app.get('/api/health', (req, res) => {
    return res.json({
        status: 'online',
        isRunning: BackendState.isRunning,
        whitelist: MASTER_WHITELIST,
        timestamp: Date.now()
    });
});

app.get('/api/macro/latest', async (req, res) => {
    try {
        if (!db) return res.status(500).json({ success: false, message: 'Firestore belum diinisialisasi.' });
        let docSnap = await db.collection('macro_candles').doc('latest_m30').get();
        if (!docSnap.exists) return res.status(404).json({ success: false, message: 'Data M30 belum tersedia.' });
        return res.json(docSnap.data());
    } catch (error) {
        return res.status(500).json({ success: false, error: error.message });
    }
});

app.post('/api/verify-dev', (req, res) => {
    const { password } = req.body;
    const devPassword = process.env.DEV_PASSWORD;
    if (!devPassword) return res.status(500).json({ success: false, message: "DEV_PASSWORD belum diatur." });
    if (password && password.trim() === devPassword) {
        return res.json({ success: true });
    }
    return res.status(401).json({ success: false });
});

app.post('/api/developer/config', async (req, res) => {
    try {
        const {
            password,
            twelveApiKey, finnhubKey, alphaVantageKey, geminiApiKey, tier,
            standardSignalLimit, standardScanLimit, premiumSignalLimit, premiumScanLimit,
            selectedVipStrategy
        } = req.body || {};

        // Jika menyertakan password (dari tombol Simpan Global Override), validasi dengan DEV_PASSWORD
        if (password !== undefined) {
            const devPassword = process.env.DEV_PASSWORD;
            if (!devPassword || String(password).trim() !== devPassword) {
                return res.status(401).json({ success: false, message: 'Sandi pengembang tidak valid.' });
            }
        }

        let firestoreUpdate = { updatedAt: new Date().toISOString() };

        if (twelveApiKey !== undefined && twelveApiKey.trim() !== '') {
            runtimeConfig.twelveApiKey = twelveApiKey.trim();
            firestoreUpdate.twelveApiKey = twelveApiKey.trim();
        }
        if (finnhubKey !== undefined && finnhubKey.trim() !== '') {
            runtimeConfig.finnhubKey = finnhubKey.trim();
            firestoreUpdate.finnhubKey = finnhubKey.trim();
        }
        if (alphaVantageKey !== undefined && alphaVantageKey.trim() !== '') {
            runtimeConfig.alphaVantageKey = alphaVantageKey.trim();
            firestoreUpdate.alphaVantageKey = alphaVantageKey.trim();
        }
        if (geminiApiKey !== undefined && geminiApiKey.trim() !== '') {
            runtimeConfig.geminiApiKey = geminiApiKey.trim();
            firestoreUpdate.geminiApiKey = geminiApiKey.trim();
        }
        if (tier !== undefined) {
            runtimeConfig.tier = tier;
            firestoreUpdate.tier = tier;
        }
        if (selectedVipStrategy !== undefined) {
            runtimeConfig.selectedVipStrategy = selectedVipStrategy;
            firestoreUpdate.selectedVipStrategy = selectedVipStrategy;
        }

        let limitChanged = false;
        if (standardSignalLimit !== undefined) {
            runtimeConfig.tierLimits.standardSignalLimit = standardSignalLimit;
            limitChanged = true;
        }
        if (standardScanLimit !== undefined) {
            runtimeConfig.tierLimits.standardScanLimit = standardScanLimit;
            limitChanged = true;
        }
        if (premiumSignalLimit !== undefined) {
            runtimeConfig.tierLimits.premiumSignalLimit = premiumSignalLimit;
            limitChanged = true;
        }
        if (premiumScanLimit !== undefined) {
            runtimeConfig.tierLimits.premiumScanLimit = premiumScanLimit;
            limitChanged = true;
        }
        if (limitChanged) {
            firestoreUpdate.tierLimits = runtimeConfig.tierLimits;
        }

        if (db) {
            await db.collection('settings').doc('global_config').set(firestoreUpdate, { merge: true });
        }

        return res.json({ success: true });
    } catch (error) {
        return res.status(500).json({ success: false, error: error.message });
    }
});

// ENDPOINT AI GENERATED & STRATEGY BUILDER (SINKRON DENGAN FRONTEND)
app.post('/api/ai/generate-strategy', async (req, res) => {
    try {
        const { prompt, customApiKey } = req.body || {};
        if (!prompt || !String(prompt).trim()) {
            return res.status(400).json({ success: false, message: 'Prompt konsultasi wajib diisi.' });
        }

        const apiKey = (customApiKey && String(customApiKey).trim()) || runtimeConfig.geminiApiKey || process.env.GEMINI_API_KEY;
        if (!apiKey) {
            return res.status(400).json({ success: false, message: 'Gemini API Key belum dikonfigurasi di server maupun pengaturan pribadi.' });
        }

        const aiUrl = `https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key=${encodeURIComponent(apiKey)}`;
        const aiRes = await axios.post(aiUrl, {
            contents: [{
                parts: [{
                    text: `Anda adalah asisten perancang strategi trading teknikal untuk pair utama (XAUUSD, GBPJPY, EURUSD). Berikan analisis atau rancangan aturan strategi yang ringkas, terstruktur, dan jelas dalam bahasa Indonesia.

Pertanyaan/permintaan pengguna: ${prompt}`
                }]
            }]
        }, { timeout: 15000 });

        const replyText = aiRes.data?.candidates?.[0]?.content?.parts?.[0]?.text || 'Konsep strategi berhasil disusun.';
        return res.json({ success: true, reply: replyText, strategyCode: replyText });
    } catch (error) {
        return res.status(500).json({ success: false, message: error.message });
    }
});

app.get('/api/symbols/search', (req, res) => {
    const q = (req.query.q || '').trim().toUpperCase();
    if (!q || q.length < 2) return res.json({ success: true, symbols: [] });
    const filtered = MASTER_WHITELIST.filter(symbol => symbol.includes(q));
    res.json({ success: true, symbols: filtered });
});

app.post('/api/validate-symbol', (req, res) => {
    const { symbol } = req.body;
    const cleanSymbol = (symbol || "").trim().toUpperCase();
    if (MASTER_WHITELIST.includes(cleanSymbol)) {
        return res.json({ valid: true, symbol: cleanSymbol });
    }
    return res.status(400).json({ valid: false });
});

app.get('/api/proxy/candles', async (req, res) => {
    try {
        const { provider = 'twelvedata', symbol, interval, finnhubSymbol, resolution, from, to, isForex, isDaily, base, quote } = req.query;
        const cleanSymbol = (symbol || "").trim().toUpperCase();

        if (provider === 'twelvedata') {
            const apiKey = runtimeConfig.twelveApiKey || process.env.TWELVE_DATA_API_KEY || "demo";
            const t12Interval = interval || '15min';
            const formattedSym = formatSymbolForProvider(cleanSymbol, 'twelveData');
            const targetUrl = `${PROVIDERS.twelveData.baseUrl}/time_series?symbol=${encodeURIComponent(formattedSym)}&interval=${t12Interval}&outputsize=200&apikey=${apiKey}`;
            const response = await axios.get(targetUrl);
            return res.json(response.data);
        } else if (provider === 'finnhub') {
            const apiKey = runtimeConfig.finnhubKey || process.env.FINNHUB_KEY || "c8888888888888888888";
            const isFx = isForex === 'true';
            let targetUrl = isFx 
                ? `${PROVIDERS.finnhub.baseUrl}/forex/candle?symbol=OANDA:${finnhubSymbol || cleanSymbol}&resolution=${resolution || '15'}&from=${from}&to=${to}&token=${apiKey}`
                : `${PROVIDERS.finnhub.baseUrl}/stock/candle?symbol=${cleanSymbol}&resolution=${resolution || '15'}&from=${from}&to=${to}&token=${apiKey}`;
            const response = await axios.get(targetUrl);
            return res.json(response.data);
        } else if (provider === 'alphavantage') {
            const apiKey = runtimeConfig.alphaVantageKey || process.env.ALPHA_VANTAGE_KEY || "demo";
            const isFx = isForex === 'true';
            const daily = isDaily === 'true';
            let targetUrl = isFx
                ? (daily ? `${PROVIDERS.alphaVantage.baseUrl}?function=FX_DAILY&from_symbol=${base}&to_symbol=${quote}&outputsize=full&apikey=${apiKey}` : `${PROVIDERS.alphaVantage.baseUrl}?function=FX_INTRADAY&from_symbol=${base}&to_symbol=${quote}&interval=${interval || '15min'}&outputsize=full&apikey=${apiKey}`)
                : (daily ? `${PROVIDERS.alphaVantage.baseUrl}?function=TIME_SERIES_DAILY&symbol=${cleanSymbol}&outputsize=full&apikey=${apiKey}` : `${PROVIDERS.alphaVantage.baseUrl}?function=TIME_SERIES_INTRADAY&symbol=${cleanSymbol}&interval=${interval || '15min'}&outputsize=full&apikey=${apiKey}`);
            const response = await axios.get(targetUrl);
            return res.json(response.data);
        } else {
            return res.status(400).json({ success: false });
        }
    } catch (error) {
        return res.status(500).json({ success: false, message: error.message });
    }
});

app.get('/api/v1/market', async (req, res) => {
    const { symbol, interval = '1h', provider = 'twelveData' } = req.query;
    const cleanSymbol = (symbol || "").trim().toUpperCase();

    if (!MASTER_WHITELIST.includes(cleanSymbol)) {
        return res.status(403).json({ error: "Access Denied" });
    }

    const cacheKey = `${provider}_${cleanSymbol}_${interval}`;
    const cachedData = marketCache.get(cacheKey);
    if (cachedData && (Date.now() - cachedData.timestamp < CACHE_TTL)) {
        return res.json({ source: 'cache', data: cachedData.data });
    }

    try {
        let responseData;
        const formattedSymbol = formatSymbolForProvider(cleanSymbol, provider);

        if (provider === 'twelveData') {
            const activeKey = runtimeConfig.twelveApiKey || process.env.TWELVE_DATA_API_KEY || "demo";
            const url = `${PROVIDERS.twelveData.baseUrl}/time_series?symbol=${formattedSymbol}&interval=${interval}&apikey=${activeKey}`;
            const response = await axios.get(url);
            responseData = response.data;
        } else if (provider === 'binance') {
            const url = `${PROVIDERS.binance.baseUrl}/klines?symbol=${formattedSymbol}&interval=${interval}`;
            const response = await axios.get(url);
            responseData = response.data;
        } else if (provider === 'alphaVantage') {
            const activeKey = runtimeConfig.alphaVantageKey || process.env.ALPHA_VANTAGE_KEY || "demo";
            const isDaily = ['240', 'D', 'W', 'M'].includes(interval);
            const functionType = isDaily ? 'TIME_SERIES_DAILY' : 'TIME_SERIES_INTRADAY';
            const intervalParam = isDaily ? '' : `&interval=${interval}`;
            const url = `${PROVIDERS.alphaVantage.baseUrl}?function=${functionType}&symbol=${formattedSymbol}${intervalParam}&apikey=${activeKey}`;
            const response = await axios.get(url);
            responseData = response.data;
        } else {
            throw new Error("Provider tidak dikenal.");
        }

        marketCache.set(cacheKey, { timestamp: Date.now(), data: responseData });
        return res.json({ source: provider, data: responseData });
    } catch (error) {
        return res.status(500).json({ error: "Provider Error", details: error.message });
    }
});

app.post('/api/sync', (req, res) => {
    const tradeRecord = req.body;
    return res.json({ success: true, data: tradeRecord });
});

// TIER PIPELINE
function routeSignalThroughTierPipeline(signalData, clientTier) {
    const tier = (clientTier || 'free').toLowerCase();

    if (tier === 'developer' || tier === 'admin') {
        return { 
            ...signalData, 
            tierTarget: 'DEVELOPER_FULL_ACCESS', 
            allowed: true 
        };
    }

    if (tier === 'free' || !tier) {
        return { ...signalData, tierTarget: 'STANDARD', allowed: true };
    } 
    else if (tier === 'premium' || tier === 'vip') {
        return { ...signalData, tierTarget: 'PREMIUM', allowed: true };
    }
    return null;
}

// FUNGSI BROADCAST SINYAL WEBSOCKET YANG AMAN
function broadcastSignalToClients(signalResult) {
    if (!signalResult || signalResult.status !== 'TRIGGERED') return;

    wss.clients.forEach((client) => {
        try {
            if (client && client.readyState === WebSocket.OPEN) {
                const userTier = client.tier || 'free';
                const routedSignal = routeSignalThroughTierPipeline(signalResult, userTier);

                if (routedSignal && routedSignal.allowed) {
                    client.send(JSON.stringify({
                        type: 'DECENTRALIZED_SIGNAL_BROADCAST',
                        signal: routedSignal
                    }));
                }
            }
        } catch (err) {
            console.error('[WebSocket Broadcast Error]:', err.message);
        }
    });
}

// WEBSOCKET SERVER DENGAN HEARTBEAT & SINKRONISASI PROTOCOL FRONTEND
wss.on('connection', (ws) => {
    ws.tier = 'free';
    ws.isAlive = true;

    ws.on('pong', () => {
        ws.isAlive = true;
    });

    ws.on('message', async (message) => {
        try {
            const parsed = JSON.parse(message);
            const msgType = parsed.type || parsed.action || '';

            if (parsed.tier) {
                ws.tier = String(parsed.tier).toLowerCase();
            }

            if (msgType === 'INIT_DECENTRALIZED_CLIENT') {
                if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({
                        type: 'SYSTEM_STATUS',
                        tier: ws.tier,
                        isRunning: BackendState.isRunning,
                        message: `Jalur Soket HybriOX Aktif (Tier: ${ws.tier.toUpperCase()})`
                    }));
                }
            }
            else if (msgType === 'SYNC_TIER') {
                if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({
                        type: 'SYSTEM_STATUS',
                        tier: ws.tier,
                        message: `Tier soket disinkronkan ke ${ws.tier.toUpperCase()}`
                    }));
                }
            }
            else if (msgType === 'FORCE_TRIGGER_SCAN') {
                BackendState.isRunning = true;
                let signal = await runInstitutionalEnginePipeline("XAUUSD", "15");
                if (signal && signal.status === 'TRIGGERED') {
                    let routedSignal = routeSignalThroughTierPipeline(signal, ws.tier);
                    if (routedSignal && routedSignal.allowed && ws.readyState === WebSocket.OPEN) {
                        ws.send(JSON.stringify({ type: 'DECENTRALIZED_SIGNAL_BROADCAST', signal: routedSignal }));
                    }
                } else if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({
                        type: 'SYSTEM_STATUS',
                        message: (signal && signal.reason) || 'Scan selesai: belum ada sinyal TRIGGERED.'
                    }));
                }
            } 
            else if (msgType === 'EMERGENCY_STOP') {
                BackendState.isRunning = false;
                if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({ type: 'SYSTEM_STATUS', message: 'Emergency Stop aktif.' }));
                }
            } 
            else {
                if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({ status: 'ack', payload: parsed }));
                }
            }
        } catch (e) {
            if (ws.readyState === WebSocket.OPEN) {
                ws.send(JSON.stringify({ error: 'Format tidak valid.' }));
            }
        }
    });
});

const pingInterval = setInterval(() => {
    wss.clients.forEach((ws) => {
        if (ws.isAlive === false) return ws.terminate();
        ws.isAlive = false;
        ws.ping();
    });
}, 30000);

wss.on('close', () => {
    clearInterval(pingInterval);
});

// AUTONOMOUS SCHEDULER
function isWeekend() {
    const now = new Date();
    const day = now.getDay();
    return (day === 0 || day === 6);
}

function isWithinSessionRange() {
    const now = new Date();
    const currentHour = now.getHours();
    
    for (let sessionName in BackendState.activeSessions) {
        let sess = BackendState.activeSessions[sessionName];
        if (sess.start < sess.end) {
            if (currentHour >= sess.start && currentHour < sess.end) return true;
        } else {
            if (currentHour >= sess.start || currentHour < sess.end) return true;
        }
    }
    return false;
}

const AUTONOMOUS_INTERVAL_MS = 225000; // 3.75 Menit

setInterval(async () => {
    if (!BackendState.isRunning) return;
    if (isWeekend()) return;
    if (!isWithinSessionRange()) return;

    try {
        let inNewsBlackout = await isHighImpactNewsBlackout();
        if (inNewsBlackout) {
            return;
        }

        let targetSymbol = "XAUUSD";
        let signalResult = await runInstitutionalEnginePipeline(targetSymbol, "15");

        if (signalResult && signalResult.status === 'TRIGGERED') {
            broadcastSignalToClients(signalResult);
        }
    } catch (error) {
        console.error('[Autonomous Worker Error]:', error.message);
    }
}, AUTONOMOUS_INTERVAL_MS);

// PENANGANAN ERROR GLOBAL PROSES
process.on('unhandledRejection', (reason) => {
    console.error('Unhandled Rejection terdeteksi:', reason);
});

process.on('uncaughtException', (error) => {
    console.error('Uncaught Exception terdeteksi:', error);
});

// SERVER LISTEN
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`HybriOX Autonomous Backend aktif (Final Version) pada port ${PORT}`);
});
