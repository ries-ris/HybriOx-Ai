/**
 * HybriOX Autonomous Server & Asset Management Engine (autoServer.js)
 * - Synced with XAUUSD M30 Pipeline (fetch-candles.js) & WIB/UTC Schedule (05:30 - 23:00 WIB, Mon-Fri, :05 & :35)
 * - Full Multi-Provider Support & High-Speed Racing Architecture (Twelve Data vs Finnhub vs Alpha Vantage)
 * - Strict Master Registry Whitelist (Authorized Instruments)
 * - WSM200InstitutionalStrategy (Top-Down M30 -> M15 -> M5 & Strict Net Profit Minimum $2.00 Validation)
 * - Autonomous Forex Factory News Guard (High-Impact USD Filter - 30 Min Window)
 * - Two-Way Tier Config Endpoint (GET /api/tier/config & POST /api/developer/config), Daily Signal Quota & WebSocket
 * - ES Module Syntax (Compatible with package.json "type": "module")
 */

import express from 'express';
import cors from 'cors';
import axios from 'axios';
import http from 'http';
import { WebSocket, WebSocketServer } from 'ws';
import admin from 'firebase-admin';

// ============================================================================
// 1. INISIALISASI FIREBASE ADMIN
// ============================================================================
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

// ============================================================================
// 2. KONFIGURASI UTAMA, WHITELIST & WAKTU WIB <-> UTC
// ============================================================================
const MASTER_WHITELIST = [
    "EURUSD", "GBPJPY", "XAUUSD"
];

// Jadwal aktif selaras dengan fetch-candles.js:
// Senin-Jumat, 05:30 WIB s.d. 23:00 WIB (ekuivalen 22:30 UTC hari sebelumnya s.d. 16:00 UTC)
const M30_START_MINUTES_WIB = 5 * 60 + 30; // 05:30 WIB
const M30_END_MINUTES_WIB = 23 * 60;        // 23:00 WIB

function getWibClock(date = new Date()) {
    const formatter = new Intl.DateTimeFormat('en-US', {
        timeZone: 'Asia/Jakarta',
        weekday: 'short',
        hour: '2-digit',
        minute: '2-digit',
        hour12: false
    });

    const parts = formatter.formatToParts(date);
    const weekday = parts.find(p => p.type === 'weekday')?.value || '';
    const hour = parseInt(parts.find(p => p.type === 'hour')?.value || '0', 10);
    const minute = parseInt(parts.find(p => p.type === 'minute')?.value || '0', 10);

    const dayMap = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };
    const dayIndex = dayMap[weekday] ?? -1;

    return {
        dayIndex,
        weekday,
        hour,
        minute,
        totalMinutes: hour * 60 + minute,
        labelWib: `${weekday} ${String(hour).padStart(2, '0')}:${String(minute).padStart(2, '0')} WIB`
    };
}

function isActiveMarketWindowWib(date = new Date()) {
    const wib = getWibClock(date);
    const isWeekday = wib.dayIndex >= 1 && wib.dayIndex <= 5;
    const isWithinWindow = wib.totalMinutes >= M30_START_MINUTES_WIB && wib.totalMinutes <= M30_END_MINUTES_WIB;

    return {
        allowed: isWeekday && isWithinWindow,
        wib
    };
}

function getCurrentWibDateKey(date = new Date()) {
    return new Intl.DateTimeFormat('en-CA', {
        timeZone: 'Asia/Jakarta',
        year: 'numeric',
        month: '2-digit',
        day: '2-digit'
    }).format(date);
}

// Menyeragamkan timestamp ke format 'YYYY-MM-DD HH:mm:ss' (UTC) dan mengembalikan epoch ms
function normalizeTimestampString(rawTime) {
    if (typeof rawTime === 'number') {
        const ms = rawTime < 1e12 ? rawTime * 1000 : rawTime;
        return new Date(ms).toISOString().replace('T', ' ').slice(0, 19);
    }

    const str = String(rawTime).trim();
    if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(str)) {
        return str;
    }

    const isoCandidate = str.includes('T') ? str : str.replace(' ', 'T') + 'Z';
    const parsed = new Date(isoCandidate);
    if (!Number.isNaN(parsed.getTime())) {
        return parsed.toISOString().replace('T', ' ').slice(0, 19);
    }

    return str;
}

function toEpochMs(rawTime) {
    const norm = normalizeTimestampString(rawTime);
    const parsed = new Date(norm.replace(' ', 'T') + 'Z').getTime();
    return Number.isNaN(parsed) ? Date.now() : parsed;
}

// ============================================================================
// 3. RUNTIME CONFIG, TIER QUOTA TRACKER & STATE OTONOM
// ============================================================================
let runtimeConfig = {
    twelveApiKey: process.env.TWELVE_DATA_API_KEY || '',
    finnhubKey: process.env.FINNHUB_API_KEY || '',
    alphaVantageKey: process.env.ALPHA_VANTAGE_API_KEY || '',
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

let dailySignalTracker = {
    dateWib: '',
    counts: {
        standard: 0,
        premium: 0,
        developer: 0
    }
};

function syncDailyTrackerDate() {
    const todayKey = getCurrentWibDateKey();
    if (dailySignalTracker.dateWib !== todayKey) {
        dailySignalTracker.dateWib = todayKey;
        dailySignalTracker.counts = {
            standard: 0,
            premium: 0,
            developer: 0
        };
    }
}

function normalizeTierKey(rawTier) {
    const t = String(rawTier || 'free').toLowerCase().trim();
    if (t === 'developer' || t === 'admin') return 'developer';
    if (t === 'premium' || t === 'vip') return 'premium';
    return 'standard';
}

function parsePositiveLimit(rawValue) {
    if (rawValue === undefined || rawValue === null || String(rawValue).trim() === '') {
        return null;
    }
    const parsed = Number(rawValue);
    if (!Number.isFinite(parsed) || parsed < 0) return null;
    return Math.floor(parsed);
}

function getTierDailySignalLimit(tierKey) {
    const limits = runtimeConfig.tierLimits || {};
    if (tierKey === 'developer') return null;
    if (tierKey === 'premium') return parsePositiveLimit(limits.premiumSignalLimit);
    return parsePositiveLimit(limits.standardSignalLimit);
}

let BackendState = {
    isRunning: true,
    econCalendarFilterActive: true,
    activeSessions: {
        asia: { start: 5, end: 14 },
        london: { start: 14, end: 22 },
        newYork: { start: 20, end: 4 }
    },
    cachedNewsEvents: [],
    lastNewsFetchTime: 0
};

const backendLastSignalRecord = {};

async function loadGlobalConfigFromFirebase() {
    try {
        if (db) {
            const docSnap = await db.collection('settings').doc('global_config').get();
            if (docSnap.exists) {
                const data = docSnap.data();
                runtimeConfig.twelveApiKey = data.twelveApiKey !== undefined ? data.twelveApiKey : (process.env.TWELVE_DATA_API_KEY || '');
                runtimeConfig.finnhubKey = data.finnhubKey !== undefined ? data.finnhubKey : (process.env.FINNHUB_API_KEY || '');
                runtimeConfig.alphaVantageKey = data.alphaVantageKey !== undefined ? data.alphaVantageKey : (process.env.ALPHA_VANTAGE_API_KEY || '');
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

// ============================================================================
// 4. NEWS GUARD (FOREX FACTORY PUBLIC ECONOMIC CALENDAR)
// ============================================================================
async function fetchAndCacheEconomicCalendar() {
    const now = Date.now();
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

    const events = await fetchAndCacheEconomicCalendar();
    if (!events || events.length === 0) return false;

    const currentTime = Date.now();
    const blackoutWindowMs = 30 * 60 * 1000;

    for (const ev of events) {
        if (ev.country === 'USD' && ev.impact && ev.impact.toLowerCase() === 'high') {
            const eventTime = new Date(ev.date).getTime();
            if (!isNaN(eventTime)) {
                const timeDiff = eventTime - currentTime;
                if (timeDiff >= -blackoutWindowMs && timeDiff <= blackoutWindowMs) {
                    console.log(`[News Blackout Active] Berita High-Impact USD terdeteksi: "${ev.title}" pada pukul ${ev.date}. Sinyal ditahan.`);
                    return true;
                }
            }
        }
    }
    return false;
}

// ============================================================================
// 5. MACRO CACHE M30 DARI FIRESTORE (TERNORMALISASI & SYNC DENGAN FETCH-CANDLES)
// ============================================================================
let macroCacheState = {
    lastUpdatedFirestore: null,
    lastFetchedAt: 0,
    candlesBySymbol: {}
};

async function getMacroCache400(pairSymbol) {
    const cleanSym = (pairSymbol || "").toUpperCase();
    const now = Date.now();

    if (
        macroCacheState.candlesBySymbol[cleanSym] &&
        macroCacheState.candlesBySymbol[cleanSym].length > 0 &&
        now - macroCacheState.lastFetchedAt < 120000
    ) {
        return macroCacheState.candlesBySymbol[cleanSym].slice(-400);
    }

    try {
        if (db) {
            const docSnap = await db.collection('macro_candles').doc('latest_m30').get();
            if (docSnap.exists) {
                const data = docSnap.data();
                const rawList = data?.candles?.[cleanSym];

                if (Array.isArray(rawList) && rawList.length > 0) {
                    const normalized = rawList
                        .map(item => {
                            if (Array.isArray(item)) {
                                return [
                                    toEpochMs(item[0]),
                                    Number(item[1]),
                                    Number(item[2]),
                                    Number(item[3]),
                                    Number(item[4]),
                                    Number(item[5] || 0)
                                ];
                            }
                            return [
                                toEpochMs(item.time),
                                Number(item.open),
                                Number(item.high),
                                Number(item.low),
                                Number(item.close),
                                Number(item.volume || 0)
                            ];
                        })
                        .sort((a, b) => a[0] - b[0])
                        .slice(-400);

                    macroCacheState.candlesBySymbol[cleanSym] = normalized;
                    macroCacheState.lastUpdatedFirestore = data.lastUpdated || null;
                    macroCacheState.lastFetchedAt = now;

                    return normalized;
                }
            }
        }
    } catch (e) {
        console.log(`[Macro Cache Warning] Gagal memuat cache Firestore untuk ${cleanSym}:`, e.message);
    }
    return macroCacheState.candlesBySymbol[cleanSym] || [];
}

const delay = (ms) => new Promise(resolve => setTimeout(resolve, ms));

// ============================================================================
// 6. SISTEM RACING + SAFE RETRY
// ============================================================================
async function fetchCandlesWithRacing(pairSymbol, timeframeMinutes, maxRetries = 2) {
    const cleanSymbol = pairSymbol.toUpperCase();
    const intervalParam = timeframeMinutes === 15 ? '15min' : '5min';
    const resolutionParam = timeframeMinutes === 15 ? '15' : '5';

    const taskTwelve = async () => {
        const activeKey = runtimeConfig.twelveApiKey || process.env.TWELVE_DATA_API_KEY;
        if (!activeKey) throw new Error("Twelve Data key kosong");
        const formattedSym = formatSymbolForProvider(cleanSymbol, 'twelveData');
        const url = `${PROVIDERS.twelveData.baseUrl}/time_series?symbol=${encodeURIComponent(formattedSym)}&interval=${intervalParam}&outputsize=200&apikey=${activeKey}`;
        const res = await axios.get(url, { timeout: 6000 });
        const data = res.data;
        if (data && data.values && Array.isArray(data.values)) {
            const candles = data.values.reverse().map(item => [
                toEpochMs(item.datetime),
                parseFloat(item.open), parseFloat(item.high), parseFloat(item.low), parseFloat(item.close), parseFloat(item.volume || 100)
            ]);
            if (candles.length > 0) return { provider: 'TwelveData', candles };
        }
        throw new Error("Twelve Data format invalid");
    };

    const taskFinnhub = async () => {
        const apiKey = runtimeConfig.finnhubKey || process.env.FINNHUB_API_KEY;
        if (!apiKey) throw new Error("Finnhub key kosong");
        const isFx = cleanSymbol.length === 6 || cleanSymbol.includes('XAU');
        const finnhubSym = cleanSymbol.includes('XAU') ? 'XAU_USD' : cleanSymbol;
        const now = Math.floor(Date.now() / 1000);
        const fromTime = now - (5 * 24 * 60 * 60);
        const url = isFx
            ? `${PROVIDERS.finnhub.baseUrl}/forex/candle?symbol=OANDA:${finnhubSym}&resolution=${resolutionParam}&from=${fromTime}&to=${now}&token=${apiKey}`
            : `${PROVIDERS.finnhub.baseUrl}/stock/candle?symbol=${cleanSymbol}&resolution=${resolutionParam}&from=${fromTime}&to=${now}&token=${apiKey}`;
        const res = await axios.get(url, { timeout: 6000 });
        const data = res.data;
        if (data && data.s === 'ok' && Array.isArray(data.t)) {
            const candles = data.t.map((t, idx) => [
                t * 1000,
                parseFloat(data.o[idx]), parseFloat(data.h[idx]), parseFloat(data.l[idx]), parseFloat(data.c[idx]), parseFloat(data.v[idx] || 100)
            ]);
            if (candles.length > 0) return { provider: 'Finnhub', candles };
        }
        throw new Error("Finnhub format invalid");
    };

    const taskAlpha = async () => {
        const apiKey = runtimeConfig.alphaVantageKey || process.env.ALPHA_VANTAGE_API_KEY;
        if (!apiKey) throw new Error("Alpha Vantage key kosong");
        const isFx = cleanSymbol.length === 6 || cleanSymbol.includes('XAU');
        const base = cleanSymbol.slice(0, 3);
        const quote = cleanSymbol.slice(3);
        const finalBase = cleanSymbol.includes('XAU') ? 'XAU' : base;
        const finalQuote = cleanSymbol.includes('XAU') ? 'USD' : quote;
        const url = isFx
            ? `${PROVIDERS.alphaVantage.baseUrl}?function=FX_INTRADAY&from_symbol=${finalBase}&to_symbol=${finalQuote}&interval=${intervalParam}&outputsize=full&apikey=${apiKey}`
            : `${PROVIDERS.alphaVantage.baseUrl}?function=TIME_SERIES_INTRADAY&symbol=${cleanSymbol}&interval=${intervalParam}&outputsize=full&apikey=${apiKey}`;
        const res = await axios.get(url, { timeout: 7000 });
        const data = res.data;
        const timeSeriesKey = Object.keys(data).find(k => k.includes('Time Series'));
        if (timeSeriesKey && data[timeSeriesKey]) {
            const tsData = data[timeSeriesKey];
            const candles = Object.entries(tsData).map(([timestamp, vals]) => [
                toEpochMs(timestamp),
                parseFloat(vals['1. open']), parseFloat(vals['2. high']), parseFloat(vals['3. low']), parseFloat(vals['4. close']), parseFloat(vals['5. volume'] || 100)
            ]).sort((a, b) => a[0] - b[0]);
            if (candles.length > 0) return { provider: 'AlphaVantage', candles };
        }
        throw new Error("Alpha Vantage format invalid");
    };

    for (let attempt = 1; attempt <= maxRetries; attempt++) {
        try {
            const winner = await Promise.any([taskTwelve(), taskFinnhub(), taskAlpha()]);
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

// ============================================================================
// 7. MESIN INSTITUSIONAL & WSM-200 GOLD STRICT ENGINE
// ============================================================================
async function runInstitutionalEnginePipeline(pairSymbol, timeframe) {
    if (!BackendState.isRunning) {
        return null;
    }

    try {
        const [m15Candles, m5Candles] = await Promise.all([
            fetchCandlesWithRacing(pairSymbol, 15),
            fetchCandlesWithRacing(pairSymbol, 5)
        ]);

        const m30MacroCandles = await getMacroCache400(pairSymbol);

        if (m15Candles.length < 50 || m30MacroCandles.length < 50 || m5Candles.length < 10) {
            return { status: 'NO_SIGNAL', reason: 'Data multi-timeframe belum lengkap.' };
        }

        const signalResult = evaluateWSM200InstitutionalStrategy(m30MacroCandles, m15Candles, m5Candles, pairSymbol);

        if (signalResult && signalResult.status === 'TRIGGERED') {
            const currentCandleTime = m15Candles[m15Candles.length - 1][0];
            const currentPrice = m15Candles[m15Candles.length - 1][4];
            const stratContextKey = `${pairSymbol}_wsm200_sniper_m5`;
            const lastStratRecord = backendLastSignalRecord[stratContextKey];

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

function evaluateWSM200InstitutionalStrategy(candlesM30, candlesM15, candlesM5, pairSymbol) {
    const cleanSym = (pairSymbol || "").toUpperCase();
    const isGold = cleanSym.includes("XAU") || cleanSym.includes("GOLD");
    if (!isGold) return { status: 'NO_SIGNAL' };

    const currentPrice = candlesM5[candlesM5.length - 1][4];

    // 1. MAKRO M30: Menentukan Bias Arah (Discount Buy / Premium Sell)
    const m30Sample = candlesM30.slice(-400);
    const m30High = m30Sample.length > 0 ? Math.max(...m30Sample.map(c => c[2])) : currentPrice;
    const m30Low = m30Sample.length > 0 ? Math.min(...m30Sample.map(c => c[3])) : currentPrice;
    const m30Equilibrium = (m30High + m30Low) / 2;
    const macroBias = currentPrice < m30Equilibrium ? 'DISCOUNT_BUY' : 'PREMIUM_SELL';

    // 2. STRUKTUR M15: Penentuan S/R untuk Target TP
    const m15Sample = candlesM15.slice(-200);
    const m15Supports = [];
    const m15Resistances = [];

    for (let i = 2; i < m15Sample.length - 2; i++) {
        const h = m15Sample[i][2];
        const l = m15Sample[i][3];
        if (h > m15Sample[i - 1][2] && h > m15Sample[i - 2][2] && h > m15Sample[i + 1][2] && h > m15Sample[i + 2][2]) {
            m15Resistances.push(h);
        }
        if (l < m15Sample[i - 1][3] && l < m15Sample[i - 2][3] && l < m15Sample[i + 1][3] && l < m15Sample[i + 2][3]) {
            m15Supports.push(l);
        }
    }

    // 3. STRUKTUR M5: Penentuan S/R Mikro untuk Basis Stop Loss (SL)
    const m5Sample = candlesM5.slice(-200);
    const m5Supports = [];
    const m5Resistances = [];

    for (let i = 2; i < m5Sample.length - 2; i++) {
        const h = m5Sample[i][2];
        const l = m5Sample[i][3];
        if (h > m5Sample[i - 1][2] && h > m5Sample[i - 2][2] && h > m5Sample[i + 1][2] && h > m5Sample[i + 2][2]) {
            m5Resistances.push(h);
        }
        if (l < m5Sample[i - 1][3] && l < m5Sample[i - 2][3] && l < m5Sample[i + 1][3] && l < m5Sample[i + 2][3]) {
            m5Supports.push(l);
        }
    }

    let actionType = null;
    let targetSupport = null;
    let targetResistance = null;
    const zoneThreshold = 4.0;

    // 4. EKSEKUSI M5: Konfirmasi Titik Entry
    if (macroBias === 'DISCOUNT_BUY') {
        const validSupports = m15Supports.filter(s => s < currentPrice);
        if (validSupports.length > 0) {
            targetSupport = Math.max(...validSupports);
            const m5RecentLows = candlesM5.length >= 6 ? Math.min(...candlesM5.slice(-6).map(c => c[3])) : currentPrice;
            if (Math.abs(m5RecentLows - targetSupport) <= zoneThreshold || (currentPrice >= targetSupport && currentPrice <= targetSupport + (zoneThreshold * 1.5))) {
                actionType = 'BUY_LIMIT';
            }
        }
    } else {
        const validResistances = m15Resistances.filter(r => r > currentPrice);
        if (validResistances.length > 0) {
            targetResistance = Math.min(...validResistances);
            const m5RecentHighs = candlesM5.length >= 6 ? Math.max(...candlesM5.slice(-6).map(c => c[2])) : currentPrice;
            if (Math.abs(m5RecentHighs - targetResistance) <= zoneThreshold || (currentPrice <= targetResistance && currentPrice >= targetResistance - (zoneThreshold * 1.5))) {
                actionType = 'SELL_LIMIT';
            }
        }
    }

    if (!actionType) {
        return { status: 'NO_SIGNAL' };
    }

    const entryPrice = currentPrice;

    // 5. STOP LOSS M5 DINAMIS + BUFFER ATR
    const trList = [];
    for (let i = 1; i < candlesM5.length; i++) {
        const high = candlesM5[i][2], low = candlesM5[i][3], prevClose = candlesM5[i - 1][4];
        trList.push(Math.max(high - low, Math.abs(high - prevClose), Math.abs(low - prevClose)));
    }

    let effectiveLookback = 80;
    for (let p = 80; p <= 100; p += 5) {
        if (trList.length >= p) {
            effectiveLookback = p;
        }
    }

    const baseAtr = trList.length >= effectiveLookback
        ? (trList.slice(-effectiveLookback).reduce((a, b) => a + b, 0) / effectiveLookback)
        : (currentPrice * 0.001);

    const clampedAtr = Math.max(7.5, Math.min(20, baseAtr * 0.75));
    const goldStructuralBuffer = Math.max(1.5, clampedAtr);

    let sl = 0;
    let rawTargets = [];

    if (actionType === 'BUY_LIMIT') {
        const validM5Supports = m5Supports.filter(s => s < entryPrice);
        const baseM5Support = validM5Supports.length > 0 ? Math.max(...validM5Supports) : (entryPrice - 2.0);
        sl = Number((baseM5Support - goldStructuralBuffer).toFixed(2));

        rawTargets = m15Resistances.filter(r => r > entryPrice).sort((a, b) => a - b);
    } else {
        const validM5Resistances = m5Resistances.filter(r => r > entryPrice);
        const baseM5Resistance = validM5Resistances.length > 0 ? Math.min(...validM5Resistances) : (entryPrice + 2.0);
        sl = Number((baseM5Resistance + goldStructuralBuffer).toFixed(2));

        rawTargets = m15Supports.filter(s => s < entryPrice).sort((a, b) => b - a);
    }

    // 6. VALIDASI STRICT: TARGET BERSIH MINIMAL $2.00 BERDASARKAN SNR M15 TANPA FALLBACK
    const brokerSpread = 0.36;
    const brokerCommission = 0.07;
    const safetyBuffer = 0.25;
    const totalCostDeduction = brokerSpread + brokerCommission + safetyBuffer;
    const targetNetMinimumUsd = 2.0;

    const validTargets = [];
    for (const targetPrice of rawTargets) {
        const rawDistanceUsd = Math.abs(targetPrice - entryPrice);
        const netDistanceUsd = rawDistanceUsd - totalCostDeduction;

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

    const tp1 = validTargets[0] || null;
    const tp2 = validTargets.length > 1 ? validTargets[1] : null;
    const tp3 = validTargets.length > 2 ? validTargets[2] : null;
    const tpCount = validTargets.length;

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

// ============================================================================
// 8. REST API ENDPOINTS (TERMASUK GET /api/tier/config & POST /api/developer/config)
// ============================================================================
app.get('/api/health', (req, res) => {
    const windowCheck = isActiveMarketWindowWib();
    return res.json({
        status: 'online',
        isRunning: BackendState.isRunning,
        whitelist: MASTER_WHITELIST,
        wibNow: windowCheck.wib.labelWib,
        isWithinActiveM30Schedule: windowCheck.allowed,
        timestamp: Date.now()
    });
});

app.get('/api/macro/latest', async (req, res) => {
    try {
        if (!db) return res.status(500).json({ success: false, message: 'Firestore belum diinisialisasi.' });
        const docSnap = await db.collection('macro_candles').doc('latest_m30').get();
        if (!docSnap.exists) return res.status(404).json({ success: false, message: 'Data M30 belum tersedia.' });
        return res.json(docSnap.data());
    } catch (error) {
        return res.status(500).json({ success: false, error: error.message });
    }
});

app.get('/api/tier/config', (req, res) => {
    syncDailyTrackerDate();

    const requestedTier = req.query.tier ? normalizeTierKey(req.query.tier) : null;
    const standardLimit = getTierDailySignalLimit('standard');
    const premiumLimit = getTierDailySignalLimit('premium');

    const payload = {
        success: true,
        dateWib: dailySignalTracker.dateWib,
        activeTier: runtimeConfig.tier || 'free',
        selectedVipStrategy: runtimeConfig.selectedVipStrategy || '',
        tierLimits: {
            standardSignalLimit: runtimeConfig.tierLimits.standardSignalLimit ?? '',
            standardScanLimit: runtimeConfig.tierLimits.standardScanLimit ?? '',
            premiumSignalLimit: runtimeConfig.tierLimits.premiumSignalLimit ?? '',
            premiumScanLimit: runtimeConfig.tierLimits.premiumScanLimit ?? ''
        },
        dailyUsage: {
            standard: {
                sentToday: dailySignalTracker.counts.standard,
                dailyLimit: standardLimit,
                remainingToday: standardLimit === null ? null : Math.max(0, standardLimit - dailySignalTracker.counts.standard)
            },
            premium: {
                sentToday: dailySignalTracker.counts.premium,
                dailyLimit: premiumLimit,
                remainingToday: premiumLimit === null ? null : Math.max(0, premiumLimit - dailySignalTracker.counts.premium)
            }
        }
    };

    if (requestedTier) {
        const limitForTier = getTierDailySignalLimit(requestedTier);
        const sentForTier = dailySignalTracker.counts[requestedTier] || 0;
        payload.clientTierInfo = {
            tierKey: requestedTier,
            tierTarget: requestedTier === 'developer' ? 'DEVELOPER_FULL_ACCESS' : requestedTier.toUpperCase(),
            sentToday: sentForTier,
            dailyLimit: limitForTier,
            remainingToday: limitForTier === null ? null : Math.max(0, limitForTier - sentForTier)
        };
    }

    return res.json(payload);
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

        if (password !== undefined) {
            const devPassword = process.env.DEV_PASSWORD;
            if (!devPassword || String(password).trim() !== devPassword) {
                return res.status(401).json({ success: false, message: 'Sandi pengembang tidak valid.' });
            }
        }

        const firestoreUpdate = { updatedAt: new Date().toISOString() };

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

        syncDailyTrackerDate();

        return res.json({
            success: true,
            activeTier: runtimeConfig.tier,
            selectedVipStrategy: runtimeConfig.selectedVipStrategy,
            tierLimits: runtimeConfig.tierLimits,
            dailyUsage: dailySignalTracker.counts
        });
    } catch (error) {
        return res.status(500).json({ success: false, error: error.message });
    }
});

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
            const apiKey = runtimeConfig.finnhubKey || process.env.FINNHUB_API_KEY || "c8888888888888888888";
            const isFx = isForex === 'true';
            const targetUrl = isFx
                ? `${PROVIDERS.finnhub.baseUrl}/forex/candle?symbol=OANDA:${finnhubSymbol || cleanSymbol}&resolution=${resolution || '15'}&from=${from}&to=${to}&token=${apiKey}`
                : `${PROVIDERS.finnhub.baseUrl}/stock/candle?symbol=${cleanSymbol}&resolution=${resolution || '15'}&from=${from}&to=${to}&token=${apiKey}`;
            const response = await axios.get(targetUrl);
            return res.json(response.data);
        } else if (provider === 'alphavantage') {
            const apiKey = runtimeConfig.alphaVantageKey || process.env.ALPHA_VANTAGE_API_KEY || "demo";
            const isFx = isForex === 'true';
            const daily = isDaily === 'true';
            const targetUrl = isFx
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
            const activeKey = runtimeConfig.alphaVantageKey || process.env.ALPHA_VANTAGE_API_KEY || "demo";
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

// ============================================================================
// 9. TIER PIPELINE & WEBSOCKET BROADCAST
// ============================================================================
function routeSignalThroughTierPipeline(signalData, clientTier, consumeQuota = false) {
    syncDailyTrackerDate();

    const tierKey = normalizeTierKey(clientTier);
    const tierTarget = tierKey === 'developer'
        ? 'DEVELOPER_FULL_ACCESS'
        : tierKey.toUpperCase();

    const dailyLimit = getTierDailySignalLimit(tierKey);
    const currentCount = dailySignalTracker.counts[tierKey] || 0;

    if (dailyLimit !== null && currentCount >= dailyLimit) {
        return {
            ...signalData,
            tierTarget,
            allowed: false,
            blockedReason: `Kuota sinyal harian untuk tier ${tierTarget} sudah tercapai (${currentCount}/${dailyLimit}).`
        };
    }

    if (consumeQuota) {
        dailySignalTracker.counts[tierKey] = currentCount + 1;
    }

    const updatedCount = dailySignalTracker.counts[tierKey];

    return {
        ...signalData,
        tierTarget,
        allowed: true,
        quotaInfo: {
            dateWib: dailySignalTracker.dateWib,
            sentToday: updatedCount,
            dailyLimit,
            remainingToday: dailyLimit === null ? null : Math.max(0, dailyLimit - updatedCount)
        }
    };
}

function broadcastSignalToClients(signalResult) {
    if (!signalResult || signalResult.status !== 'TRIGGERED') return;

    const clientsByTier = new Map();
    wss.clients.forEach((client) => {
        if (client && client.readyState === WebSocket.OPEN) {
            const tierKey = normalizeTierKey(client.tier);
            if (!clientsByTier.has(tierKey)) {
                clientsByTier.set(tierKey, []);
            }
            clientsByTier.get(tierKey).push(client);
        }
    });

    for (const [tierKey, tierClients] of clientsByTier.entries()) {
        const routedSignal = routeSignalThroughTierPipeline(signalResult, tierKey, true);

        if (routedSignal && routedSignal.allowed) {
            const payload = JSON.stringify({
                type: 'DECENTRALIZED_SIGNAL_BROADCAST',
                signal: routedSignal
            });

            tierClients.forEach((client) => {
                try {
                    client.send(payload);
                } catch (err) {
                    console.error('[WebSocket Broadcast Error]:', err.message);
                }
            });
        } else {
            const statusPayload = JSON.stringify({
                type: 'SYSTEM_STATUS',
                message: routedSignal?.blockedReason || 'Batas sinyal harian tercapai.'
            });

            tierClients.forEach((client) => {
                try {
                    client.send(statusPayload);
                } catch (err) {
                    console.error('[WebSocket Status Error]:', err.message);
                }
            });
        }
    }
}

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
            } else if (msgType === 'SYNC_TIER') {
                if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({
                        type: 'SYSTEM_STATUS',
                        tier: ws.tier,
                        message: `Tier soket disinkronkan ke ${ws.tier.toUpperCase()}`
                    }));
                }
            } else if (msgType === 'FORCE_TRIGGER_SCAN') {
                // Trigger manual tetap bisa dijalankan kapan saja sesuai permintaan user/pengembang
                BackendState.isRunning = true;
                const signal = await runInstitutionalEnginePipeline("XAUUSD", "15");
                if (signal && signal.status === 'TRIGGERED') {
                    const routedSignal = routeSignalThroughTierPipeline(signal, ws.tier, true);
                    if (routedSignal && routedSignal.allowed && ws.readyState === WebSocket.OPEN) {
                        ws.send(JSON.stringify({ type: 'DECENTRALIZED_SIGNAL_BROADCAST', signal: routedSignal }));
                    } else if (ws.readyState === WebSocket.OPEN) {
                        ws.send(JSON.stringify({
                            type: 'SYSTEM_STATUS',
                            message: routedSignal?.blockedReason || 'Sinyal dibatasi kuota harian tier.'
                        }));
                    }
                } else if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({
                        type: 'SYSTEM_STATUS',
                        message: (signal && signal.reason) || 'Scan selesai: belum ada sinyal TRIGGERED.'
                    }));
                }
            } else if (msgType === 'EMERGENCY_STOP') {
                BackendState.isRunning = false;
                if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({ type: 'SYSTEM_STATUS', message: 'Emergency Stop aktif.' }));
                }
            } else {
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

// ============================================================================
// 10. AUTONOMOUS SCHEDULER (INTERVAL 30 MENIT: MENIT :05 & :35, 05:30 - 23:00 WIB)
// ============================================================================
let lastAutonomousSlotKey = null;

async function runAutonomousCycle() {
    if (!BackendState.isRunning) return;

    const windowCheck = isActiveMarketWindowWib();
    if (!windowCheck.allowed) {
        return;
    }

    const { weekday, hour, minute, labelWib } = windowCheck.wib;

    // Interval otonom 30 menit: menit ke-05 dan ke-35 (jeda 2 menit setelah fetch-candles di :03 & :33)
    if (minute !== 5 && minute !== 35) {
        return;
    }

    const slotKey = `${weekday}-${hour}:${minute}`;
    if (lastAutonomousSlotKey === slotKey) {
        return;
    }
    lastAutonomousSlotKey = slotKey;

    try {
        const inNewsBlackout = await isHighImpactNewsBlackout();
        if (inNewsBlackout) {
            console.log(`[Autonomous M30 Slot ${labelWib}] Sinyal ditahan karena berita High-Impact USD.`);
            return;
        }

        console.log(`[Autonomous M30 Slot ${labelWib}] Menjalankan analisis & pembuatan sinyal XAUUSD...`);
        const signalResult = await runInstitutionalEnginePipeline("XAUUSD", "15");

        if (signalResult && signalResult.status === 'TRIGGERED') {
            broadcastSignalToClients(signalResult);
        }
    } catch (error) {
        console.error('[Autonomous Worker Error]:', error.message);
    }
}

setInterval(runAutonomousCycle, 15000);

// ============================================================================
// 11. PENANGANAN ERROR GLOBAL & SERVER LISTEN
// ============================================================================
process.on('unhandledRejection', (reason) => {
    console.error('Unhandled Rejection terdeteksi:', reason);
});

process.on('uncaughtException', (error) => {
    console.error('Uncaught Exception terdeteksi:', error);
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`HybriOX Autonomous Server (autoServer.js) aktif pada port ${PORT}`);
});
