/**
 * HybriOx-AI - Professional Data Ingestion Pipeline
 * Script: fetch-candles.js
 * Description: Dedicated XAUUSD M30 fetcher with WIB trading-window guard (05:30 - 23:00 WIB),
 *              full 400-candle bootstrap on first run, and rolling +1 append / trim to 400.
 */

import admin from 'firebase-admin';

// 1. Inisialisasi Firebase Admin menggunakan secret environment
if (!process.env.FIREBASE_SERVICE_ACCOUNT) {
  console.error('❌ Error: FIREBASE_SERVICE_ACCOUNT environment variable is missing.');
  process.exit(1);
}

const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT);

if (!admin.apps.length) {
  admin.initializeApp({
    credential: admin.credential.cert(serviceAccount)
  });
}

const db = admin.firestore();

// 2. Konfigurasi Utama (Eksklusif XAUUSD M30)
const SYMBOL = 'XAUUSD';
const TARGET_CANDLE_COUNT = 400;
const ROLLING_FETCH_COUNT = 5; // Ambil beberapa candle terakhir saat sudah ada 400 data
const TIMEFRAME = '30min';

// Jendela waktu aktif dalam WIB (05:30 WIB s.d. 23:00 WIB, Senin - Jumat)
const START_MINUTES_WIB = 5 * 60 + 30; // 330 menit (05:30)
const END_MINUTES_WIB = 23 * 60;        // 1380 menit (23:00)

const PROVIDERS = [
  { name: 'Twelve Data', keyEnv: 'TWELVE_DATA_API_KEY', fetcher: fetchFromTwelveData },
  { name: 'Alpha Vantage', keyEnv: 'ALPHA_VANTAGE_API_KEY', fetcher: fetchFromAlphaVantage },
  { name: 'Finnhub', keyEnv: 'FINNHUB_API_KEY', fetcher: fetchFromFinnhub }
];

/**
 * Mengambil informasi hari & menit saat ini di zona waktu WIB (Asia/Jakarta)
 */
function getWibTimeInfo(date = new Date()) {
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
  const totalMinutes = hour * 60 + minute;

  return {
    dayIndex,
    weekday,
    hour,
    minute,
    totalMinutes,
    formattedWib: `${weekday} ${String(hour).padStart(2, '0')}:${String(minute).padStart(2, '0')} WIB`
  };
}

/**
 * Mengecek apakah waktu saat ini berada dalam rentang Senin-Jumat, 05:30 - 23:00 WIB
 */
function isWithinActiveWibWindow() {
  const wib = getWibTimeInfo();
  const isWeekday = wib.dayIndex >= 1 && wib.dayIndex <= 5;
  const isWithinHours = wib.totalMinutes >= START_MINUTES_WIB && wib.totalMinutes <= END_MINUTES_WIB;

  return {
    allowed: isWeekday && isWithinHours,
    info: wib
  };
}

/**
 * Menyeragamkan timestamp ke format standar 'YYYY-MM-DD HH:mm:ss'
 */
function normalizeTimestamp(rawTime) {
  if (typeof rawTime === 'number') {
    return new Date(rawTime * 1000).toISOString().replace('T', ' ').slice(0, 19);
  }

  const str = String(rawTime).trim();
  if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(str)) {
    return str;
  }

  const parsed = new Date(str.includes('T') ? str : str.replace(' ', 'T') + 'Z');
  if (!Number.isNaN(parsed.getTime())) {
    return parsed.toISOString().replace('T', ' ').slice(0, 19);
  }

  return str;
}

/**
 * Format objek candle yang seragam di semua provider
 */
function formatCandle(time, open, high, low, close, volume = 0) {
  return {
    time: normalizeTimestamp(time),
    open: Number(open),
    high: Number(high),
    low: Number(low),
    close: Number(close),
    volume: Number(volume || 0)
  };
}

/**
 * Provider 1: Twelve Data (XAU/USD)
 */
async function fetchFromTwelveData(apiKey, limit) {
  const url = `https://api.twelvedata.com/time_series?symbol=XAU/USD&interval=${TIMEFRAME}&outputsize=${limit}&apikey=${apiKey}`;
  const response = await fetch(url);
  const data = await response.json();

  if (data.status === 'error' || !Array.isArray(data.values)) {
    throw new Error(data.message || 'Twelve Data limit or error');
  }

  return data.values
    .map(item => formatCandle(item.datetime, item.open, item.high, item.low, item.close, item.volume))
    .reverse();
}

/**
 * Provider 2: Alpha Vantage (XAU -> USD)
 */
async function fetchFromAlphaVantage(apiKey, limit) {
  const url = `https://www.alphavantage.co/query?function=FX_INTRADAY&from_symbol=XAU&to_symbol=USD&interval=${TIMEFRAME}&outputsize=full&apikey=${apiKey}`;
  const response = await fetch(url);
  const data = await response.json();

  const timeSeriesKey = Object.keys(data).find(k => k.includes('Time Series') || k.includes('FX Intraday'));
  if (!timeSeriesKey || !data[timeSeriesKey]) {
    throw new Error(data['Note'] || data['Error Message'] || 'Alpha Vantage limit or invalid response');
  }

  return Object.entries(data[timeSeriesKey])
    .slice(0, limit)
    .map(([time, values]) =>
      formatCandle(time, values['1. open'], values['2. high'], values['3. low'], values['4. close'], values['5. volume'])
    )
    .reverse();
}

/**
 * Provider 3: Finnhub (OANDA:XAU_USD)
 */
async function fetchFromFinnhub(apiKey, limit) {
  const now = Math.floor(Date.now() / 1000);
  // Buffer 1.6x untuk mengompensasi libur akhir pekan agar jumlah candle mencukupi
  const lookbackSeconds = Math.ceil(limit * 30 * 60 * 1.6);
  const from = now - lookbackSeconds;
  const url = `https://finnhub.io/api/v1/forex/candle?symbol=OANDA:XAU_USD&resolution=30&from=${from}&to=${now}&token=${apiKey}`;

  const response = await fetch(url);
  const data = await response.json();

  if (data.s !== 'ok' || !Array.isArray(data.t)) {
    throw new Error('Finnhub data error or rate limit');
  }

  return data.t
    .map((timestamp, idx) =>
      formatCandle(timestamp, data.o[idx], data.h[idx], data.l[idx], data.c[idx], data.v ? data.v[idx] : 0)
    )
    .slice(-limit);
}

/**
 * Router Eksekusi Estafet XAUUSD
 */
async function fetchXAUUSDCandles(limit) {
  for (const provider of PROVIDERS) {
    const apiKey = process.env[provider.keyEnv];
    if (!apiKey) {
      console.warn(`⚠️ API Key ${provider.name} (${provider.keyEnv}) tidak ditemukan. Lewati.`);
      continue;
    }

    try {
      console.log(`🔄 Mengambil ${limit} candle ${SYMBOL} via ${provider.name}...`);
      const candles = await provider.fetcher(apiKey, limit);

      if (candles && candles.length > 0) {
        console.log(`✅ Sukses mengambil ${candles.length} candle ${SYMBOL} dari ${provider.name}`);
        return {
          provider: provider.name,
          candles
        };
      }
    } catch (error) {
      console.warn(`⚠️ Gagal pada ${provider.name}: ${error.message}. Lanjut ke provider berikutnya...`);
    }
  }

  throw new Error(`❌ Semua provider gagal mengambil data untuk ${SYMBOL}`);
}

/**
 * Menggabungkan candle baru ke data yang sudah ada dan menjaga jumlah maksimal 400 candle
 */
function mergeAndTrimCandles(existingCandles, fetchedCandles) {
  const safeExisting = Array.isArray(existingCandles) ? existingCandles : [];

  // Mode awal / bootstrap: jika data lama kosong atau belum mencapai 400 candle
  if (safeExisting.length < TARGET_CANDLE_COUNT) {
    const combinedMap = new Map();
    for (const c of [...safeExisting, ...fetchedCandles]) {
      combinedMap.set(c.time, c);
    }
    return Array.from(combinedMap.values())
      .sort((a, b) => a.time.localeCompare(b.time))
      .slice(-TARGET_CANDLE_COUNT);
  }

  // Mode berjalan (rolling): hanya tambahkan candle yang waktunya lebih baru dari candle terakhir
  const lastExistingTime = safeExisting[safeExisting.length - 1].time;
  const newerCandles = fetchedCandles
    .filter(c => c.time > lastExistingTime)
    .sort((a, b) => a.time.localeCompare(b.time));

  if (newerCandles.length === 0) {
    return safeExisting.slice(-TARGET_CANDLE_COUNT);
  }

  // Append candle baru di belakang, lalu buang candle paling awal di depan agar tetap 400 baris
  return [...safeExisting, ...newerCandles].slice(-TARGET_CANDLE_COUNT);
}

/**
 * Eksekusi Utama Pipeline
 */
async function main() {
  const windowCheck = isWithinActiveWibWindow();
  if (!windowCheck.allowed) {
    console.log(`⏸️ Di luar jadwal aktif (Senin-Jumat, 05:30 - 23:00 WIB). Waktu sekarang: ${windowCheck.info.formattedWib}. Melewati pemanggilan API.`);
    return;
  }

  console.log(`🚀 Memulai siklus pengambilan data ${SYMBOL} M30 (${windowCheck.info.formattedWib})...`);
  const docRef = db.collection('macro_candles').doc('latest_m30');
  const existingDoc = await docRef.get();
  const existingCandles = existingDoc.exists && Array.isArray(existingDoc.data()?.candles?.[SYMBOL])
    ? existingDoc.data().candles[SYMBOL]
    : [];

  const isBootstrapNeeded = existingCandles.length < TARGET_CANDLE_COUNT;
  const fetchLimit = isBootstrapNeeded ? TARGET_CANDLE_COUNT : ROLLING_FETCH_COUNT;

  console.log(
    isBootstrapNeeded
      ? `📦 Mode Bootstrap: data saat ini ${existingCandles.length}/${TARGET_CANDLE_COUNT} candle. Mengambil ${fetchLimit} candle.`
      : `🔁 Mode Rolling: data sudah ${existingCandles.length} candle. Mengambil ${fetchLimit} candle terbaru untuk update +1 & trim.`
  );

  try {
    const result = await fetchXAUUSDCandles(fetchLimit);
    const finalCandles = mergeAndTrimCandles(existingCandles, result.candles);
    const addedCount = Math.max(0, finalCandles.length - existingCandles.length + (existingCandles.length === TARGET_CANDLE_COUNT && result.candles.some(c => c.time > existingCandles[existingCandles.length - 1].time) ? 1 : 0));

    await docRef.set({
      lastUpdated: new Date().toISOString(),
      lastUpdatedWib: windowCheck.info.formattedWib,
      status: 'success',
      providersUsed: { [SYMBOL]: result.provider },
      candles: { [SYMBOL]: finalCandles }
    }, { merge: true });

    console.log(`✨ Selesai! Total candle ${SYMBOL} tersimpan: ${finalCandles.length} (penambahan/update baru: ${addedCount}) via ${result.provider}.`);
  } catch (err) {
    console.error(err.message);
    await docRef.set({
      lastUpdated: new Date().toISOString(),
      lastUpdatedWib: windowCheck.info.formattedWib,
      status: 'failed_kept_existing',
      providersUsed: { [SYMBOL]: 'FAILED_KEPT_EXISTING' },
      candles: { [SYMBOL]: existingCandles.slice(-TARGET_CANDLE_COUNT) }
    }, { merge: true });

    console.warn(`🛡️ Mempertahankan ${existingCandles.length} candle ${SYMBOL} lama di Firestore.`);
  }
}

main().catch(error => {
  console.error('❌ Fatal Error pada skrip utama:', error);
  process.exit(1);
});
