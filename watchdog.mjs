// External watchdog. Runs OUTSIDE the app (cron / scheduler / loop) and alerts via Telegram.
// Alerts: DOWN, RECOVERED, SLOW, SLOW-OVER (back to normal). One alert per state change, never repeated per check.
// Env: WATCH_URL, WATCH_STATE_FILE, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, TELEGRAM_API_BASE (tests),
//  WATCH_TIMEOUT_MS (default 45000: Render Free cold start is 30-40 s), WATCH_FAILS_BEFORE_DOWN (default 2),
//  WATCH_SLOW_MS (default 3000), WATCH_SLOWS_BEFORE_ALERT (default 3), WATCH_REMIND_MIN (default 60: repeat DOWN/SLOW at most once per hour),
//  WATCH_HEARTBEAT_UTC_HOUR (send one 'monitor alive' message per day on the first check in that UTC hour; the dead-man signal),
//  WATCH_LOOP_SECONDS (run continuously every N seconds), WATCH_MAX_MINUTES (stop the loop after N minutes), WATCH_LOG_FILE.
import { readFileSync, writeFileSync, appendFileSync } from 'node:fs';
const E = process.env, num = (k, d) => (E[k] !== undefined && E[k] !== '' ? Number(E[k]) : d);
const url = E.WATCH_URL ?? 'http://127.0.0.1:3000/health/db';
const stateFile = E.WATCH_STATE_FILE ?? '/tmp/rmq-watchdog-state.json';
const api = (E.TELEGRAM_API_BASE ?? 'https://api.telegram.org').replace(/\/$/, '');
const T = { timeout: num('WATCH_TIMEOUT_MS', 45000), failsDown: num('WATCH_FAILS_BEFORE_DOWN', 2), slowMs: num('WATCH_SLOW_MS', 3000),
  slowsAlert: num('WATCH_SLOWS_BEFORE_ALERT', 3), remindMs: num('WATCH_REMIND_MIN', 60) * 60000 };
const prefix = E.WATCH_ALERT_PREFIX ?? '';
const log = (m) => { const l = `${new Date().toISOString()} ${m}`; console.log(l); if (E.WATCH_LOG_FILE) try { appendFileSync(E.WATCH_LOG_FILE, l + '\n'); } catch {} };
const send = async (text) => {
  if (!E.TELEGRAM_BOT_TOKEN || !E.TELEGRAM_CHAT_ID) return;
  try { const r = await fetch(`${api}/bot${E.TELEGRAM_BOT_TOKEN}/sendMessage`, { method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ chat_id: E.TELEGRAM_CHAT_ID, text: prefix + text, disable_web_page_preview: true }), signal: AbortSignal.timeout(10000) }); log(`alert sent http=${r.status}: ${text.split(':')[0]}`); }
  catch (e) { log(`alert send failed: ${e.message}`); }
};
const load = () => { try { const s = JSON.parse(readFileSync(stateFile, 'utf8')); if (s && typeof s === 'object') return s; } catch {
  try { return { state: readFileSync(stateFile, 'utf8').trim() === 'down' ? 'down' : 'up' }; } catch {} } return {}; };
async function once() {
  log(`config url=${url} timeoutMs=${T.timeout} failsDown=${T.failsDown} slowMs=${T.slowMs} slowsAlert=${T.slowsAlert} remindMin=${T.remindMs / 60000} heartbeatUtcHour=${E.WATCH_HEARTBEAT_UTC_HOUR ?? 'off'} alertPrefix=${prefix ? 'set' : 'none'}`);
  const s = { state: 'up', fails: 0, slows: 0, lastDownAlert: 0, lastSlowAlert: 0, ...load() };
  const t0 = Date.now(); let ok = false, status = 0, err = '';
  try { const r = await fetch(url, { signal: AbortSignal.timeout(T.timeout) }); status = r.status; ok = r.ok; await r.arrayBuffer(); } catch (e) { err = e.name === 'TimeoutError' ? 'timeout' : e.message; }
  const ms = Date.now() - t0, now = Date.now();
  if (!ok) {
    s.fails++; s.slows = 0;
    if (s.fails >= T.failsDown && (s.state !== 'down' || now - s.lastDownAlert >= T.remindMs)) {
      const again = s.state === 'down';
      s.state = 'down'; s.lastDownAlert = now;
      await send(`RMQ ${again ? 'STILL DOWN' : 'DOWN'}: ${url} ${err || 'HTTP ' + status} after ${ms} ms (${s.fails} failed checks in a row).`);
    }
  } else {
    const wasDown = s.state === 'down', wasSlow = s.state === 'slow'; s.fails = 0;
    if (wasDown) { s.state = 'up'; s.slows = 0; await send(`RMQ RECOVERED: ${url} is healthy again (${ms} ms).`); }
    else if (ms > T.slowMs) {
      s.slows++;
      if (s.slows >= T.slowsAlert && (!wasSlow || now - s.lastSlowAlert >= T.remindMs)) { s.state = 'slow'; s.lastSlowAlert = now;
        await send(`RMQ SLOW: ${url} answered in ${ms} ms (limit ${T.slowMs} ms, ${s.slows} slow checks in a row).`); }
    } else { s.slows = 0; if (wasSlow) { s.state = 'up'; await send(`RMQ SLOW OVER: ${url} is fast again (${ms} ms).`); } }
  }
  const hb = E.WATCH_HEARTBEAT_UTC_HOUR, day = new Date().toISOString().slice(0, 10);
  if (hb !== undefined && hb !== '' && new Date().getUTCHours() === Number(hb) && s.lastHeartbeatDay !== day) {
    s.lastHeartbeatDay = day; await send(`RMQ MONITOR ALIVE: daily check-in. ${url} state=${s.state}, last answer ${ms} ms.`); }
  writeFileSync(stateFile, JSON.stringify(s));
  const word = !ok ? (s.state === 'down' ? 'down' : 'fail') : s.state === 'slow' ? 'slow' : 'up';
  log(`check ${word} ms=${ms} http=${status || '-'} state=${s.state} fails=${s.fails} slows=${s.slows}`);
  return word;
}
if (E.WATCH_LOOP_SECONDS) {
  const end = E.WATCH_MAX_MINUTES ? Date.now() + Number(E.WATCH_MAX_MINUTES) * 60000 : Infinity;
  while (Date.now() < end) { await once(); await new Promise(r => setTimeout(r, Number(E.WATCH_LOOP_SECONDS) * 1000)); }
} else { const w = await once(); console.log(w); }
