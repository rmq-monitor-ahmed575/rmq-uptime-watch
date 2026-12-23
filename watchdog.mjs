// External watchdog. Runs OUTSIDE the app (cron / scheduler / loop) and alerts via Telegram.
// Alerts on STATE CHANGE only: DOWN (once), RECOVERED (once), SLOW (once), SLOW OVER (once).
// No repeated "still down" reminders. One optional daily summary (WATCH_HEARTBEAT_UTC_HOUR).
// Env: WATCH_URL, WATCH_STATE_FILE, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, TELEGRAM_API_BASE (tests),
//  WATCH_TIMEOUT_MS (default 45000: Render Free cold start is 30-40 s), WATCH_FAILS_BEFORE_DOWN (default 2),
//  WATCH_SLOW_MS (default 3000), WATCH_SLOWS_BEFORE_ALERT (default 3),
//  WATCH_ALERT_DOWN (default 1: set 0 to stay silent on DOWN, e.g. for a backup checker),
//  WATCH_ALERT_RECOVERY (default 1), WATCH_LABEL (short tag used in the daily summary),
//  WATCH_HEARTBEAT_UTC_HOUR (send one daily summary on the first check in that UTC hour; the dead-man signal),
//  WATCH_RETRY_ONLY (1 = only retry a pending undelivered alert, do not run a health check),
//  WATCH_LOOP_SECONDS (run continuously every N seconds), WATCH_MAX_MINUTES (stop the loop after N minutes), WATCH_LOG_FILE.
import { readFileSync, writeFileSync, appendFileSync } from 'node:fs';
const E = process.env, num = (k, d) => (E[k] !== undefined && E[k] !== '' ? Number(E[k]) : d);
const url = E.WATCH_URL ?? 'http://127.0.0.1:3000/health/db';
const stateFile = E.WATCH_STATE_FILE ?? '/tmp/rmq-watchdog-state.json';
const api = (E.TELEGRAM_API_BASE ?? 'https://api.telegram.org').replace(/\/$/, '');
const T = { timeout: num('WATCH_TIMEOUT_MS', 45000), failsDown: num('WATCH_FAILS_BEFORE_DOWN', 2), slowMs: num('WATCH_SLOW_MS', 3000),
  slowsAlert: num('WATCH_SLOWS_BEFORE_ALERT', 3) };
const prefix = E.WATCH_ALERT_PREFIX ?? '';
const label = E.WATCH_LABEL ?? '';
const alertDown = num('WATCH_ALERT_DOWN', 1) !== 0;
const alertRecovery = num('WATCH_ALERT_RECOVERY', 1) !== 0;
const retryOnly = num('WATCH_RETRY_ONLY', 0) !== 0;
const log = (m) => { const l = `${new Date().toISOString()} ${m}`; console.log(l); if (E.WATCH_LOG_FILE) try { appendFileSync(E.WATCH_LOG_FILE, l + '\n'); } catch {} };
const send = async (text) => {
  if (!E.TELEGRAM_BOT_TOKEN || !E.TELEGRAM_CHAT_ID) return true;
  try { const r = await fetch(`${api}/bot${E.TELEGRAM_BOT_TOKEN}/sendMessage`, { method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ chat_id: E.TELEGRAM_CHAT_ID, text: prefix + text, disable_web_page_preview: true }), signal: AbortSignal.timeout(10000) }); log(`alert sent http=${r.status}: ${text.split(':')[0]}`); return r.ok; }
  catch (e) { log(`alert send failed: ${e.message}`); return false; }
};
const load = () => { try { const s = JSON.parse(readFileSync(stateFile, 'utf8')); if (s && typeof s === 'object') return s; } catch {
  try { return { state: readFileSync(stateFile, 'utf8').trim() === 'down' ? 'down' : 'up' }; } catch {} } return {}; };
const since = (t) => { if (!t) return 'unknown'; const m = Math.round((Date.now() - t) / 60000);
  return m < 60 ? `${m} min` : m < 1440 ? `${Math.round(m / 60)} h` : `${Math.round(m / 1440)} d ${Math.round((m % 1440) / 60)} h`; };

async function once() {
  log(`config url=${url} timeoutMs=${T.timeout} failsDown=${T.failsDown} slowMs=${T.slowMs} slowsAlert=${T.slowsAlert} alertDown=${alertDown} alertRecovery=${alertRecovery} label=${label || '-'} heartbeatUtcHour=${E.WATCH_HEARTBEAT_UTC_HOUR ?? 'off'} alertPrefix=${prefix ? 'set' : 'none'}`);
  const s = { state: 'up', fails: 0, checks: 0, checksDay: 0, checksDayDate: '', slows: 0, lastHeartbeatDay: '', downSince: 0, ...load() };
  // An alert whose send failed is NOT counted as delivered: keep it and retry on the next check.
  const retryPending = async () => {
    if (!s.pending) return false;
    if (await send(s.pending)) { const p = s.pending; delete s.pending; return p; }
    log(`pending alert still undelivered: ${s.pending.split(':')[0]}`);
    return false;
  };
  if (retryOnly) {
    const done = await retryPending();
    writeFileSync(stateFile, JSON.stringify(s));
    log(`retry-only run: ${done ? 'delivered' : 'nothing pending or still failing'}`);
    return 'retry';
  }
  await retryPending();
  const alert = async (text) => { const ok = await send(text); if (ok) delete s.pending; else s.pending = text; return ok; };

  const t0 = Date.now(); let ok = false, status = 0, err = '';
  try { const r = await fetch(url, { signal: AbortSignal.timeout(T.timeout) }); status = r.status; ok = r.ok; await r.arrayBuffer(); } catch (e) { err = e.name === 'TimeoutError' ? 'timeout' : e.message; }
  const ms = Date.now() - t0;
  s.checks = (s.checks || 0) + 1;
  const utcDay = new Date().toISOString().slice(0, 10);
  if (s.checksDayDate !== utcDay) { s.checksDayDate = utcDay; s.checksDay = 0; }
  s.checksDay = (s.checksDay || 0) + 1;
  if (!ok) {
    s.fails++; s.slows = 0;
    if (s.fails >= T.failsDown && s.state !== 'down') {
      s.state = 'down'; s.downSince = Date.now();
      if (alertDown) await alert(`RMQ DOWN: ${url} ${err || 'HTTP ' + status} after ${ms} ms (${s.fails} failed checks in a row).`);
    }
  } else {
    const wasDown = s.state === 'down', wasSlow = s.state === 'slow'; s.fails = 0;
    if (wasDown) {
      const lasted = since(s.downSince);
      s.state = 'up'; s.slows = 0; s.downSince = 0;
      if (alertRecovery) await alert(`RMQ RECOVERED: ${url} is healthy again (${ms} ms). It was down for ${lasted}.`);
    } else if (ms > T.slowMs) {
      s.slows++;
      if (s.slows >= T.slowsAlert && !wasSlow) { s.state = 'slow'; await alert(`RMQ SLOW: ${url} answered in ${ms} ms (limit ${T.slowMs} ms, ${s.slows} slow checks in a row).`); }
    } else { s.slows = 0; if (wasSlow) { s.state = 'up'; await alert(`RMQ SLOW OVER: ${url} is fast again (${ms} ms).`); } }
  }
  const hb = E.WATCH_HEARTBEAT_UTC_HOUR, day = new Date().toISOString().slice(0, 10);
  if (hb !== undefined && hb !== '' && new Date().getUTCHours() === Number(hb) && s.lastHeartbeatDay !== day) {
    const line = `RMQ daily${label ? ' (' + label + ')' : ''}: state=${s.state}` +
      (s.state === 'down' ? ` since ${new Date(s.downSince).toISOString()} (${since(s.downSince)})` : '') +
      `, consecutive failed checks=${s.fails}, checks today=${s.checksDay}, last answer ${ms} ms.`;
    if (await alert(line)) s.lastHeartbeatDay = day;
  }
  writeFileSync(stateFile, JSON.stringify(s));
  const word = !ok ? (s.state === 'down' ? 'down' : 'fail') : s.state === 'slow' ? 'slow' : 'up';
  log(`check ${word} ms=${ms} http=${status || '-'} state=${s.state} fails=${s.fails} checks=${s.checks} slows=${s.slows}`);
  return word;
}
if (E.WATCH_LOOP_SECONDS) {
  const end = E.WATCH_MAX_MINUTES ? Date.now() + Number(E.WATCH_MAX_MINUTES) * 60000 : Infinity;
  while (Date.now() < end) { await once(); await new Promise(r => setTimeout(r, Number(E.WATCH_LOOP_SECONDS) * 1000)); }
} else { const w = await once(); console.log(w); }
