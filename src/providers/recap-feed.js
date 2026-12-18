const key = "recap-feed:recent";
const origin = "https://www.courtlistener.com";
const docket = s => String(s || "").trim().toLowerCase().replace(/^(\d+:)20(\d\d)-/, "$1$2-");

export function parseRecapFeed(xml, row) {
  const id = String(row.courtlistener_docket_id);
  const number = docket(row.docket_number);
  const heading = xml.match(/<title>([^<]+)<\/title>/)?.[1] || "";
  if (!/^\d+$/.test(id) || !/^\d+:\d\d-cv-\d+$/.test(number) ||
      docket(heading.split(",").at(-1)) !== number ||
      !xml.includes('href="' + origin + '/docket/' + id + '/feed/" rel="self"')) return [];
  const courts = new Set([...xml.matchAll(/https:\/\/ecf\.([a-z0-9]+)\.uscourts\.gov\//gi)].map(m => m[1]));
  if (courts.size !== 1 || !courts.has(row.court_id)) return [];
  const entries = [];
  for (const [block] of xml.matchAll(/<entry>[\s\S]*?<\/entry>/g)) {
    const n = block.match(/<title>Entry #([1-9]\d*) in /)?.[1];
    const url = block.match(/<id>([^<]+)<\/id>/)?.[1];
    const date = block.match(/<published>(\d{4}-\d\d-\d\d)T/)?.[1];
    const summary = block.match(/<summary\b[^>]*>([\s\S]*?)<\/summary>/)?.[1]
      ?.replace(/&lt;[^&]*?&gt;|<[^>]*>/g, " ").replace(/&quot;/g, '"')
      .replace(/&#39;|&apos;/g, "'").replace(/&amp;/g, "&").replace(/\s+/g, " ").trim();
    if (!url?.startsWith(origin + "/docket/" + id + "/") || !date || !summary || summary.length > 16000) continue;
    const minute = url.match(/#minute-entry-(\d+)$/)?.[1];
    if (n ? !url.endsWith("#entry-" + n) : !minute || !block.includes("<title>Minute entry from " + date + " in ")) continue;
    entries.push({ n: n || null, date, summary, url, sourceKey: "courtlistener:atom:" + id + ":" + (n || "minute-" + minute) });
  }
  return entries;
}

export async function readRecapFeed(row) {
  const id = String(row.courtlistener_docket_id);
  if (!/^\d+$/.test(id)) throw Error("Invalid docket ID");
  const response = await fetch(origin + "/docket/" + id + "/feed/", {
    signal: AbortSignal.timeout(6000), redirect: "error",
    headers: { accept: "application/atom+xml", "user-agent": "TROTracker/1.0 (+https://www.trotracker.com)" }
  });
  if (!response.ok) {
    await response.body?.cancel();
    throw Object.assign(Error("Feed unavailable"), { status: response.status });
  }
  const chunks = [];
  let size = 0;
  for await (const chunk of response.body) {
    size += chunk.length;
    if (size > 512 * 1024) throw Error("Oversized feed");
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString();
}

export async function syncRecapFeed(store, read = readRecapFeed) {
  const state = store.getCheckpoint(key) || {};
  if (state.next > Date.now()) return { paused: true };
  const rows = store.db.prepare("SELECT id, court_id, docket_number, courtlistener_docket_id FROM cases " +
    "WHERE courtlistener_docket_id > 0 AND (is_tro=1 OR is_schedule_a=1 OR is_watchlist=1) " +
    "AND docket_number LIKE '%:%-cv-%' ORDER BY coalesce(latest_docket_filed_at,date_filed) DESC,id DESC LIMIT 500").all();
  if (!rows.length) return { eligible: 0 };
  const result = { checked: 0, added: 0, failed: 0, matched: 0 };
  const cursor = state.cursor || 0;
  let delay = 60000;
  for (let i = 0; i < Math.min(2, rows.length); i++) {
    const row = rows[(cursor+i) % rows.length];
    if (i) await new Promise(resolve => setTimeout(resolve, 1500));
    result.checked++;
    try {
      const xml = await read(row);
      const current = store.db.prepare("SELECT court_id,docket_number,courtlistener_docket_id FROM cases WHERE id=?").get(row.id);
      const entries = current && current.courtlistener_docket_id === row.courtlistener_docket_id
        ? parseRecapFeed(xml, current) : [];
      if (!entries.length) { result.failed++; continue; }
      result.matched++;
      const existing = store.db.prepare("SELECT source_entry_key,entry_number,document_number,absolute_url FROM docket_entries WHERE case_id=?").all(row.id);
      const seen = new Set(existing.flatMap(e => [String(e.entry_number), String(e.document_number)]));
      const keys = new Set(existing.flatMap(e => [e.source_entry_key, e.absolute_url]));
      let added = 0;
      for (const { n, date, summary, url, sourceKey } of entries) {
        if ((n && seen.has(n)) || keys.has(sourceKey) || keys.has(url)) continue;
        const saved = store.upsertDocketEntry({
          case_id: row.id, primary_source: "courtlistener", source_entry_key: sourceKey,
          source_entry_id: null, entry_number: n, document_number: null, document_type: n ? "Docket Entry" : "Minute Entry",
          filed_at: date, description: summary, absolute_url: url, raw: { feed: "atom" },
          last_synced_at: new Date().toISOString()
        });
        keys.add(sourceKey);
        if (n) seen.add(n);
        if (saved) added++;
      }
      if (added) store.refreshCaseDocketSummary(row.id);
      result.added += added;
    } catch (error) {
      result.failed++;
      result.error = error.status || error.code || error.name;
      if ([403,429].includes(error.status)) { delay = 3600000; break; }
    }
  }
  store.saveCheckpoint(key, { ...result, cursor: (cursor + result.checked) % rows.length, next: Date.now() + delay });
  return result;
}
