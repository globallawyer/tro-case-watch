import { SignalFeedClient } from "/app/src/providers/signal-feed.js";

const publicCasesUrl = process.env.SIGNAL_FEED_PUBLIC_CASES_URL;
const base = new URL(publicCasesUrl);
if (!/^https:\/\/(www\.)?trohub\.com$/.test(base.origin)) throw Error("Unexpected origin");
const client = new SignalFeedClient({ enabled: true, publicCasesUrl });
console.log(base.origin, base.pathname);
const rows = await client.fetchPublicRecent();
const sample = [rows.find(r => !r.activityOnly), rows.find(r => r.activityOnly)].filter(Boolean);
for (const row of sample) {
  console.log(row.docketNumber, new URL(row.detailUrl).pathname.slice(0, 58));
  const urls = new Set(client.buildPublicDetailCandidates(row.detailUrl));
  if (row.docketId.match(/^[a-f0-9]{32}$/i)) urls.add(new URL("/cases/" + row.docketId, base).href);
  for (const url of urls) {
    try {
      const detail = await client.fetchPublicDetail(url);
      console.log(url.includes("/en/") ? "en" : "zh", url.endsWith("/"), detail?.docketNumber, detail?.entries.length);
      if (detail?.entries.length) break;
    } catch (error) {
      console.log(url.includes("/en/") ? "en" : "zh", url.endsWith("/"), error.status || error.name);
      if (error.status !== 404) process.exit(1);
    }
  }
}
