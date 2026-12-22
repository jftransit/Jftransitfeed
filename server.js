const express = require("express");
const path = require("path");
const GtfsRealtimeBindings = require("gtfs-realtime-bindings");

const app = express();
const PORT = process.env.PORT || 3000;
app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

const FEEDS = [
  { name: "1-2-3-4-5-6-7", url: "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs" },
  { name: "A-C-E", url: "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-ace" },
  { name: "B-D-F-M", url: "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-bdfm" },
  { name: "G", url: "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-g" },
  { name: "J-Z", url: "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-jz" },
  { name: "N-Q-R-W", url: "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-nqrw" },
  { name: "L", url: "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-l" },
  { name: "Staten Island Railway", url: "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-si" }
];
const ALERTS_URL = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/camsys%2Fsubway-alerts";
const CACHE_MS = 15000;
let liveCache = { at: 0, data: null };
let alertCache = { at: 0, data: null };

function decodeFeed(buffer) {
  return GtfsRealtimeBindings.transit_realtime.FeedMessage.decode(buffer);
}
function textValue(translations) {
  if (!translations || !translations.length) return "";
  const preferred = translations.find(t => (t.language || "").toLowerCase().startsWith("en")) || translations[0];
  return preferred ? preferred.text || "" : "";
}
async function fetchFeed(url) {
  const response = await fetch(url, { headers: { "User-Agent": "JF-Transit-Live/1.0" }, signal: AbortSignal.timeout(12000) });
  if (!response.ok) throw new Error("MTA returned HTTP " + response.status);
  return decodeFeed(Buffer.from(await response.arrayBuffer()));
}
function epochToIso(value) {
  const n = Number(value);
  return n > 0 ? new Date(n * 1000).toISOString() : null;
}

async function getLiveData() {
  if (liveCache.data && Date.now() - liveCache.at < CACHE_MS) return liveCache.data;
  const results = await Promise.all(FEEDS.map(async feed => {
    try {
      const decoded = await fetchFeed(feed.url);
      const vehicles = [];
      const trips = [];
      for (const entity of decoded.entity || []) {
        if (entity.vehicle && entity.vehicle.position) {
          const v = entity.vehicle;
          vehicles.push({
            id: v.vehicle && (v.vehicle.id || v.vehicle.label) || entity.id,
            route: v.trip && v.trip.routeId || null,
            tripId: v.trip && v.trip.tripId || null,
            latitude: Number(v.position.latitude),
            longitude: Number(v.position.longitude),
            bearing: v.position.bearing == null ? null : Number(v.position.bearing),
            updatedAt: epochToIso(v.timestamp),
            sourceFeed: feed.name
          });
        }
        if (entity.tripUpdate) {
          const t = entity.tripUpdate;
          const route = t.trip && t.trip.routeId || null;
          for (const stop of t.stopTimeUpdate || []) {
            const event = stop.arrival || stop.departure;
            const time = event && event.time != null ? Number(event.time) : null;
            trips.push({
              route,
              tripId: t.trip && t.trip.tripId || null,
              stopId: stop.stopId || null,
              stopSequence: stop.stopSequence == null ? null : Number(stop.stopSequence),
              arrivalTime: epochToIso(time),
              delaySeconds: event && event.delay != null ? Number(event.delay) : null,
              sourceFeed: feed.name
            });
          }
        }
      }
      return { name: feed.name, status: "connected", vehicles, trips, feedTimestamp: epochToIso(decoded.header && decoded.header.timestamp) };
    } catch (error) {
      return { name: feed.name, status: "error", error: error.message, vehicles: [], trips: [] };
    }
  }));
  const vehicles = results.flatMap(r => r.vehicles);
  const trips = results.flatMap(r => r.trips);
  const connectedFeeds = results.filter(r => r.status === "connected").length;
  const data = {
    status: connectedFeeds ? "connected" : "error",
    message: connectedFeeds + " of " + FEEDS.length + " MTA subway feeds responded.",
    vehicles,
    trips,
    feeds: results.map(({ name, status, error, feedTimestamp }) => ({ name, status, ...(error ? { error } : {}), ...(feedTimestamp ? { feedTimestamp } : {}) })),
    updatedAt: new Date().toISOString()
  };
  liveCache = { at: Date.now(), data };
  return data;
}

async function getAlerts() {
  if (alertCache.data && Date.now() - alertCache.at < CACHE_MS) return alertCache.data;
  try {
    const decoded = await fetchFeed(ALERTS_URL);
    const alerts = [];
    for (const entity of decoded.entity || []) {
      const a = entity.alert;
      if (!a) continue;
      alerts.push({
        id: entity.id,
        header: textValue(a.headerText && a.headerText.translation),
        description: textValue(a.descriptionText && a.descriptionText.translation),
        url: textValue(a.url && a.url.translation),
        routes: (a.informedEntity || []).map(x => x.routeId).filter(Boolean),
        stops: (a.informedEntity || []).map(x => x.stopId).filter(Boolean),
        activePeriods: (a.activePeriod || []).map(p => ({ start: epochToIso(p.start), end: epochToIso(p.end) }))
      });
    }
    const data = { status: "connected", count: alerts.length, alerts, updatedAt: new Date().toISOString() };
    alertCache = { at: Date.now(), data };
    return data;
  } catch (error) {
    return { status: "error", message: error.message, alerts: [], updatedAt: null };
  }
}

app.get("/api/health", (_req, res) => res.json({ status: "ok", service: "JF Transit Live", timestamp: new Date().toISOString() }));
app.get("/api/live", async (_req, res) => {
  try { res.json(await getLiveData()); }
  catch (error) { res.status(502).json({ status: "error", message: error.message, vehicles: [], trips: [] }); }
});
app.get("/api/alerts", async (_req, res) => res.json(await getAlerts()));
app.get("/api/feeds", async (_req, res) => {
  const data = await getLiveData();
  res.json({ service: "JF Transit Live", feeds: data.feeds, updatedAt: data.updatedAt });
});
app.get("*", (_req, res) => res.sendFile(path.join(__dirname, "public", "index.html")));
app.listen(PORT, () => console.log("JF Transit Live listening on port " + PORT));
