const express = require("express");
const path = require("path");
const AdmZip = require("adm-zip");
const { parse } = require("csv-parse/sync");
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
const STATIC_GTFS_URL = "https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip";
const CACHE_MS = 15000;
const liveCacheByKey = new Map();
const liveRefreshByKey = new Map();
const FEED_ROUTES = {
  "1-2-3-4-5-6-7": ["1","2","3","4","5","6","7","GS"],
  "A-C-E": ["A","C","E"], "B-D-F-M": ["B","D","F","M"], G: ["G"],
  "J-Z": ["J","Z"], "N-Q-R-W": ["N","Q","R","W"], L: ["L"],
  "Staten Island Railway": ["SI","SIR"]
};

// Fixed terminal destinations by route and platform direction.
// These are the normal scheduled endpoints; short turns and branch-specific
// service patterns are noted separately in the UI rather than guessed from
// an incomplete realtime stop list.
const ROUTE_TERMINALS = {
  "1":  { N: "Van Cortlandt Park–242 St", S: "South Ferry" },
  "2":  { N: "Wakefield–241 St", S: "Flatbush Av–Brooklyn College" },
  "3":  { N: "Harlem–148 St", S: "New Lots Av" },
  "4":  { N: "Woodlawn", S: "Crown Heights–Utica Av" },
  "5":  { N: "Eastchester–Dyre Av", S: "Flatbush Av–Brooklyn College" },
  "6":  { N: "Pelham Bay Park", S: "Brooklyn Bridge–City Hall" },
  "7":  { N: "Flushing–Main St", S: "34 St–Hudson Yards" },
  "A":  { N: "Inwood–207 St", S: "Far Rockaway–Mott Av" },
  "B":  { N: "Bedford Park Blvd", S: "Brighton Beach" },
  "C":  { N: "168 St", S: "Euclid Av" },
  "D":  { N: "Norwood–205 St", S: "Coney Island–Stillwell Av" },
  "E":  { N: "Jamaica Center–Parsons/Archer", S: "World Trade Center" },
  "F":  { N: "Jamaica–179 St", S: "Coney Island–Stillwell Av" },
  "G":  { N: "Court Sq", S: "Church Av" },
  "J":  { N: "Jamaica Center–Parsons/Archer", S: "Broad St" },
  "Z":  { N: "Jamaica Center–Parsons/Archer", S: "Broad St" },
  "L":  { N: "8 Av", S: "Canarsie–Rockaway Pkwy" },
  "M":  { N: "Forest Hills–71 Av", S: "Middle Village–Metropolitan Av" },
  "N":  { N: "Astoria–Ditmars Blvd", S: "Coney Island–Stillwell Av" },
  "Q":  { N: "96 St", S: "Coney Island–Stillwell Av" },
  "R":  { N: "Forest Hills–71 Av", S: "Bay Ridge–95 St" },
  "W":  { N: "Astoria–Ditmars Blvd", S: "Whitehall St–South Ferry" },
  "GS": { N: "Grand Central–42 St", S: "Times Sq–42 St" },
  "FS": { N: "Franklin Av", S: "Prospect Park" },
  "H":  { N: "Broad Channel", S: "Rockaway Park–Beach 116 St" },
  "SI": { N: "St George", S: "Tottenville" },
  "SIR":{ N: "St George", S: "Tottenville" }
};

function routeDirectionFromStopId(stopId) {
  const match = String(stopId || "").match(/([NS])$/);
  return match ? match[1] : null;
}

function manualTerminal(route, direction) {
  if (!route || !direction) return null;
  const normalizedRoute = String(route).toUpperCase() === "6X" ? "6" : String(route).toUpperCase();
  const terminals = ROUTE_TERMINALS[normalizedRoute];
  return terminals ? terminals[direction] || null : null;
}
let alertCache = { at: 0, data: null };
let stationCache = { at: 0, stations: null, error: null };
let stationSearchIndex = null;
let stationLoadingPromise = null;
let tripHeadsignIndex = new Map();
let tripTerminalIndex = new Map();
let tripStopSequenceIndex = new Map();
let stopNameIndex = new Map();
const stationSearchCache = new Map();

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
  const raw = value && typeof value.toNumber === "function" ? value.toNumber() : value && typeof value === "object" && value.low != null ? (Number(value.high || 0) * 4294967296 + (Number(value.low) >>> 0)) : Number(value);
  return Number.isFinite(raw) && raw > 0 ? new Date(raw * 1000).toISOString() : null;
}
async function loadStationsInternal() {
  if (stationCache.stations) return stationCache.stations;
  if (stationCache.error && Date.now() - stationCache.at < 60000) throw new Error(stationCache.error);
  try {
    const response = await fetch(STATIC_GTFS_URL, { signal: AbortSignal.timeout(30000) });
    if (!response.ok) throw new Error("MTA static schedule returned HTTP " + response.status);
    const zip = new AdmZip(Buffer.from(await response.arrayBuffer()));
    const entry = zip.getEntry("stops.txt");
    if (!entry) throw new Error("The MTA schedule archive did not contain stops.txt");
    const rows = parse(entry.getData().toString("utf8"), { columns: true, skip_empty_lines: true, relax_quotes: true });
    // Build a station-to-route index from the same official GTFS schedule.
    const routesEntry = zip.getEntry("routes.txt");
    const tripsEntry = zip.getEntry("trips.txt");
    const timesEntry = zip.getEntry("stop_times.txt");
    const routeNames = new Map();
    const tripHeadsigns = new Map();
    const tripTerminals = new Map();
    const stopNames = new Map(rows.map(stop => [stop.stop_id, stop.stop_name]));
    const stopRouteOrder = new Map();
    if (routesEntry && tripsEntry && timesEntry) {
      const routeRows = parse(routesEntry.getData().toString("utf8"), { columns: true, skip_empty_lines: true, relax_quotes: true });
      const tripRows = parse(tripsEntry.getData().toString("utf8"), { columns: true, skip_empty_lines: true, relax_quotes: true });
      const routeByTrip = new Map();
      const directionByTrip = new Map();
      routeRows.forEach(r => routeNames.set(r.route_id, r.route_short_name || r.route_long_name || r.route_id));
      tripRows.forEach(t => {
        routeByTrip.set(t.trip_id, t.route_id);
        directionByTrip.set(t.trip_id, String(t.direction_id || "0"));
        if (t.trip_headsign) tripHeadsigns.set(t.trip_id, t.trip_headsign);
      });
      tripHeadsignIndex = tripHeadsigns;
      stopNameIndex = stopNames;
      const stopRoutes = new Map();
      const timeRows = parse(timesEntry.getData().toString("utf8"), { columns: true, skip_empty_lines: true, relax_quotes: true });
      const parentByStop = new Map();
      rows.forEach(stop => parentByStop.set(stop.stop_id, stop.parent_station || stop.stop_id));
      const lastStopByTrip = new Map();
      const scheduledStopsByTrip = new Map();
      timeRows.forEach(t => {
        const routeId = routeByTrip.get(t.trip_id);
        const routeName = routeNames.get(routeId);
        if (!routeName || !t.stop_id) return;
        if (!stopRoutes.has(t.stop_id)) stopRoutes.set(t.stop_id, new Set());
        stopRoutes.get(t.stop_id).add(routeName);
        const parentId = parentByStop.get(t.stop_id) || t.stop_id;
        const order = Number(t.stop_sequence);
        if (Number.isFinite(order)) {
          if (!scheduledStopsByTrip.has(t.trip_id)) scheduledStopsByTrip.set(t.trip_id, []);
          scheduledStopsByTrip.get(t.trip_id).push({ sequence: order, name: stopNames.get(parentId) || stopNames.get(t.stop_id) || null });
          const previousTerminal = lastStopByTrip.get(t.trip_id);
          if (!previousTerminal || order > previousTerminal.sequence) {
            lastStopByTrip.set(t.trip_id, { stopId: t.stop_id, sequence: order });
          }
        }
        if (Number.isFinite(order) && directionByTrip.get(t.trip_id) === "0") {
          if (!stopRouteOrder.has(routeName)) stopRouteOrder.set(routeName, new Map());
          const routeMap = stopRouteOrder.get(routeName);
          const previous = routeMap.get(parentId);
          if (previous == null || order < previous) routeMap.set(parentId, order);
        }
      });
      lastStopByTrip.forEach((terminal, tripId) => {
        const parentId = parentByStop.get(terminal.stopId) || terminal.stopId;
        const terminalName = stopNames.get(parentId) || stopNames.get(terminal.stopId);
        if (terminalName) tripTerminals.set(tripId, terminalName);
      });
      tripTerminalIndex = tripTerminals;
      scheduledStopsByTrip.forEach(stops => stops.sort((a, b) => a.sequence - b.sequence));
      tripStopSequenceIndex = scheduledStopsByTrip;
      rows.forEach(stop => {
        if (!stopRoutes.has(stop.stop_id)) return;
        const parentId = stop.parent_station || stop.stop_id;
        if (!routeNames.has("__station_routes__" + parentId)) routeNames.set("__station_routes__" + parentId, new Set());
        stopRoutes.get(stop.stop_id).forEach(route => routeNames.get("__station_routes__" + parentId).add(route));
      });
    }
    const parents = rows.filter(r => r.location_type === "1");
    const stations = parents.map(parent => {
      const children = rows.filter(r => r.parent_station === parent.stop_id);
      const stationRoutes = routeNames.get("__station_routes__" + parent.stop_id) || new Set();
      return {
        id: parent.stop_id,
        name: parent.stop_name,
        borough: parent.stop_desc || "",
        latitude: Number(parent.stop_lat),
        longitude: Number(parent.stop_lon),
        stopIds: [parent.stop_id, ...children.map(c => c.stop_id)],
        routes: [...stationRoutes].sort((a, b) => a.localeCompare(b, undefined, { numeric: true })),
        routeOrder: Object.fromEntries([...stationRoutes].map(route => [route, (stopRouteOrder.get(route) && stopRouteOrder.get(route).get(parent.stop_id)) ?? null]))
      };
    });
    // Some schedule versions omit parent station records; keep standalone stops searchable too.
    if (!stations.length) {
      for (const row of rows.filter(r => !r.parent_station && r.location_type !== "2" && r.stop_name)) {
        stations.push({ id: row.stop_id, name: row.stop_name, borough: "", latitude: Number(row.stop_lat), longitude: Number(row.stop_lon), stopIds: [row.stop_id] });
      }
    }
    stationCache = { at: Date.now(), stations, error: null };
    stationSearchIndex = stations.map(station => ({ station, variants: stationSearchVariants(station.name) }));
    stationSearchCache.clear();
    return stations;
  } catch (error) {
    stationCache = { at: Date.now(), stations: null, error: error.message };
    throw error;
  }
}
async function loadStations() {
  if (stationCache.stations) return stationCache.stations;
  if (stationLoadingPromise) return stationLoadingPromise;
  stationLoadingPromise = loadStationsInternal().finally(() => { stationLoadingPromise = null; });
  return stationLoadingPromise;
}

async function getLiveData(routes = null, forceRefresh = false) {
  // Load the static GTFS schedule before decoding realtime trips so destination/headsign lookups are ready.
  await loadStations();
  const wanted = routes && routes.length ? new Set(routes.map(route => String(route).toUpperCase())) : null;
  const selectedFeeds = wanted ? FEEDS.filter(feed => (FEED_ROUTES[feed.name] || []).some(route => wanted.has(route))) : FEEDS;
  const cacheKey = selectedFeeds.map(feed => feed.name).join("|");
  const cached = liveCacheByKey.get(cacheKey);
  if (cached && !forceRefresh) {
    // Return the last known predictions immediately; refresh expired cache entries
    // in the background so station screens do not wait on every MTA feed request.
    if (Date.now() - cached.at >= CACHE_MS && !liveRefreshByKey.has(cacheKey)) {
      const refresh = getLiveData(routes, true).finally(() => liveRefreshByKey.delete(cacheKey));
      liveRefreshByKey.set(cacheKey, refresh);
    }
    return cached.data;
  }
  if (!forceRefresh && liveRefreshByKey.has(cacheKey)) return liveRefreshByKey.get(cacheKey);
  const results = await Promise.all(selectedFeeds.map(async feed => {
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
          const updates = (t.stopTimeUpdate || []).slice().sort((a, b) => Number(a.stopSequence || 0) - Number(b.stopSequence || 0));
          // NYCT's first stop-time update is the stop the train is currently
          // approaching, stopped at, or about to leave.
          const firstUpdate = updates[0] || null;
          const currentLocationStopId = firstUpdate && firstUpdate.stopId || null;
          const currentLocation = currentLocationStopId
            ? (stopNameIndex.get(currentLocationStopId) || stopNameIndex.get(currentLocationStopId.replace(/[NS]$/, "")) || null)
            : null;
          const tripId = t.trip && t.trip.tripId || null;
          // Keep the scheduled trip ID available for the optional next-stop fallback.
          const scheduledTripId = tripId && tripId.includes("_") ? tripId.slice(tripId.indexOf("_") + 1) : tripId;
          for (let i = 0; i < updates.length; i++) {
            const stop = updates[i];
            const event = stop.arrival || stop.departure;
            const time = event && event.time != null ? Number(event.time) : null;
            const currentSequence = Number(stop.stopSequence || 0);
            const nextUpdate = updates.find(item => Number(item.stopSequence || 0) > currentSequence);
            const nextStopId = nextUpdate && nextUpdate.stopId || null;
            const realtimeNextStopName = nextStopId
              ? (stopNameIndex.get(nextStopId) || stopNameIndex.get(nextStopId.replace(/[NS]$/, "")) || null)
              : null;
            const scheduledStops = tripStopSequenceIndex.get(scheduledTripId) || tripStopSequenceIndex.get(tripId) || [];
            const scheduledNextStop = scheduledStops.find(item => item.sequence > currentSequence && item.name);
            const nextStopName = realtimeNextStopName || (scheduledNextStop && scheduledNextStop.name) || null;
            const direction = routeDirectionFromStopId(stop.stopId);
            const resolvedHeadsign = manualTerminal(route, direction);
            trips.push({
              route,
              tripId,
              direction: direction === "N" ? "Northbound" : direction === "S" ? "Southbound" : null,
              headsign: resolvedHeadsign,
              currentLocation,
              nextStop: nextStopName,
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
    vehicles, trips,
    feeds: results.map(({ name, status, error, feedTimestamp }) => ({ name, status, ...(error ? { error } : {}), ...(feedTimestamp ? { feedTimestamp } : {}) })),
    updatedAt: new Date().toISOString()
  };
  liveCacheByKey.set(cacheKey, { at: Date.now(), data });
  if (liveCacheByKey.size > 24) liveCacheByKey.delete(liveCacheByKey.keys().next().value);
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
      const activePeriods = (a.activePeriod || []).map(p => ({ start: epochToIso(p.start), end: epochToIso(p.end) }));
      const now = Math.floor(Date.now() / 1000);
      const isActive = !activePeriods.length || activePeriods.some(p => {
        const start = p.start ? Math.floor(new Date(p.start).getTime() / 1000) : null;
        const end = p.end ? Math.floor(new Date(p.end).getTime() / 1000) : null;
        return (start == null || start <= now) && (end == null || end >= now);
      });
      if (!isActive) continue;
      const effectNames = { 1: "NO SERVICE", 2: "REDUCED SERVICE", 3: "DELAYS", 4: "DETOUR", 5: "ADDITIONAL SERVICE", 6: "SERVICE CHANGE", 7: "SERVICE CHANGE", 8: "SERVICE UPDATE", 9: "STOP MOVED" };
      alerts.push({
        id: entity.id,
        header: textValue(a.headerText && a.headerText.translation),
        description: textValue(a.descriptionText && a.descriptionText.translation),
        url: textValue(a.url && a.url.translation),
        effect: a.effect == null ? null : Number(a.effect),
        effectLabel: effectNames[Number(a.effect)] || "ACTIVE ALERT",
        routes: [...new Set((a.informedEntity || []).map(x => x.routeId).filter(Boolean))],
        stops: [...new Set((a.informedEntity || []).map(x => x.stopId).filter(Boolean))],
        activePeriods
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
function normalizeStationSearch(value) {
  return String(value || "").toLowerCase().trim()
    .replace(/\b(\d+)(st|nd|rd|th)\b/g, "$1")
    .replace(/\bsubway\s+station\b/g, " ")
    .replace(/\bstation\b/g, " ")
    .replace(/\bstreet\b/g, "st")
    .replace(/\bavenue\b/g, "av")
    .replace(/\bsquare\b/g, "sq")
    .replace(/[^a-z0-9]+/g, " ").trim()
    .replace(/\s+/g, " ");
}

function stationSearchVariants(value) {
  const normalized = normalizeStationSearch(value);
  const variants = new Set([normalized]);
  // Treat common MTA abbreviations and their full forms as equivalent.
  variants.add(normalized.replace(/\bsq\b/g, "square"));
  variants.add(normalized.replace(/\bsquare\b/g, "sq"));
  variants.add(normalized.replace(/\bav\b/g, "avenue"));
  variants.add(normalized.replace(/\bavenue\b/g, "av"));
  variants.add(normalized.replace(/\bst\b/g, "street"));
  variants.add(normalized.replace(/\bstreet\b/g, "st"));
  return [...variants].filter(Boolean);
}
app.get("/api/stations", async (req, res) => {
  try {
    const all = await loadStations();
    if (req.query.all === "true") {
      return res.json({ status: "ok", count: all.length, stations: all.map(({ id, name, borough, latitude, longitude, routes, routeOrder }) => ({ id, name, borough: borough || "", latitude, longitude, routes: routes || [], routeOrder: routeOrder || {} })) });
    }
    const q = normalizeStationSearch(req.query.q);
    if (q.length < 2) return res.json({ status: "ok", count: all.length, stations: [] });
    if (stationSearchCache.has(q)) return res.json(stationSearchCache.get(q));
    const queryVariants = stationSearchVariants(req.query.q);
    const index = stationSearchIndex || all.map(station => ({ station, variants: stationSearchVariants(station.name) }));
    const matches = [];
    for (const item of index) {
      const exact = item.variants.some(value => queryVariants.includes(value));
      const starts = !exact && item.variants.some(value => queryVariants.some(query => value.startsWith(query)));
      const contains = !exact && !starts && item.variants.some(value => queryVariants.some(query => value.includes(query)));
      const score = exact ? 0 : starts ? 1 : contains ? 2 : 99;
      if (score < 99) matches.push({ station: item.station, score });
    }
    matches.sort((a, b) => a.score - b.score || a.station.name.localeCompare(b.station.name));
    const result = { status: "ok", count: Math.min(matches.length, 50), totalStations: all.length, stations: matches.slice(0, 50).map(({ station }) => ({ id: station.id, name: station.name, latitude: station.latitude, longitude: station.longitude, stopIds: station.stopIds, routes: station.routes || [] })) };
    stationSearchCache.set(q, result);
    if (stationSearchCache.size > 100) stationSearchCache.delete(stationSearchCache.keys().next().value);
    res.json(result);
  } catch (error) {
    res.status(502).json({ status: "error", message: "Station list could not be loaded: " + error.message, stations: [] });
  }
});
app.get("/api/stations/:id/arrivals", async (req, res) => {
  try {
    const stations = await loadStations();
    const station = stations.find(s => s.id === req.params.id);
    if (!station) return res.status(404).json({ status: "error", message: "Station not found.", arrivals: [] });
    const live = await getLiveData(station.routes || []);
    const ids = new Set(station.stopIds);
    const now = Date.now();
    const arrivals = live.trips
      .filter(t => ids.has(t.stopId) && t.arrivalTime && new Date(t.arrivalTime).getTime() >= now - 60000)
      .map(t => ({ route: t.route, direction: t.direction || null, headsign: t.headsign || null, nextStop: t.nextStop || null, arrivalTime: t.arrivalTime, minutes: Math.max(0, Math.round((new Date(t.arrivalTime).getTime() - now) / 60000)), stopId: t.stopId, tripId: t.tripId, delaySeconds: t.delaySeconds }))
      .sort((a, b) => new Date(a.arrivalTime) - new Date(b.arrivalTime))
      .slice(0, 30);
    res.json({ status: "ok", station: { id: station.id, name: station.name }, arrivals, updatedAt: live.updatedAt, feedStatus: live.status });
  } catch (error) {
    res.status(502).json({ status: "error", message: error.message, arrivals: [] });
  }
});

// PATH, NJ Transit and LIRR station directories and arrival sources.
const COMMUTER_RAIL={
 amtrak:{name:"Amtrak",staticUrl:"https://content.amtrak.com/content/gtfs/GTFS.zip",mode:"schedule"},
 njt:{name:"NJ Transit Rail",staticUrl:"https://www.njtransit.com/rail_data.zip",mode:"schedule"},
 lirr:{name:"Long Island Rail Road",staticUrl:"https://rrgtfsfeeds.s3.amazonaws.com/gtfslirr.zip",realtimeUrl:"https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/lirr%2Fgtfs-lirr",mode:"live"}
};
const commuterRailCache=new Map(),commuterRailLiveCache=new Map(),commuterRailLoadPromises=new Map();
function gtfsLocalDateParts(date=new Date()){
 const parts=new Intl.DateTimeFormat("en-CA",{timeZone:"America/New_York",year:"numeric",month:"2-digit",day:"2-digit",weekday:"short",hour:"2-digit",minute:"2-digit",second:"2-digit",hourCycle:"h23"}).formatToParts(date);
 return Object.fromEntries(parts.map(p=>[p.type,p.value]));
}
function gtfsServiceDate(dateParts){return dateParts.year+dateParts.month+dateParts.day;}
function gtfsDateTime(serviceDate,gtfsTime){
 const [hh,mm,ss="0"]=String(gtfsTime).split(":").map(Number);
 const dayOffset=Math.floor(hh/24),hour=hh%24;
 const d=new Date(Date.UTC(Number(serviceDate.slice(0,4)),Number(serviceDate.slice(4,6))-1,Number(serviceDate.slice(6,8))+dayOffset,hour,mm,ss));
 const p=gtfsLocalDateParts(d),localDate=p.year+"-"+p.month+"-"+p.day;
 const utc=d.getTime(),asLocal=Date.UTC(Number(p.year),Number(p.month)-1,Number(p.day),Number(p.hour),Number(p.minute),Number(p.second));
 const offsetMinutes=Math.round((asLocal-utc)/60000);
 return new Date(utc-offsetMinutes*60000).toISOString();
}
function gtfsServiceActive(serviceId,dateParts,calendar,exceptions){
 const date=gtfsServiceDate(dateParts),exception=exceptions.get(serviceId+"|"+date);
 if(exception===1)return true;if(exception===2)return false;
 const row=calendar.get(serviceId);if(!row||date<row.start_date||date>row.end_date)return false;
 const weekday={Mon:"monday",Tue:"tuesday",Wed:"wednesday",Thu:"thursday",Fri:"friday",Sat:"saturday",Sun:"sunday"}[dateParts.weekday];
 return row[weekday]==="1";
}
function gtfsDatePartsFromYmd(ymd){
 const year=Number(ymd.slice(0,4)),month=Number(ymd.slice(4,6)),day=Number(ymd.slice(6,8));
 const weekday=["Sun","Mon","Tue","Wed","Thu","Fri","Sat"][new Date(Date.UTC(year,month-1,day,12)).getUTCDay()];
 return {year:String(year),month:String(month).padStart(2,"0"),day:String(day).padStart(2,"0"),weekday};
}
async function loadCommuterRail(key){
 const config=COMMUTER_RAIL[key];if(!config)throw new Error("Unknown transit system.");
 const cached=commuterRailCache.get(key);if(cached&&Date.now()-cached.at<6*60*60*1000)return cached.data;
 if(commuterRailLoadPromises.has(key))return commuterRailLoadPromises.get(key);
 const loading=(async()=>{
  const response=await fetch(config.staticUrl,{signal:AbortSignal.timeout(60000)});
  if(!response.ok)throw new Error(config.name+" schedule returned HTTP "+response.status);
  const zip=new AdmZip(Buffer.from(await response.arrayBuffer()));
  const readCsv=name=>{const entry=zip.getEntry(name);if(!entry)throw new Error(config.name+" schedule is missing "+name);return parse(entry.getData().toString("utf8"),{columns:true,skip_empty_lines:true,relax_quotes:true});};
  const stops=readCsv("stops.txt"),routes=readCsv("routes.txt"),trips=readCsv("trips.txt");
  const routeInfo=new Map(routes.map(r=>[r.route_id,{name:r.route_short_name||r.route_long_name||r.route_id,color:r.route_color||"52677F",textColor:r.route_text_color||"FFFFFF"}]));
  const tripInfo=new Map(trips.map(t=>[t.trip_id,{route:routeInfo.get(t.route_id)?.name||t.route_id,routeColor:routeInfo.get(t.route_id)?.color||"52677F",textColor:routeInfo.get(t.route_id)?.textColor||"FFFFFF",headsign:t.trip_headsign||routeInfo.get(t.route_id)?.name||"Train",serviceId:t.service_id,routeId:t.route_id}]));
  const stopById=new Map(stops.map(s=>[s.stop_id,s])),childrenByParent=new Map();
  for(const stop of stops){if(stop.parent_station){if(!childrenByParent.has(stop.parent_station))childrenByParent.set(stop.parent_station,[]);childrenByParent.get(stop.parent_station).push(stop);}}
  const parents=stops.filter(s=>String(s.location_type)==="1"&&s.stop_name);
  const standalone=stops.filter(s=>!s.parent_station&&String(s.location_type)!=="1"&&String(s.location_type)!=="2"&&s.stop_name);
  const bases=parents.length?[...parents,...standalone]:stops.filter(s=>!s.parent_station&&String(s.location_type)!=="2"&&s.stop_name);
  let stations=bases.map(stop=>{
   const children=childrenByParent.get(stop.stop_id)||[];
   return {id:stop.stop_id,name:stop.stop_name,latitude:Number(stop.stop_lat),longitude:Number(stop.stop_lon),stopIds:[stop.stop_id,...children.map(s=>s.stop_id)],routes:[],locationType:String(stop.location_type||"0")};
  });
  // PATH's GTFS feed can list the same named station as a parent and as
  // separate platform/entrance records. Present one station result and
  // combine every related stop ID so realtime arrivals still match.
  if(key==="path"){
   const grouped=new Map();
   for(const station of stations){
    const normalized=normalizeStationSearch(station.name);
    if(!normalized)continue;
    if(!grouped.has(normalized)){grouped.set(normalized,{...station,stopIds:[...station.stopIds]});continue;}
    const existing=grouped.get(normalized);
    existing.stopIds=[...new Set([...existing.stopIds,...station.stopIds])];
    if(station.locationType==="1"&&existing.locationType!=="1"){
     existing.id=station.id;existing.name=station.name;existing.latitude=station.latitude;existing.longitude=station.longitude;existing.locationType="1";
    }
   }
   stations=[...grouped.values()].map(({locationType,...station})=>station);
  }
  // Promote unparented platform records when a feed has incomplete parent links.
  if(!stations.length)throw new Error(config.name+" station directory contains no searchable stations.");
  const data={stations,routeInfo,tripInfo,stopById};
  if(config.mode==="schedule"){
   const stopTimes=readCsv("stop_times.txt");
   const calendar=new Map((zip.getEntry("calendar.txt")?readCsv("calendar.txt"):[]).map(r=>[r.service_id,r]));
   const exceptions=new Map((zip.getEntry("calendar_dates.txt")?readCsv("calendar_dates.txt"):[]).map(r=>[r.service_id+"|"+r.date,Number(r.exception_type)]));
   const timesByStop=new Map();
   for(const row of stopTimes){
    if(!timesByStop.has(row.stop_id))timesByStop.set(row.stop_id,[]);
    timesByStop.get(row.stop_id).push({tripId:row.trip_id,arrival:row.arrival_time||row.departure_time,departure:row.departure_time||row.arrival_time,sequence:Number(row.stop_sequence)||0});
   }
   data.timesByStop=timesByStop;data.calendar=calendar;data.exceptions=exceptions;
  }
  commuterRailCache.set(key,{at:Date.now(),data});return data;
 })();
 commuterRailLoadPromises.set(key,loading);try{return await loading;}finally{commuterRailLoadPromises.delete(key);}
}
async function getCommuterRailLive(key){
 const cached=commuterRailLiveCache.get(key);if(cached&&Date.now()-cached.at<12000)return cached.data;
 const config=COMMUTER_RAIL[key],directory=await loadCommuterRail(key);
 const feeds=[config.realtimeUrl,...(config.fallbackRealtimeUrl?[config.fallbackRealtimeUrl]:[])];
 let decoded=null,arrivals=[];
 for(const feedUrl of feeds){
  try{
   const candidate=await fetchFeed(feedUrl),candidateArrivals=[];
   for(const entity of candidate.entity||[]){
    const update=entity.tripUpdate;if(!update)continue;
    const trip=update.trip||{},info=directory.tripInfo.get(trip.tripId)||{},route=trip.routeId||info.routeId||"TRAIN";
    const routeInfo=directory.routeInfo.get(route)||{};
    for(const stop of update.stopTimeUpdate||[]){
     const event=stop.arrival||stop.departure;if(!event||event.time==null||!stop.stopId)continue;
     const arrivalTime=epochToIso(event.time);if(!arrivalTime)continue;
     candidateArrivals.push({stopId:stop.stopId,track:directory.stopById.get(stop.stopId)?.platform_code||"",route:info.route||routeInfo.name||route,routeColor:info.routeColor||routeInfo.color||"52677F",textColor:info.textColor||routeInfo.textColor||"FFFFFF",headsign:info.headsign||routeInfo.name||"Destination unavailable",arrivalTime,delaySeconds:event.delay==null?null:Number(event.delay),tripId:trip.tripId});
    }
   }
   decoded=candidate;
   if(candidateArrivals.length){arrivals=candidateArrivals;break;}
  }catch(error){if(feedUrl===feeds[feeds.length-1])throw error;}
 }
 if(!decoded)throw new Error("PATH realtime feed is unavailable.");
 const result={arrivals,updatedAt:epochToIso(decoded.header&&decoded.header.timestamp)||new Date().toISOString()};
 commuterRailLiveCache.set(key,{at:Date.now(),data:result});return result;
}
function commuterStationMatches(stations,query){
 const variants=stationSearchVariants(query);
 return stations.map(station=>{
  const values=stationSearchVariants(station.name),exact=values.some(v=>variants.includes(v));
  const starts=!exact&&values.some(v=>variants.some(q=>v.startsWith(q)));
  const contains=!exact&&!starts&&values.some(v=>variants.some(q=>v.includes(q)));
  return {station,score:exact?0:starts?1:contains?2:99};
 }).filter(x=>x.score<99).sort((a,b)=>a.score-b.score||a.station.name.localeCompare(b.station.name)).slice(0,30).map(x=>x.station);
}
app.get("/api/commuter/:rail/stations",async(req,res)=>{
 try{
  const key=req.params.rail.toLowerCase();if(!COMMUTER_RAIL[key])return res.status(404).json({status:"error",message:"Transit system not found.",stations:[]});
  const data=await loadCommuterRail(key),q=normalizeStationSearch(req.query.q),stations=q.length<2?[]:commuterStationMatches(data.stations,req.query.q);
  res.json({status:"ok",rail:COMMUTER_RAIL[key].name,count:stations.length,stations:stations.map(({id,name,latitude,longitude,routes})=>({id,name,latitude,longitude,routes}))});
 }catch(error){res.status(502).json({status:"error",message:error.message,stations:[]});}
});
app.get("/api/commuter/:rail/stations/:id/arrivals",async(req,res)=>{
 try{
  const key=req.params.rail.toLowerCase(),config=COMMUTER_RAIL[key];if(!config)return res.status(404).json({status:"error",message:"Transit system not found.",arrivals:[]});
  const directory=await loadCommuterRail(key),station=directory.stations.find(s=>s.id===req.params.id);
  if(!station)return res.status(404).json({status:"error",message:"Station not found.",arrivals:[]});
  let live,mode=config.mode,arrivals=[];
  if(mode==="schedule"){
   const nowParts=gtfsLocalDateParts(),today=gtfsServiceDate(nowParts),yesterdayDate=new Date(Date.UTC(Number(nowParts.year),Number(nowParts.month)-1,Number(nowParts.day)-1,12)),yesterday=String(yesterdayDate.getUTCFullYear())+String(yesterdayDate.getUTCMonth()+1).padStart(2,"0")+String(yesterdayDate.getUTCDate()).padStart(2,"0"),serviceDates=[yesterday,today];
   const now=Date.now(),ids=new Set(station.stopIds);
   for(const date of serviceDates){
    const dateParts=gtfsDatePartsFromYmd(date);
    for(const stopId of ids)for(const item of directory.timesByStop.get(stopId)||[]){
     const info=directory.tripInfo.get(item.tripId);if(!info||!gtfsServiceActive(info.serviceId,dateParts,directory.calendar,directory.exceptions))continue;
     const iso=gtfsDateTime(date,item.departure),time=new Date(iso).getTime();if(time<now-60000||time>now+12*60*60*1000)continue;
     arrivals.push({stopId,track:directory.stopById.get(stopId)?.platform_code||"",route:info.route,routeColor:info.routeColor,textColor:info.textColor,headsign:info.headsign,arrivalTime:iso,minutes:Math.max(0,Math.round((time-now)/60000)),delaySeconds:null,tripId:item.tripId});
    }
   }
   arrivals.sort((a,b)=>new Date(a.arrivalTime)-new Date(b.arrivalTime));arrivals=arrivals.slice(0,30);
   live={arrivals,updatedAt:new Date().toISOString()};
  }else{
   live=await getCommuterRailLive(key);
   arrivals=live.arrivals.filter(a=>station.stopIds.includes(a.stopId)&&a.arrivalTime&&new Date(a.arrivalTime).getTime()>=Date.now()-60000)
    .map(a=>({...a,minutes:Math.max(0,Math.round((new Date(a.arrivalTime).getTime()-Date.now())/60000))}))
    .sort((a,b)=>new Date(a.arrivalTime)-new Date(b.arrivalTime)).slice(0,30);
  }
  res.json({status:"ok",rail:config.name,mode,station:{id:station.id,name:station.name},arrivals,updatedAt:live.updatedAt});
 }catch(error){res.status(502).json({status:"error",message:error.message,arrivals:[]});}
});


// ---- JF Transit Live additions: station deep links/SEO, sitemap, aggregate analytics ----
const fs = require("fs");
const analytics = { startedAt: new Date().toISOString(), events: {}, stations: {}, supportClicks: {} };
function bump(map, key) {
  if (!key || typeof key !== "string") return;
  const clean = key.slice(0, 80);
  if (Object.keys(map).length > 500 && !(clean in map)) return;
  map[clean] = (map[clean] || 0) + 1;
}
// Suggestions box: accept instantly, forward to John's inbox in the
// background (the mail service can take a minute; visitors should not wait).
const suggestHits = new Map();
app.post("/api/suggest", (req, res) => {
  try {
    const body = req.body || {};
    if (body.website) return res.json({ status: "ok" }); // honeypot
    const message = String(body.message || "").trim().slice(0, 1000);
    const name = String(body.name || "").trim().slice(0, 60) || "JF Transit Live visitor";
    if (!message) return res.status(400).json({ status: "error", error: "empty" });
    const ip = String(req.headers["x-forwarded-for"] || req.ip || "unknown").split(",")[0].trim();
    const now = Date.now();
    const hits = (suggestHits.get(ip) || []).filter((t) => now - t < 3600000);
    if (hits.length >= 5) return res.status(429).json({ status: "error", error: "rate_limited" });
    hits.push(now); suggestHits.set(ip, hits);
    bump(analytics.events, "suggestion_sent");
    res.json({ status: "ok" });
    const payload = JSON.stringify({
      name, message,
      _subject: "JF Transit Live suggestion",
      _template: "table", _captcha: "false",
    });
    const forward = (attempt) => {
      const ctrl = new AbortController();
      const timer = setTimeout(() => ctrl.abort(), 120000);
      fetch("https://formsubmit.co/ajax/c9d55b7e139ca82cec7942749eeb5f37", {
        method: "POST",
        headers: { "Content-Type": "application/json", Accept: "application/json" },
        body: payload, signal: ctrl.signal,
      }).then((r) => r.json().catch(() => ({})))
        .then((d) => { console.log("suggestion forward:", d && d.success, d && d.message); })
        .catch((e) => {
          console.log("suggestion forward failed:", e && e.message);
          if (attempt < 1) setTimeout(() => forward(attempt + 1), 15000);
        })
        .finally(() => clearTimeout(timer));
    };
    forward(0);
  } catch (e) { res.status(400).json({ status: "error" }); }
});

app.post("/api/track", (req, res) => {
  try {
    const body = req.body || {};
    const event = String(body.event || "").slice(0, 40);
    if (!/^[a-z_]+$/.test(event)) return res.status(400).json({ status: "error" });
    bump(analytics.events, event);
    if (event === "station_view" || event === "favorite_open") bump(analytics.stations, String(body.stationName || body.stationId || ""));
    if (event === "support_click") bump(analytics.supportClicks, String(body.link || ""));
    res.json({ status: "ok" });
  } catch (e) { res.status(400).json({ status: "error" }); }
});
app.get("/api/stats", (_req, res) => {
  const top = map => Object.entries(map).sort((a, b) => b[1] - a[1]).slice(0, 25).map(([name, count]) => ({ name, count }));
  res.json({
    status: "ok", note: "Aggregate counts since last server restart. No cookies or personal data collected.",
    startedAt: analytics.startedAt, events: analytics.events,
    topStations: top(analytics.stations), supportClicks: analytics.supportClicks
  });
});
app.get("/api/stations/:id", async (req, res) => {
  try {
    const stations = await loadStations();
    const station = stations.find(s => s.id === req.params.id);
    if (!station) return res.status(404).json({ status: "error", message: "Station not found." });
    res.json({ status: "ok", station: { id: station.id, name: station.name, latitude: station.latitude, longitude: station.longitude, routes: station.routes || [] } });
  } catch (error) { res.status(502).json({ status: "error", message: error.message }); }
});
function escapeHtml(value) {
  return String(value || "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}
let indexHtmlCache = null;
app.get("/station/:id", async (req, res) => {
  try {
    if (!indexHtmlCache) indexHtmlCache = fs.readFileSync(path.join(__dirname, "public", "index.html"), "utf8");
    let page = indexHtmlCache;
    try {
      const stations = await loadStations();
      const station = stations.find(s => s.id === req.params.id);
      if (station) {
        const routes = (station.routes || []).join(", ");
        const title = escapeHtml(station.name) + " Station — Live Train Arrivals | JF Transit Live";
        const desc = "Next trains at " + escapeHtml(station.name) + " station" + (routes ? " (" + escapeHtml(routes) + " trains)" : "") + ". Live NYC subway arrivals and service alerts from JF Transit Live.";
        page = page
          .replace(/<title>[^<]*<\/title>/, "<title>" + title + "</title>")
          .replace(/(<meta name="description" content=")[^"]*(")/, "$1" + desc + "$2")
          .replace(/(<meta property="og:title" content=")[^"]*(")/, "$1" + title + "$2")
          .replace(/(<meta property="og:description" content=")[^"]*(")/, "$1" + desc + "$2");
      }
    } catch (e) { /* serve generic page if station directory is unavailable */ }
    res.type("html").send(page);
  } catch (error) { res.sendFile(path.join(__dirname, "public", "index.html")); }
});
app.get("/robots.txt", (req, res) => {
  res.type("text/plain").send("User-agent: *\nAllow: /\nSitemap: " + req.protocol + "://" + req.get("host") + "/sitemap.xml\n");
});
app.get("/sitemap.xml", async (req, res) => {
  try {
    const stations = await loadStations();
    const base = req.protocol + "://" + req.get("host");
    const urls = [base + "/", ...stations.map(s => base + "/station/" + encodeURIComponent(s.id))];
    const xml = '<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n' +
      urls.map(u => "<url><loc>" + escapeHtml(u) + "</loc><changefreq>daily</changefreq></url>").join("\n") + "\n</urlset>\n";
    res.type("application/xml").send(xml);
  } catch (error) { res.status(502).type("text/plain").send("Sitemap unavailable"); }
});

app.get("*", (_req, res) => res.sendFile(path.join(__dirname, "public", "index.html")));
app.listen(PORT, () => {
  console.log("JF Transit Live listening on port " + PORT);
  loadStations().catch(error => console.error("Station directory preload failed:", error.message));
});
