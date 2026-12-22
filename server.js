const express = require("express");
const path = require("path");

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

app.get("/api/health", (_req, res) => {
  res.json({
    status: "ok",
    service: "JF Transit Live",
    timestamp: new Date().toISOString()
  });
});

// This endpoint is the integration point for verified MTA GTFS-RT feeds.
// Do not label trains as live until feed fetching and protobuf decoding
// are configured and tested in the deployed environment.
app.get("/api/live", (_req, res) => {
  res.json({
    status: "not_connected",
    message: "Live vehicle feeds are not connected yet.",
    vehicles: [],
    updatedAt: null
  });
});

app.get("/api/alerts", (_req, res) => {
  res.json({
    status: "not_connected",
    message: "MTA service-alert feed integration is not connected yet.",
    alerts: [],
    updatedAt: null
  });
});

app.get("/api/feeds", (_req, res) => {
  res.json({
    service: "JF Transit Live",
    feeds: [],
    note: "Feed endpoints will be added after the MTA source integration is verified."
  });
});

app.get("*", (_req, res) => {
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

app.listen(PORT, () => {
  console.log(`JF Transit Live listening on port ${PORT}`);
});