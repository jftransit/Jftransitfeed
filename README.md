# JF Transit Live

A mobile-first NYC transit dashboard for JF Transit.

## Run locally

- Install Node.js 18 or newer.
- Run `npm install`.
- Run `npm start`.
- Open `http://localhost:3000`.

## Deploy

Create a Render Web Service from this repository. Use `npm install` as the build command and `npm start` as the start command. The app listens on the `PORT` environment variable.

## Current scope

The first version provides the JF Transit Live dashboard shell, health endpoint, and API structure. Live vehicle positions and alerts will be connected and verified as the feed integration is configured. Physical subway car numbers are not included in standard MTA vehicle-position data and require a separately maintained fleet database.
