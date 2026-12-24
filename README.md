# Arka Boxing server

Room + relay server for Arka Boxing. It pairs two players by a 6-letter code and forwards their messages.
It does not run the game and stores nothing.

## Main version: Cloudflare Workers (free, no sleeping)
- `src/index.js` + `wrangler.toml` - one Durable Object per room.
- Deploy: Cloudflare dashboard > Workers & Pages > Create > Import a repository > pick this repo > Deploy.
- Local test:  `npm install`  then  `npm run dev`  (runs on ws://127.0.0.1:8787)  and in another window  `node test-cf.js ws://127.0.0.1:8787`

## Optional: plain Node.js version
- `server.js` does the same thing for any host that runs Node (`npm start`). Local: `DEV=1 node server.js`, tests: `DEV=1 node test.js`.

Game address format: `wss://<your-worker>.workers.dev`
