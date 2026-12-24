# Arka Boxing server

A small Node.js WebSocket server. It creates rooms, pairs two players with a 6-letter code and relays their messages.
It does not run the game and stores nothing on disk.

## Run on your computer
    npm install
    npm run dev        # starts on ws://localhost:8080 (DEV mode: allows pages opened from a file)
    npm test           # runs the automatic server tests

## Settings (Render > Environment, all optional)
- ALLOWED_ORIGINS : extra allowed game addresses, comma separated (itch.io is already allowed)
- GRACE_MS        : how long a dropped player keeps their seat (default 30000)
- MAX_ROOMS       : maximum rooms at once (default 200)

Health check: GET /health returns "ok".
