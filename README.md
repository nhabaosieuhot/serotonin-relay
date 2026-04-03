# Serotonin Relay

Cloudflare Worker websocket relay for:

- Serotonin controller
- Roblox injected runtime

## Deploy

1. `cd cloudflare-relay`
2. `npm install`
3. `npx wrangler login`
4. `npx wrangler deploy`

After deploy, use:

- `wss://<your-worker>.workers.dev/ws`

And optional health check:

- `https://<your-worker>.workers.dev/health`

## Script setup

Set the Serotonin `WSS URL` field to:

- `wss://<your-worker>.workers.dev/ws`

Both controller and runtime append:

- `clientId=...`
- `role=controller` or `role=runtime`
