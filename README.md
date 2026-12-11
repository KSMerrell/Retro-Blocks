# RetroBlox+

Run: `node server.js`, then open http://localhost:3000. No dependencies, Node 18+.

To keep accounts across restarts on a free host, set `UPSTASH_REDIS_REST_URL` and `UPSTASH_REDIS_REST_TOKEN`
(free database at upstash.com). Without them, data is saved to a local file that free hosts wipe.

Known limits: tokens and items are decided by the player's browser, there is no password reset, and no moderation tools.
