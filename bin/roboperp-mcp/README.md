# Local gateway transport (synthetic demo only)

The gateway is incomplete and is not qualified for real data or trading. The `serve` command advertises no tools. The explicit `serve-demo` profile exposes only `instances_list`, `capabilities_get`, `bot_live` and `bot_health` for one configured synthetic instance, through the experimental read-only IPC channel. It has no writes, supervisor, jobs, production instance discovery, or per-user authorization. The demo registry lists only the configured opaque instance and does not claim that its runtime is reachable. Do not treat it as the read-only release described in `docs/MCP-PLAN.md`.

Linux only. In the default demo, the operator supplies absolute socket paths inside existing directories owned by the process's effective UID, with no group or other permissions (normally mode `0700`). Server and client verify the Unix peer's effective UID; sockets are created with mode `0600`. The servers refuse to replace existing paths. After stopping a server, the operator must remove its stale socket from the private directory before restarting it. Never remove a path while a server might still own it.

For synthetic data only, start the paper bot without a provider, persistent state, MongoDB, or external audit. Its `started` event reports the opaque listener generation in `mcpDemo.generation`:

```sh
roboperp-bot --mode paper --clock event --listen 127.0.0.1:0 \
  --mcp-demo-socket /path/to/private-directory/bot.sock --mcp-demo-instance demo
```

Send a synthetic paper `start` event to the bot's stdin and keep that stdin open. Start the gateway with the reported generation and configure the MCP client to launch `connect`:

```sh
roboperp-mcp serve-demo /path/to/private-directory/gateway.sock \
  /path/to/private-directory/bot.sock demo GENERATION
roboperp-mcp connect /path/to/private-directory/gateway.sock
```

The instance argument is mandatory on instance-specific tool calls. `instances_list` returns the one configured synthetic instance, with unverified mode, provider, network, market and availability represented as unknown. Results are filtered and typed; unavailable runtime data is reported as an error or `unknown`. A revision identifies only the returned observation and is not a concurrency token for settings or writes. The gateway rejects a response from a different instance or generation and rejects stale or malformed responses. Stopping a client closes its connection, not the gateway or bot. A listener failure does not prevent the bot from starting; `mcpDemo.status` reports whether it was available.

For an experimental synthetic-only demo with separate UIDs, the operator must provision two setgid directories, each owned by its respective service UID, with mode `02710` and the designated shared group. The bot-side group must allow the gateway to traverse the bot socket directory; the gateway-side group must allow the agent to traverse the gateway socket directory. The resulting sockets use mode `0660`. The bot accepts only the configured gateway UID, and the gateway accepts only the configured agent UID. The connector also verifies the gateway owner UID, and the gateway verifies the bot owner UID.

```sh
roboperp-bot --mode paper --clock event --listen 127.0.0.1:0 \
  --mcp-demo-socket /path/to/bot-directory/bot.sock --mcp-demo-instance demo \
  --mcp-demo-gateway-uid GATEWAY_UID --mcp-demo-socket-gid BOT_SOCKET_GID
roboperp-mcp serve-demo-isolated /path/to/gateway-directory/gateway.sock \
  /path/to/bot-directory/bot.sock demo GENERATION AGENT_UID GATEWAY_SOCKET_GID BOT_UID BOT_SOCKET_GID
roboperp-mcp connect-isolated-demo /path/to/gateway-directory/gateway.sock GATEWAY_UID GATEWAY_SOCKET_GID
```

A separate research-only synthetic profile, `serve-research-demo SOCKET`, exposes just the compiled, read-only `risk_contract` metadata. It has no runtime access. The experimental durable operation ledger is not connected to any tool and does not authorize or execute writes.

Tests exercise the isolated permission rules and rejection of an unexpected UID, but have not run with three actual distinct UIDs in this environment. Stale-socket handling, policy lifecycle, complete response size limits, isolation from HTTP and credentials, full read-only integration, and production acceptance scenarios remain open. No remote transport is enabled.
