# SubQ Proxy

A stateless gateway for using SubQ Savant with coding clients and SubQ Snap for
structured decisions. The gateway listens on `127.0.0.1:18081` by default.

| Route | Purpose |
| --- | --- |
| `GET /healthz` | Process health, available without a key |
| `GET /v1/models` | Savant 1.5 when present in the upstream account catalog |
| `POST /v1/chat/completions` | Chat Completions, streaming or JSON |
| `POST /v1/responses` | Stateless Responses adapter, streaming or JSON |
| `POST /v1/systemone` | Snap decisions |
| `POST /mcp` | MCP tool `subq_decide` for Snap |

For generation, use exactly `subq-savant-1.5`. The gateway rejects other model
IDs and aliases before it sends a request upstream. It preserves access errors
and returns an empty catalog when the upstream list omits Savant 1.5.

## Build

The tested build target is x86-64 Linux. Supply a Rust toolchain with edition
2024 support and the [Blood compiler](https://github.com/anomalyco/blood)
(tested with 0.0.24) on `PATH`.

```sh
cargo build --locked --release
```

The binaries are `target/release/subq-proxy` and `target/release/subq-decide`.
For Nix, use `pkgs.callPackage ./subq-proxy { inherit blood; }` with a Blood
compiler derivation. The package installs both binaries and the sample Codex
files under `share/subq-proxy/codex`.

## Run privately

Run `target/release/subq-proxy` on loopback. Choose a credential mode before
connecting a client.

- **Personal use** — With both key-file variables unset, the gateway sends
  the client's bearer token to SubQ as its upstream API key.
- **Shared gateway** — Set both key-file variables. Give clients only the
  separate gateway token. The gateway verifies it and uses the server-held
  SubQ key upstream. Each client with that token can use the upstream account.

| Variable | Default or requirement |
| --- | --- |
| `SUBQ_LISTEN` | `127.0.0.1:18081` |
| `SUBQ_BASE_URL` | `https://api.subq.ai/v1` |
| `SUBQ_API_KEY_FILE` | Protected file containing the upstream SubQ API key |
| `SUBQ_PROXY_KEY_FILE` | Protected file containing a separate high-entropy token of at least 24 bytes |

Keep key files outside this checkout and the Nix store. Restrict each to the
account that reads it. The listener serves plain HTTP. To reach it from another
device, keep the backend on loopback and put a private HTTPS reverse proxy in
front of it. Disable response buffering for event streams. Upstream HTTP is
accepted only on loopback. Redirects are disabled.

Prompts, tools, tool results and Snap inputs are sent to SubQ. The gateway
keeps no conversation database. Chat sets `store` to false unless the caller
explicitly requests storage. Responses requires full history on every request
and rejects stored conversations and background execution.

## Client setup

For Pi or OpenCode use the Chat Completions API with base URL
`http://127.0.0.1:18081/v1`. For Codex use the Responses API. Copy
[`codex/subq-savant.config.toml`](codex/subq-savant.config.toml) and
[`codex/subq-savant.json`](codex/subq-savant.json) outside this checkout.
Replace both absolute path placeholders in your copy of the TOML with the
catalog and token file paths. Use the HTTPS address of your private proxy for
remote clients.

The adapter handles text, function calls, custom tools and tool namespaces.
It requires one completion per request. It requests an event stream from SubQ
even when the client requests a single JSON response, so tool fragments can be
assembled and checked before completion. Retries for HTTP 429 and server errors
stop after five retries. An interrupted stream is reported as a failure.

## Snap decisions

Use `subq-decide` for a single JSON decision. It defaults to
`http://127.0.0.1:18081` and reads the token from
`$XDG_CONFIG_HOME/subq-proxy/api-key` or `~/.config/subq-proxy/api-key`.
Override these with `SUBQ_GATEWAY_URL` (omit `/v1`) and
`SUBQ_GATEWAY_KEY_FILE`. This example sends the test state to SubQ.

```sh
target/release/subq-decide <<'JSON'
{
  "state": "The tests completed successfully.",
  "questions": {
    "passing": {
      "type": "noul",
      "instructions": "Did the tests pass?"
    }
  }
}
JSON
```

The default model is `subq-snap-1.3`. The decision API also accepts
`subq-snap-latest`. Older Snap clients sending the preview name are mapped to
the default. The MCP endpoint accepts bearer-authenticated JSON requests from
non-browser clients.

## Implementation and tests

Blood controls model selection, catalog filtering, request options, schema
translation and Snap validation. Cargo builds this policy as a static library.
The Rust host handles HTTP, TLS, authorization, retries, large message and tool
payloads, and SSE translation. The library does not need network access or
credentials. This split keeps the experimental Blood TLS implementation out of
the request path.

```sh
(cd policy && blood check && blood lint && blood test)
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

The optional client checks use Python 3.11+, a temporary home, local mock
servers and the installed coding clients. They exercise shell tool calls
against a disposable file and check Snap via the CLI and MCP.

```sh
python3 tests/clients.py target/release/subq-proxy --pi-opencode
```

Omit `--pi-opencode` to check only Codex and the Snap CLI.
See the [MIT license](LICENSE).
