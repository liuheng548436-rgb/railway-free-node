# railway-free-node

Node web app for Railway.

- `GET /` returns `ok`
- `GET /ws` (WebSocket upgrade) speaks VLESS over WebSocket (TCP only)
- `GET /sub?token=...` returns a base64-encoded subscription with two nodes

## Environment variables

Set the same values on both Railway services:

| Variable | Meaning |
| --- | --- |
| `UUID` | VLESS user UUID (required) |
| `SUB_TOKEN` | Token required to fetch `/sub` |
| `US_HOST` | US West (California) service public hostname, no scheme |
| `SG_HOST` | Southeast Asia (Singapore) service public hostname, no scheme |
| `PORT` | Set by Railway; defaults to `8080` locally |

Do not commit real `UUID` / `SUB_TOKEN` values to this public repository.
