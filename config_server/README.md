# config-server

Minimal in-memory service registry for the lab.

## Endpoints

- `POST /register {name, host, port}` — register an instance (idempotent).
- `DELETE /register {name, host, port}` — unregister.
- `GET /services/{name}` — return registered instances or 404.
- `GET /services` — dump full registry.
