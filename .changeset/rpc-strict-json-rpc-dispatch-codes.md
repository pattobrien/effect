---
"effect": patch
---

Answer requests that `RpcServer` rejects in strict JSON-RPC mode with `-32601`, `-32602` or `-32600` instead of `-32603`, and handler defects under the id of their request.
