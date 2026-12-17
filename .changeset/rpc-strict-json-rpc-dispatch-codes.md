---
"effect": patch
---

Answer requests that `RpcServer` rejects in strict JSON-RPC mode with `-32601` Method not found, `-32602` Invalid params or `-32600` Invalid Request, instead of `-32603`.
