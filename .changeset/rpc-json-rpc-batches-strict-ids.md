---
"effect": patch
---

Add `batches` and `strictIds` options to the JSON-RPC serializations in `RpcSerialization`, to refuse batches and requests whose `id` is not a string or a safe integer.
