---
"effect": patch
---

Add a `cancellation` option to the JSON-RPC serializations in `RpcSerialization`, to send and receive request cancellation as a notification such as `$/cancel_request` or `notifications/cancelled`.
