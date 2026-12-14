# Remnawave node-local account rate cap pilot

Base: Xray v26.11.9, commit `676eaf66f8f05d4d558ee7a74b4736623d3feeb9`.

The intervention is scoped to authenticated VLESS accounts on this core process. When `XRAY_ACCOUNT_CAP_SOCKET` is not set, no policy socket is opened and the existing VLESS behavior is unchanged. The Node runner enables the socket only for the opt-in pilot; it must point inside a private directory. Policy entries contain only the numeric account ID, direction limits, revision and expiry. Apply, revoke and capability/status requests go through the Node adapter and the backend's administrator API.

The currently supported rollout configuration is a node whose client-facing inbounds are all VLESS over REALITY with raw/TCP transport. Established connections that started uncapped can complete normally and remain visible in the status count during apply. New capped connections retain Vision framing but cannot use the server-side splice path that bypasses the limiter. XUDP traffic multiplexed inside VLESS is counted against the same account buckets; the limit operates on payload at the Xray connection boundary, not on all wire bytes.

```sh
go test ./proxy/vless/inbound ./testing/scenarios -run '^TestAccountCap'
XRAY_ACCOUNT_CAP_SUSTAINED_TEST=1 go test ./testing/scenarios -run '^TestAccountCapReality$' -v
```

Keep this patch with the Node opt-in image recipe; a stock Xray binary will not enforce a cap.
