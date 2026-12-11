# G Guide

G Guide collects broadcast DSM-CC carousels from the tuner, decodes their
assets and programme associations, and makes them available through the web
API. Collection shares tuner resources with existing EPG and playback jobs;
stored assets and their associations survive a restart and can be cleared
without deleting EPG history.

Enable G Guide by configuring a writable existing cache directory:

```yaml
gguide:
  cache-dir: /var/lib/mirakc/gguide
  auto: true
  duration-seconds: 1800
  max-storage-bytes: 268435456
```

Automatic collection uses the broadcast reception windows and yields the
tuner to foreground viewing. `auto: false` leaves manual collection available.
While a terrestrial TS is being viewed or recorded, G Guide also observes its
broadcast data without reserving another tuner or delaying the stream.

The API exposes `GET` and `PUT /api/gguide` for status and the enabled flag,
`DELETE /api/gguide` to clear saved materials, `GET /api/gguide/assets`,
`GET /api/gguide/assets/{id}`, and `GET /api/gguide/bindings` for collected
data. `POST /api/gguide/collections` starts an asynchronous capture with
`channelType`, `channel`, optional `serviceId`, and optional `durationSeconds`.
