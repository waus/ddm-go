# Vendored browser assets

- `web/force-graph.min.js` and `web/force-graph.css`: force-graph 1.52.0,
  https://github.com/vasturiano/force-graph/tree/v1.52.0, MIT license
  in `web/force-graph.LICENSE`.
- Source: https://cdn.jsdelivr.net/npm/force-graph@1.52.0/dist/force-graph.min.js
- Upstream SHA-256: `f59db59ba92ff5a76ed93d7a4d77a703b176260e5d9cd29f4f8eb4f6c369a629`.

The two bundled CSS injection calls are extracted into the external stylesheet
so the assets work with the benchmark's Content Security Policy. Runtime
JavaScript and dependency versions otherwise match the upstream bundle.
