

## In this Intent

You do not need a clone of `intent-hq/intent-apps` or its npm CLI:

- Scaffold a bundle from a template into the workspace with
  `ws.appLibrary.scaffold({ path: "apps/<id>", id: "<id>", name: "<Name>", template: "quick-call" })`
  (`template` is `quick-call` or `repo-glance`). It writes the template, its
  `intent-sdk/` and a manifest with your `id` and `name`, and refuses a folder
  that is not empty.
- The same files are next to this skill: `templates/<template>/` (without the SDK),
  `intent-sdk/` and `schema/intent-app.schema.json`.
- Validate with `ws.appLibrary.install({ path, dryRun: true })` instead of
  `intent-apps validate`; it returns the same `invalid-manifest` errors and the
  `risk` tier.
