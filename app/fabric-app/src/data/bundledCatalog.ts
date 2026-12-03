// Deploy staging adds src/data/catalog.json with the environment's stores and
// products (retail_setup.app_catalog); the source tree has none, so the glob is
// empty and the sample catalog shows (design preview and tests).
export const BUNDLED_CATALOG: Record<string, unknown> = import.meta.glob<unknown>('./catalog.json', {
  eager: true,
  import: 'default',
});
