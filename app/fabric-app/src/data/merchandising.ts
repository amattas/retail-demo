import { BUNDLED_CATALOG } from './bundledCatalog';

export interface Product {
  id: number;
  sku: string;
  name: string;
  brand: string;
  /** The product's department (``dim_products.Department``); the app's category filter. */
  category: string;
  supplier: string;
  priceCents: number;
  costCents: number;
  dailyUnits: number;
  availability: number;
}

export interface Store {
  id: number;
  name: string;
  code: string;
  /** Relative store traffic (``dim_stores.daily_traffic_multiplier``). */
  traffic: number;
}

export interface Catalog {
  /** `deployment`: the environment's stores and products; `sample`: the built-in sample. */
  source: 'deployment' | 'sample';
  layout: string;
  stores: Store[];
  products: Product[];
}

function product(
  id: number, name: string, brand: string, category: string, supplier: string,
  priceCents: number, costCents: number, dailyUnits: number, availability: number
): Product {
  return { id, sku: `SKU-${id}`, name, brand, category, supplier, priceCents, costCents, dailyUnits, availability };
}

/**
 * The built-in sample for the design preview and tests only. Deployed apps
 * bundle their environment's catalog instead (see `loadCatalog`).
 */
export const SAMPLE_CATALOG: Catalog = {
  source: 'sample',
  layout: 'Sample catalog',
  stores: [
    { id: 1, name: 'Sample Store 1', code: 'S000001', traffic: 0.94 },
    { id: 2, name: 'Sample Store 2', code: 'S000002', traffic: 1.06 },
    { id: 3, name: 'Sample Store 3', code: 'S000003', traffic: 1.18 },
  ],
  products: [
    product(101, 'Sample storage bin', 'Brand A', 'Home', 'Sample Supplier A', 1299, 702, 9, 97),
    product(102, 'Sample bath towel', 'Brand B', 'Home', 'Sample Supplier B', 1499, 795, 7, 96),
    product(103, 'Sample scented candle', 'Brand A', 'Home', 'Sample Supplier A', 899, 431, 12, 88),
    product(104, 'Sample throw pillow', 'Brand C', 'Home', 'Sample Supplier C', 1999, 1124, 5, 98),
    product(105, 'Sample tape measure', 'Brand D', 'Tools', 'Sample Supplier B', 999, 541, 8, 96),
    product(106, 'Sample work gloves', 'Brand D', 'Tools', 'Sample Supplier B', 749, 362, 11, 99),
    product(107, 'Sample utility knife', 'Brand E', 'Tools', 'Sample Supplier C', 649, 345, 10, 86),
    product(108, 'Sample cordless drill', 'Brand E', 'Tools', 'Sample Supplier C', 7999, 5212, 3, 97),
    product(109, 'Sample USB-C cable', 'Brand F', 'Electronics', 'Sample Supplier A', 1499, 1046, 14, 94),
    product(110, 'Sample power bank', 'Brand F', 'Electronics', 'Sample Supplier A', 2999, 2280, 6, 95),
    product(111, 'Sample smart plug', 'Brand G', 'Electronics', 'Sample Supplier B', 1999, 1427, 8, 98),
    product(112, 'Sample wireless earbuds', 'Brand G', 'Electronics', 'Sample Supplier B', 4999, 3897, 4, 89),
    product(113, 'Sample garden hose', 'Brand H', 'Outdoor', 'Sample Supplier C', 2499, 1398, 4, 99),
    product(114, 'Sample patio string lights', 'Brand H', 'Outdoor', 'Sample Supplier C', 2999, 1630, 3, 87),
    product(115, 'Sample plant pot', 'Brand I', 'Outdoor', 'Sample Supplier A', 1199, 619, 7, 98),
    product(116, 'Sample bird feeder', 'Brand I', 'Outdoor', 'Sample Supplier A', 1799, 973, 4, 97),
  ],
};

const CATALOG_ERROR = 'The bundled catalog (src/data/catalog.json) is invalid';

function positiveInteger(value: unknown, field: string): number {
  if (!Number.isInteger(value) || (value as number) < 1) throw new Error(`${CATALOG_ERROR}: ${field} must be a positive whole number.`);
  return value as number;
}

function text(value: unknown, field: string): string {
  if (typeof value !== 'string' || !value.trim()) throw new Error(`${CATALOG_ERROR}: ${field} must be text.`);
  return value;
}

function records(value: unknown, field: string): Record<string, unknown>[] {
  if (!Array.isArray(value) || !value.length || !value.every((item) => item && typeof item === 'object')) {
    throw new Error(`${CATALOG_ERROR}: ${field} must be a non-empty list.`);
  }
  return value as Record<string, unknown>[];
}

/**
 * The catalog deploy staging writes (`retail_setup.app_catalog`): the
 * environment's `dim_stores` / `dim_products` IDs and names. Throws on a
 * malformed file rather than falling back to the sample.
 */
export function parseCatalog(value: unknown): Catalog {
  if (!value || typeof value !== 'object') throw new Error(`${CATALOG_ERROR}: expected an object.`);
  const file = value as Record<string, unknown>;
  if (file.schema_version !== 1) throw new Error(`${CATALOG_ERROR}: unsupported schema_version.`);
  const stores = records(file.stores, 'stores').map((item, index) => {
    const traffic = item.traffic;
    if (typeof traffic !== 'number' || !(traffic > 0)) throw new Error(`${CATALOG_ERROR}: stores[${index}].traffic must be positive.`);
    return {
      id: positiveInteger(item.id, `stores[${index}].id`), name: text(item.name, `stores[${index}].name`),
      code: text(item.code, `stores[${index}].code`), traffic,
    };
  });
  const products = records(file.products, 'products').map((item, index) => {
    const at = `products[${index}]`;
    const availability = positiveInteger(item.availability, `${at}.availability`);
    if (availability > 100) throw new Error(`${CATALOG_ERROR}: ${at}.availability must be at most 100.`);
    const priceCents = positiveInteger(item.priceCents, `${at}.priceCents`);
    const costCents = positiveInteger(item.costCents, `${at}.costCents`);
    if (costCents >= priceCents) throw new Error(`${CATALOG_ERROR}: ${at} must cost less than its price.`);
    return product(
      positiveInteger(item.id, `${at}.id`), text(item.name, `${at}.name`), text(item.brand, `${at}.brand`),
      text(item.department, `${at}.department`), text(item.supplier, `${at}.supplier`),
      priceCents, costCents, positiveInteger(item.dailyUnits, `${at}.dailyUnits`), availability,
    );
  });
  for (const [field, list] of [['store', stores], ['product', products]] as const) {
    if (new Set(list.map((item) => item.id)).size !== list.length) throw new Error(`${CATALOG_ERROR}: duplicate ${field} IDs.`);
  }
  const layout = typeof file.display_name === 'string' && file.display_name.trim()
    ? file.display_name : text(file.store_type, 'store_type');
  return { source: 'deployment', layout, stores, products };
}

export function loadCatalog(bundled: Record<string, unknown> = BUNDLED_CATALOG): Catalog {
  const [file] = Object.values(bundled);
  return file === undefined ? SAMPLE_CATALOG : parseCatalog(file);
}

export const CATALOG = loadCatalog();
export const STORES: Store[] = CATALOG.stores;
export const PRODUCTS: Product[] = CATALOG.products;

export const CATEGORIES = [...new Set(PRODUCTS.map((item) => item.category))].sort();
export const SUPPLIERS = [...new Set(PRODUCTS.map((item) => item.supplier))].sort();
export const PERIODS = [7, 28, 56, 84];
export type TrendMetric = 'availability' | 'sales' | 'margin';
export type Granularity = 'day' | 'week' | 'fourWeeks';
export interface MerchFilters {
  store: string;
  category: string;
  supplier: string;
  search: string;
  days: number;
}
export const DEFAULT_FILTERS: MerchFilters = {
  store: 'all', category: 'all', supplier: 'all', search: '', days: 28,
};

const DAY = 86_400_000;
export const SAMPLE_AS_OF = new Date(Date.now() - DAY).toISOString().slice(0, 10);

export function validateFilters(filters: MerchFilters): string[] {
  const errors: string[] = [];
  if (filters.store !== 'all' && !STORES.some((store) => String(store.id) === filters.store)) {
    errors.push('Choose a store in the catalog.');
  }
  if (filters.category !== 'all' && !CATEGORIES.includes(filters.category)) errors.push('Unknown category.');
  if (filters.supplier !== 'all' && !SUPPLIERS.includes(filters.supplier)) errors.push('Unknown supplier.');
  if (!PERIODS.includes(filters.days)) errors.push('Choose a supported reporting period.');
  if (filters.search.length > 120) errors.push('Search must be at most 120 characters.');
  return errors;
}

interface Totals {
  units: number;
  salesCents: number;
  profitCents: number;
  available: number;
  observations: number;
}
const emptyTotals = (): Totals => ({ units: 0, salesCents: 0, profitCents: 0, available: 0, observations: 0 });
function add(target: Totals, value: Totals) {
  for (const key of ['units', 'salesCents', 'profitCents', 'available', 'observations'] as const) {
    target[key] += value[key];
  }
}
const rate = (value: Totals) => value.observations ? value.available / value.observations * 100 : null;

function observation(item: Product, store: Store, ordinal: number): Totals {
  const seed = (item.id * 37 + store.id * 19 + ordinal * 13) % 100;
  const available = seed < item.availability;
  const units = available
    ? Math.max(1, Math.round(item.dailyUnits * store.traffic * (0.8 + seed / 200)))
    : 0;
  return {
    units,
    salesCents: units * item.priceCents,
    profitCents: units * (item.priceCents - item.costCents),
    available: Number(available),
    observations: 1,
  };
}

export interface MerchRow extends Product {
  units: number;
  salesCents: number;
  profitCents: number;
  inStockRate: number;
  onHand: number;
  daysCover: number | null;
  status: 'healthy' | 'low' | 'out';
}
export interface TrendPoint {
  date: string;
  previousDate: string;
  current: Totals;
  previous: Totals;
}

export function merchandisingView(filters: MerchFilters, asOf = SAMPLE_AS_OF) {
  const errors = validateFilters(filters);
  if (errors.length) throw new Error(errors.join(' '));
  const end = new Date(`${asOf}T00:00:00Z`).getTime();
  if (!Number.isFinite(end) || new Date(end).toISOString().slice(0, 10) !== asOf) {
    throw new Error('The sample snapshot date is invalid.');
  }
  const query = filters.search.trim().toLowerCase();
  const products = PRODUCTS.filter((item) =>
    (filters.category === 'all' || item.category === filters.category)
    && (filters.supplier === 'all' || item.supplier === filters.supplier)
    && `${item.name} ${item.sku} ${item.brand}`.toLowerCase().includes(query)
  );
  const stores = STORES.filter((store) => filters.store === 'all' || String(store.id) === filters.store);
  const points: TrendPoint[] = Array.from({ length: filters.days }, (_, index) => {
    const date = end - (filters.days - index - 1) * DAY;
    return {
      date: new Date(date).toISOString().slice(0, 10),
      previousDate: new Date(date - filters.days * DAY).toISOString().slice(0, 10),
      current: emptyTotals(), previous: emptyTotals(),
    };
  });
  const rows: MerchRow[] = products.map((item) => {
    const totals = emptyTotals();
    for (const point of points) {
      const ordinal = Math.floor(new Date(`${point.date}T00:00:00Z`).getTime() / DAY);
      for (const store of stores) {
        const current = observation(item, store, ordinal);
        const previous = observation(item, store, ordinal - filters.days);
        add(totals, current);
        add(point.current, current);
        add(point.previous, previous);
      }
    }
    const ordinal = Math.floor(end / DAY);
    const onHand = stores.reduce((sum, store) => {
      const current = observation(item, store, ordinal);
      if (!current.available) return sum;
      // About a quarter of the items run short, so some always need attention.
      const cover = item.id % 4 === 3 ? 2 : 9 + (item.id + store.id) % 9;
      return sum + Math.round(current.units * cover);
    }, 0);
    const daysCover = totals.units ? onHand / (totals.units / filters.days) : null;
    return {
      ...item, units: totals.units, salesCents: totals.salesCents, profitCents: totals.profitCents,
      inStockRate: rate(totals) ?? 0, onHand, daysCover,
      status: onHand === 0 ? 'out' : daysCover !== null && daysCover < 7 ? 'low' : 'healthy',
    };
  });
  const current = emptyTotals();
  const previous = emptyTotals();
  for (const point of points) {
    add(current, point.current);
    add(previous, point.previous);
  }
  return {
    rows,
    points: products.length ? points : [],
    asOf,
    start: points[0].date,
    summary: {
      ...current, previousSalesCents: previous.salesCents, previousProfitCents: previous.profitCents,
      inStockRate: rate(current), previousInStockRate: rate(previous),
      alerts: rows.filter((row) => row.status !== 'healthy').length,
      onHand: rows.reduce((sum, row) => sum + row.onHand, 0),
    },
  };
}

/**
 * One product's row at each store for the period, the store with the least
 * cover first (no sales to measure cover sorts last).
 */
export function stockByStore(
  productId: number, days: number, asOf = SAMPLE_AS_OF
): { store: Store; row: MerchRow }[] {
  return STORES.flatMap((store) => {
    const view = merchandisingView({ ...DEFAULT_FILTERS, store: String(store.id), days }, asOf);
    const row = view.rows.find((item) => item.id === productId);
    return row ? [{ store, row }] : [];
  }).sort((a, b) => (a.row.daysCover ?? Infinity) - (b.row.daysCover ?? Infinity));
}

export function groupTrend(points: TrendPoint[], granularity: Granularity): TrendPoint[] {
  const size = granularity === 'day' ? 1 : granularity === 'week' ? 7 : 28;
  const result: TrendPoint[] = [];
  for (let index = 0; index < points.length; index += size) {
    const point = points[index];
    const grouped = { ...point, current: emptyTotals(), previous: emptyTotals() };
    for (const value of points.slice(index, index + size)) {
      add(grouped.current, value.current);
      add(grouped.previous, value.previous);
    }
    result.push(grouped);
  }
  return result;
}

export function trendValue(point: TrendPoint, metric: TrendMetric, previous = false): number {
  const value = previous ? point.previous : point.current;
  return metric === 'availability' ? (rate(value) ?? 0) : metric === 'sales' ? value.salesCents / 100 : value.profitCents / 100;
}

export const money = (cents: number, compact = false) => new Intl.NumberFormat('en-US', {
  style: 'currency', currency: 'USD', maximumFractionDigits: compact ? 1 : 0,
  ...(compact ? { notation: 'compact' as const } : {}),
}).format(cents / 100);
export const number = (value: number) => new Intl.NumberFormat('en-US', { maximumFractionDigits: 0 }).format(value);
/** Unit prices keep cents; `money` rounds to whole dollars for totals. */
export const price = (cents: number) => new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(cents / 100);
export const shortDate = (value: string) => new Intl.DateTimeFormat('en-US', {
  month: 'short', day: 'numeric', timeZone: 'UTC',
}).format(new Date(`${value.slice(0, 10)}T00:00:00Z`));

export function changeLabel(current: number, previous: number): string {
  if (!previous) return current ? 'No prior-period baseline' : 'No change';
  const change = (current - previous) / previous * 100;
  return `${change >= 0 ? '+' : ''}${change.toFixed(1)}% vs previous period`;
}

export function exportMerchandisingCsv(rows: MerchRow[]): string {
  const escape = (value: string | number) => {
    const text = String(value);
    const safe = /^[=+\-@\t\r]/.test(text) ? `'${text}` : text;
    return `"${safe.replaceAll('"', '""')}"`;
  };
  const data = rows.map((row) => [
    row.sku, row.name, row.category, row.supplier, (row.salesCents / 100).toFixed(2),
    (row.profitCents / 100).toFixed(2), row.inStockRate.toFixed(1), row.onHand,
    row.daysCover?.toFixed(1) ?? '',
  ]);
  return [
    ['SKU', 'Product', 'Category', 'Supplier', 'Sales USD', 'Gross profit USD', 'In-stock %', 'On hand', 'Days cover'],
    ...data,
  ].map((row) => row.map(escape).join(',')).join('\r\n');
}
