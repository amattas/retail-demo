import { render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';

const FILE = vi.hoisted(() => ({
  schema_version: 1, store_type: 'custom-home-depot', display_name: 'Home Depot', seed: 67,
  stores: [
    { id: 1, code: 'S000001', name: 'Watertown, NY (S000001)', traffic: 0.99 },
    { id: 2, code: 'S000002', name: 'Watertown, NY (S000002)', traffic: 1.49 },
  ],
  products: [
    {
      id: 1191, name: 'Galvanized Washers', brand: 'Everbolt Plus', supplier: 'Everbolt Plus Co.',
      department: 'Hardware & Fasteners', category: 'Fasteners', subcategory: 'Washers',
      priceCents: 149, costCents: 82, dailyUnits: 11, availability: 97,
    },
    {
      id: 198, name: 'Professional Screwdriver Set', brand: 'Ridjid Pro', supplier: 'Ridjid Pro Co.',
      department: 'Tools', category: 'Hand Tools', subcategory: 'Screwdrivers',
      priceCents: 649, costCents: 422, dailyUnits: 6, availability: 96,
    },
  ],
}));

vi.mock('@/data/bundledCatalog', () => ({ BUNDLED_CATALOG: { './catalog.json': FILE } }));
vi.mock('@/services/rayfinClient', () => ({
  isLocalBackend: () => true,
  getRayfinClient: vi.fn(),
}));

import { CATALOG, CATEGORIES, DEFAULT_FILTERS, STORES, SUPPLIERS, validateFilters } from '@/data/merchandising';
import { AuthProvider } from '@/hooks/AuthContext';
import { MerchandisingPage } from '@/pages/MerchandisingPage';
import type { IAuthService } from '@/services/IAuthService';
import { resetWorkspaceStore, saveScenario } from '@/services/workspaces';

const planner = { id: 'planner-sub', email: 'planner@contoso.com', name: 'Planner' };
const auth: IAuthService = {
  fabricAuthEnabled: false,
  signIn: async () => planner,
  signOut: async () => {},
  getCurrentUser: async () => planner,
  initEmbeddedAuth: async () => null,
};

describe('a deployed app with its environment catalog', () => {
  beforeEach(() => resetWorkspaceStore());

  it('filters by the deployment departments, suppliers and stores only', () => {
    expect(CATALOG).toMatchObject({ source: 'deployment', layout: 'Home Depot' });
    expect(CATEGORIES).toEqual(['Hardware & Fasteners', 'Tools']);
    expect(SUPPLIERS).toEqual(['Everbolt Plus Co.', 'Ridjid Pro Co.']);
    expect(STORES.map((store) => store.id)).toEqual([1, 2]);
    expect(validateFilters({ ...DEFAULT_FILTERS, category: 'Tools', store: '2' })).toEqual([]);
    expect(validateFilters({ ...DEFAULT_FILTERS, category: 'Home', store: '3' })).toHaveLength(2);
  });

  it('saves promotion scenarios only for the deployment products and stores', async () => {
    const scenario = {
      name: 'Washer event', product_id: 1191, product_name: 'Galvanized Washers',
      store_id: 2, store_name: 'Watertown, NY (S000002)', baseline_units: 150,
      unit_price_cents: 149, unit_cost_cents: 82, discount_percent: 10, uplift_percent: 20,
      start_date: new Date('2026-11-01T00:00:00Z'), end_date: new Date('2026-11-14T00:00:00Z'),
    };
    await expect(saveScenario(scenario, planner)).resolves.toMatchObject({ product_id: 1191 });
    await expect(saveScenario({ ...scenario, product_id: 101, product_name: 'Sample storage bin' }, planner))
      .rejects.toThrow(/product from the catalog/);
    await expect(saveScenario({ ...scenario, store_id: 1, store_name: 'Sample Store 1' }, planner))
      .rejects.toThrow(/store from the catalog/);
  });

  it('shows the deployment products and names their source', async () => {
    render(<AuthProvider authService={auth}><MemoryRouter><MerchandisingPage /></MemoryRouter></AuthProvider>);

    expect(await screen.findByText('Galvanized Washers')).toBeInTheDocument();
    expect(screen.getByText('Professional Screwdriver Set')).toBeInTheDocument();
    expect(screen.queryByText(/Sample storage bin/)).toBeNull();
    expect(screen.getByText(/Home Depot catalog; sales and stock figures are simulated/)).toBeInTheDocument();
  });
});
