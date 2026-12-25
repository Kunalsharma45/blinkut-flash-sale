import { describe, expect, it } from 'vitest';
import { computeRestockSuggestions, type SalesVelocityRow } from '../../src/restock.js';

describe('Restock suggestions velocity calculation', () => {
  it('computes sales velocity per minute, minutes to stock-out, suggested qty, and urgency ordering', () => {
    const rows: SalesVelocityRow[] = [
      {
        store_id: 'store-001',
        product_id: 'prod-healthy',
        name: 'Slow Item',
        available: 500,
        sold_in_window: 60, // 1/min -> 500 min left
        version: '5',
        updated_at: new Date('2026-12-25T10:00:00.000Z'),
      },
      {
        store_id: 'store-001',
        product_id: 'prod-stockout',
        name: 'Empty Hot Item',
        available: 0,
        sold_in_window: 120, // 2/min -> 0 min left, suggest 120 for 60m cover
        version: '9',
        updated_at: new Date('2026-12-25T10:00:00.000Z'),
      },
      {
        store_id: 'store-001',
        product_id: 'prod-critical',
        name: 'Fast Item',
        available: 30,
        sold_in_window: 180, // 3/min -> 10 min left, suggest ceil(3*60 - 30) = 150
        version: '12',
        updated_at: new Date('2026-12-25T10:00:00.000Z'),
      },
      {
        store_id: 'store-001',
        product_id: 'prod-warning',
        name: 'Medium Item',
        available: 100,
        sold_in_window: 180, // 3/min -> 33.33 min left, suggest ceil(180 - 100) = 80
        version: '7',
        updated_at: new Date('2026-12-25T10:00:00.000Z'),
      },
      {
        store_id: 'store-001',
        product_id: 'prod-no-sales',
        name: 'Idle Item',
        available: 10,
        sold_in_window: 0,
        version: '1',
        updated_at: new Date('2026-12-25T10:00:00.000Z'),
      },
    ];

    const result = computeRestockSuggestions(rows, {
      windowMinutes: 60,
      targetCoverMinutes: 60,
    });

    expect(result.window_minutes).toBe(60);
    expect(result.target_cover_minutes).toBe(60);
    expect(result.suggestions.map((s) => s.product_id)).toEqual([
      'prod-stockout',
      'prod-critical',
      'prod-warning',
      'prod-healthy',
    ]);
    expect(result.suggestions[0]).toMatchObject({
      available: 0,
      sold_in_window: 120,
      sales_per_minute: 2,
      minutes_to_stockout: 0,
      suggested_qty: 120,
      urgency: 'stockout',
    });
    expect(result.suggestions[1]).toMatchObject({
      available: 30,
      sales_per_minute: 3,
      minutes_to_stockout: 10,
      suggested_qty: 150,
      urgency: 'critical',
    });
    expect(result.suggestions[2]).toMatchObject({
      available: 100,
      sales_per_minute: 3,
      minutes_to_stockout: 33.3,
      suggested_qty: 80,
      urgency: 'warning',
    });
    expect(result.suggestions[3]).toMatchObject({
      available: 500,
      sales_per_minute: 1,
      minutes_to_stockout: 500,
      suggested_qty: 0,
      urgency: 'healthy',
    });
  });

  it('returns empty suggestions when no confirmed sales occurred in the window', () => {
    const result = computeRestockSuggestions([], { windowMinutes: 30, targetCoverMinutes: 45 });
    expect(result.suggestions).toEqual([]);
    expect(result.window_minutes).toBe(30);
    expect(result.target_cover_minutes).toBe(45);
  });
});
