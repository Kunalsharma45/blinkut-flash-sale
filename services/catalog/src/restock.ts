export interface SalesVelocityRow {
  store_id: string;
  product_id: string;
  name: string;
  available: number;
  sold_in_window: number;
  version: string;
  updated_at: Date;
}

export type RestockUrgency = 'stockout' | 'critical' | 'warning' | 'healthy';

export interface RestockSuggestion {
  store_id: string;
  product_id: string;
  name: string;
  available: number;
  sold_in_window: number;
  sales_per_minute: number;
  minutes_to_stockout: number;
  suggested_qty: number;
  urgency: RestockUrgency;
  version: number;
  updated_at: string;
}

export interface RestockSuggestionsResponse {
  window_minutes: number;
  target_cover_minutes: number;
  generated_at: string;
  suggestions: RestockSuggestion[];
}

export function computeRestockSuggestions(
  rows: readonly SalesVelocityRow[],
  options: { windowMinutes: number; targetCoverMinutes: number; limit?: number },
): RestockSuggestionsResponse {
  const windowMinutes = Math.max(1, options.windowMinutes);
  const targetCoverMinutes = Math.max(1, options.targetCoverMinutes);
  const limit = Math.max(1, options.limit ?? 100);

  const suggestions: RestockSuggestion[] = [];
  for (const row of rows) {
    const sold = Number(row.sold_in_window);
    if (!Number.isFinite(sold) || sold <= 0) {
      continue;
    }
    const velocity = sold / windowMinutes;
    const minutesToStockout =
      row.available <= 0 ? 0 : Number((row.available / velocity).toFixed(1));
    const suggestedQty = Math.max(0, Math.ceil(velocity * targetCoverMinutes - row.available));

    let urgency: RestockUrgency;
    if (row.available <= 0) {
      urgency = 'stockout';
    } else if (minutesToStockout <= 15) {
      urgency = 'critical';
    } else if (minutesToStockout <= 60) {
      urgency = 'warning';
    } else {
      urgency = 'healthy';
    }

    suggestions.push({
      store_id: row.store_id,
      product_id: row.product_id,
      name: row.name,
      available: row.available,
      sold_in_window: sold,
      sales_per_minute: Number(velocity.toFixed(3)),
      minutes_to_stockout: minutesToStockout,
      suggested_qty: suggestedQty,
      urgency,
      version: Number(row.version),
      updated_at: row.updated_at.toISOString(),
    });
  }

  suggestions.sort((a, b) => {
    if (a.minutes_to_stockout !== b.minutes_to_stockout) {
      return a.minutes_to_stockout - b.minutes_to_stockout;
    }
    if (a.sales_per_minute !== b.sales_per_minute) {
      return b.sales_per_minute - a.sales_per_minute;
    }
    const storeCmp = a.store_id.localeCompare(b.store_id);
    return storeCmp !== 0 ? storeCmp : a.product_id.localeCompare(b.product_id);
  });

  return {
    window_minutes: windowMinutes,
    target_cover_minutes: targetCoverMinutes,
    generated_at: new Date().toISOString(),
    suggestions: suggestions.slice(0, limit),
  };
}
