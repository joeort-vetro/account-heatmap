// Daily HubSpot pull for the VETRO Bookings by State page (bookings.html).
// Wipes and replaces bookings_deals with every closed-won bookings deal, tagged
// with the associated company's state, country and market, then writes
// bookings_meta.last_refresh (status ok|failed).
//
// Built for the CEO's 2026-11-13 ask: historical bookings by state, then by market,
// by market, as the "reality" half of 2027 regional quota setting.
//
// Bookings definitions live in lib/bookings.mjs, shared with pull-hubspot-matrix.mjs.
// Retiring: bookings.html now reads matrix_deals (status = closed_won). This script
// and bookings_deals stay as a fallback until about a week after cutover.
//
// Env vars (GitHub Actions repo secrets, shared with the other pulls):
//   HUBSPOT_PRIVATE_APP_TOKEN, SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY

import { createClient } from "@supabase/supabase-js";
import { chunk, fetchBookings, loadSegmentOverrides } from "./lib/bookings.mjs";

const HUBSPOT_TOKEN = process.env.HUBSPOT_PRIVATE_APP_TOKEN;
const SUPABASE_URL = process.env.SUPABASE_URL;
const SERVICE_ROLE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY;
// DRY_RUN=<path>: pull from HubSpot and write rows to that JSON file; no Supabase writes.
const DRY_RUN = process.env.DRY_RUN;
if (!HUBSPOT_TOKEN || (!DRY_RUN && (!SUPABASE_URL || !SERVICE_ROLE_KEY))) {
  console.error("Missing required env vars: HUBSPOT_PRIVATE_APP_TOKEN, SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY");
  process.exit(1);
}
const supabase = DRY_RUN ? null : createClient(SUPABASE_URL, SERVICE_ROLE_KEY);

async function main() {
  const startedAt = new Date().toISOString();
  const t0 = Date.now();
  const log = (s) => console.log(`[pull-hubspot-bookings] ${s} @ ${Date.now() - t0}ms`);
  try {
    log("start");
    const overrides = await loadSegmentOverrides(supabase);
    const rows = await fetchBookings({ overrides, startedAt, log });

    if (DRY_RUN) {
      const fs = await import("node:fs");
      fs.writeFileSync(DRY_RUN, JSON.stringify(rows));
      console.log(JSON.stringify({ dry_run: DRY_RUN, deals: rows.length }));
      return;
    }
    const { error: delErr } = await supabase.from("bookings_deals").delete().not("hubspot_deal_id", "is", null);
    if (delErr) throw new Error(`delete bookings_deals failed: ${delErr.message}`);
    for (const batch of chunk(rows, 500)) {
      const { error } = await supabase.from("bookings_deals").insert(batch);
      if (error) throw new Error(`insert bookings_deals failed: ${error.message}`);
    }
    log(`bookings_deals_written (${rows.length})`);

    const { error: metaErr } = await supabase.from("bookings_meta").upsert({
      key: "last_refresh",
      payload: {
        timestamp: startedAt, status: "ok", deal_count: rows.length,
        no_company: rows.filter((r) => !r.company_id).length,
        us_no_state: rows.filter((r) => r.is_us && !r.state_code).length,
      },
      updated_at: new Date().toISOString(),
    });
    if (metaErr) throw new Error(`upsert bookings_meta failed: ${metaErr.message}`);
    console.log(JSON.stringify({ ok: true, deals: rows.length, elapsed_ms: Date.now() - t0 }));
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    console.error(`[pull-hubspot-bookings] FAILED: ${message}`);
    if (DRY_RUN) process.exit(1);
    await supabase.from("bookings_meta").upsert({
      key: "last_refresh",
      payload: { timestamp: startedAt, status: "failed", deal_count: 0, error: message },
      updated_at: new Date().toISOString(),
    });
    process.exit(1);
  }
}

main();
