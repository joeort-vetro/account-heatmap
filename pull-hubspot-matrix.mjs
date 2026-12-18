// Daily HubSpot pull for the VETRO Pipeline Matrix (stage x age grid).
// Refreshes matrix_deals with one HubSpot snapshot, then writes
// matrix_meta.last_refresh (status ok|failed). Rows are told apart by `status`:
//   open       = open deals in the New Business and Expansion pipelines (the grid).
//   closed_won = bookings, as defined in lib/bookings.mjs (pacing on matrix.html,
//                and all of bookings.html).
// Anything that reads matrix_deals for pipeline must filter status = 'open'.
//
// Ported from the on-demand /vetro-matrix-refresh command (Chief of Staff repo,
// .claude/commands/vetro-matrix-refresh.md) after that command's own build spec
// (context/vetro-build-deal-stage-age-matrix.md) concluded the artifact-db
// backing it couldn't support unattended refresh -- a cloud routine can't get
// the HubSpot token into its sandbox without exposing it in prompt/run logs,
// and a headless local scheduled task has no Artifact tool to write with.
// Runs in this repo, alongside pull-hubspot.mjs (the account heatmap's pull),
// against the same Supabase project (VETRO Account Heatmap) and the same
// HUBSPOT_PRIVATE_APP_TOKEN, writing to separate matrix_deals/matrix_meta
// tables so it doesn't collide with the heatmap's own deals/meta tables
// (which track a different dataset: all deals tied to the 233 ICP-target companies).
//
// Env vars expected (set as GitHub Actions repo secrets, shared with pull-hubspot.mjs):
//   HUBSPOT_PRIVATE_APP_TOKEN
//   SUPABASE_URL
//   SUPABASE_SERVICE_ROLE_KEY

import { createClient } from "@supabase/supabase-js";
import { chunk, fetchBookings, hs, loadSegmentOverrides } from "./lib/bookings.mjs";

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

// Pipeline id -> internal name, and stage id -> {label, order}. Frozen per
// context/vetro-build-deal-stage-age-matrix.md (confirmed live against
// HubSpot's pipelines API 2026-09-08). Deal records reference stages by
// internal stageId, not label, so this mapping is required to filter/display.
const PIPELINES = {
  default: {
    name: "new_business",
    stages: {
      "10117277": { label: "Discovery", order: 1 },
      "986329655": { label: "Demo", order: 2 },
      presentationscheduled: { label: "Evaluation", order: 3 },
      "5010136": { label: "Scoping", order: 4 },
      "13172524": { label: "Negotiation", order: 5 },
      "1071396951": { label: "RevOps Review", order: 6 },
    },
  },
  "732680197": {
    name: "expansion",
    stages: {
      "1067337730": { label: "Discovery", order: 1 },
      "1067329312": { label: "Demo", order: 2 },
      "1067329313": { label: "Evaluation", order: 3 },
      "1067329314": { label: "Scoping", order: 4 },
      "1067329315": { label: "Negotiation", order: 5 },
      "1067329347": { label: "RevOps Review", order: 6 },
    },
  },
};
// hs_manual_forecast_category option value -> label, per VETRO's deal property
// definition (hubspot-audit/properties_deals.json, Chief of Staff repo). Unknown
// values fall back to the raw value so a new option shows up instead of vanishing;
// blank stays null (the page shows it as "Uncategorized").
const FORECAST_CATEGORY_LABELS = {
  COMMIT: "Commit",
  Gut1: "Gut",
  PIPELINE: "Upside",
  OMIT: "Not forecasted",
  CLOSED: "Closed won",
};
const EXCLUDED_STAGE_IDS = ["closedwon", "closedlost", "13172525", "1067329317", "1067329318"];

// Won stage per pipeline, for closed_won rows (pipelines per lib/bookings.mjs).
const WON_STAGE_IDS = { default: "closedwon", "732680197": "1067329317", "5452187": "5452193" };

const AGE_BUCKETS = [
  [45, "0-45"],
  [90, "46-90"],
  [135, "91-135"],
  [180, "136-180"],
  [225, "181-225"],
  [Infinity, "226+"],
];
function ageBucket(days) {
  for (const [max, label] of AGE_BUCKETS) if (days <= max) return label;
  return "226+";
}
function closeQuarter(iso) {
  if (!iso) return null;
  const d = new Date(iso);
  const q = Math.floor(d.getUTCMonth() / 3) + 1;
  return `${d.getUTCFullYear()}-Q${q}`;
}

async function main() {
  const startedAt = new Date().toISOString();
  const t0 = Date.now();
  function log(stage) {
    console.log(`[pull-hubspot-matrix] ${stage} @ ${Date.now() - t0}ms`);
  }

  try {
    log("start");

    // Pull open deals from both pipelines, excluding closed-type stages.
    const deals = [];
    let after;
    do {
      const body = {
        filterGroups: [
          {
            filters: [
              { propertyName: "pipeline", operator: "IN", values: Object.keys(PIPELINES) },
              { propertyName: "dealstage", operator: "NOT_IN", values: EXCLUDED_STAGE_IDS },
            ],
          },
        ],
        properties: ["dealname", "amount", "dealstage", "pipeline", "createdate", "closedate", "hubspot_owner_id", "hs_manual_forecast_category"],
        limit: 100,
      };
      if (after) body.after = after;
      const page = await hs("/crm/v3/objects/deals/search", { method: "POST", body: JSON.stringify(body) });
      deals.push(...page.results);
      after = page.paging?.next?.after;
    } while (after);
    log(`deals_loaded (${deals.length})`);

    const ownersResp = await hs("/crm/v3/owners?limit=200");
    const ownerNames = {};
    for (const o of ownersResp.results ?? []) {
      ownerNames[o.id] = [o.firstName, o.lastName].filter(Boolean).join(" ") || o.email || "Unassigned";
    }

    const now = Date.now();
    const openRows = deals
      .map((d) => {
        const p = d.properties;
        const pipelineDef = PIPELINES[p.pipeline];
        const stageDef = pipelineDef?.stages[p.dealstage];
        if (!pipelineDef || !stageDef) return null; // shouldn't happen given the search filter, but guard against drift
        const createDate = p.createdate || null;
        const ageDays = createDate ? Math.floor((now - new Date(createDate).getTime()) / 86400000) : null;
        return {
          hubspot_deal_id: d.id,
          status: "open",
          deal_name: p.dealname || "(no name)",
          pipeline: pipelineDef.name,
          pipeline_id: p.pipeline,
          stage_id: p.dealstage,
          stage_label: stageDef.label,
          stage_order: stageDef.order,
          amount: p.amount ? Number(p.amount) : 0,
          close_date: p.closedate || null,
          close_quarter: closeQuarter(p.closedate),
          create_date: createDate,
          age_days: ageDays,
          age_bucket: ageDays == null ? null : ageBucket(ageDays),
          owner_name: p.hubspot_owner_id ? ownerNames[p.hubspot_owner_id] || "Unassigned" : "Unassigned",
          owner_id: p.hubspot_owner_id || null,
          forecast_category: p.hs_manual_forecast_category
            ? FORECAST_CATEGORY_LABELS[p.hs_manual_forecast_category] || p.hs_manual_forecast_category
            : null,
          // Bookings-only columns, set explicitly so a deal that moves back from
          // closed won to open does not keep its old values through the upsert.
          motion: null, deal_type: null, company_id: null, company_name: null, is_us: null,
          state_code: null, country: null, market: null, sub_vertical: null, owner_active: null,
          last_refreshed: startedAt,
        };
      })
      .filter(Boolean);

    // Closed-won rows, pulled after the open deals so a deal that closes between
    // the two searches is caught here; its open row is then dropped.
    const overrides = await loadSegmentOverrides(supabase);
    const wonRows = (await fetchBookings({ overrides, startedAt, log })).map(({ close_year, ...b }) => ({
      ...b,
      status: "closed_won",
      // Renewal Pipe mid-contract upsells count as expansion; pipeline_id keeps the real pipe.
      pipeline: b.motion === "new_logo" ? "new_business" : "expansion",
      stage_id: WON_STAGE_IDS[b.pipeline_id],
      stage_label: "Closed Won",
      stage_order: 99,
      close_quarter: closeQuarter(b.close_date),
      create_date: null, age_days: null, age_bucket: null, owner_id: null, forecast_category: null,
    }));
    const wonIds = new Set(wonRows.map((r) => r.hubspot_deal_id));
    const rows = openRows.filter((r) => !wonIds.has(r.hubspot_deal_id)).concat(wonRows);
    const counts = { deal_count: rows.length, open_count: rows.length - wonRows.length, closed_won_count: wonRows.length };

    if (DRY_RUN) {
      const fs = await import("node:fs");
      fs.writeFileSync(DRY_RUN, JSON.stringify(rows));
      console.log(JSON.stringify({ dry_run: DRY_RUN, ...counts }));
      return;
    }
    // An empty side means a broken pull, not an empty business: keep the last good data.
    if (!counts.open_count || !counts.closed_won_count) throw new Error(`refusing to write an empty set: ${JSON.stringify(counts)}`);

    // Upsert the new snapshot, then delete rows it did not touch, so a page load
    // mid-refresh never sees an empty table.
    for (const batch of chunk(rows, 500)) {
      const { error } = await supabase.from("matrix_deals").upsert(batch, { onConflict: "hubspot_deal_id" });
      if (error) throw new Error(`upsert into matrix_deals failed: ${error.message}`);
    }
    const { error: delErr } = await supabase.from("matrix_deals").delete().lt("last_refreshed", startedAt);
    if (delErr) throw new Error(`delete stale matrix_deals failed: ${delErr.message}`);
    log(`matrix_deals_written (${JSON.stringify(counts)})`);

    const pipelinesPulled = Object.keys(PIPELINES);
    const { error: metaErr } = await supabase.from("matrix_meta").upsert({
      key: "last_refresh",
      payload: {
        timestamp: startedAt,
        pipelines_pulled: pipelinesPulled,
        ...counts,
        status: "ok",
      },
      updated_at: new Date().toISOString(),
    });
    if (metaErr) throw new Error(`upsert matrix_meta failed: ${metaErr.message}`);

    console.log(JSON.stringify({ ok: true, ...counts, elapsed_ms: Date.now() - t0 }));
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    console.error(`[pull-hubspot-matrix] FAILED @ ${Date.now() - t0}ms: ${message}`);
    if (DRY_RUN) process.exit(1);
    await supabase.from("matrix_meta").upsert({
      key: "last_refresh",
      payload: { timestamp: startedAt, pipelines_pulled: [], deal_count: 0, status: "failed", error: message },
      updated_at: new Date().toISOString(),
    });
    process.exit(1);
  }
}

main();
