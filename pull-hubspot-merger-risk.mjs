// Nightly HubSpot pull for the VETRO Merger Risk page.
// Read-only against HubSpot. Upserts every HubSpot company into Supabase
// mr_companies (id, name, domain, is_customer, props jsonb), then removes rows
// for companies no longer in HubSpot (merged or deleted) and records their ids
// in mr_meta 'companies_removed' so the entity map can flag them.
// Also writes the owner id -> name map to mr_meta 'owners'.
//
// All the rules (owner class, exposure, expected loss) live in the private
// joeort-vetro/revops builder, not here. This file only copies properties.
//
// Env vars (GitHub Actions repo secrets, shared with the other pulls):
//   HUBSPOT_PRIVATE_APP_TOKEN, SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY
// DRY_RUN=<path>: pull from HubSpot and write rows to that JSON file; no Supabase writes.

import { createClient } from "@supabase/supabase-js";
import { writeFileSync } from "node:fs";

const HUBSPOT_TOKEN = process.env.HUBSPOT_PRIVATE_APP_TOKEN;
const SUPABASE_URL = process.env.SUPABASE_URL;
const SERVICE_ROLE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY;
const DRY_RUN = process.env.DRY_RUN;
if (!HUBSPOT_TOKEN || (!DRY_RUN && (!SUPABASE_URL || !SERVICE_ROLE_KEY))) {
  console.error("Missing required env vars: HUBSPOT_PRIVATE_APP_TOKEN, SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY");
  process.exit(1);
}
const supabase = DRY_RUN ? null : createClient(SUPABASE_URL, SERVICE_ROLE_KEY);

// Same property set as the 2026-12-02 customer and contract pulls the builder was written against.
const PROPS = [
  "name", "domain", "hs_additional_domains", "legal_entity", "city", "state", "country",
  "is_customer", "lifecyclestage", "base_customer_status", "base_subscription_level",
  "became_customer", "churn_date", "previous_customer", "hs_current_customer", "createdate", "hs_lastmodifieddate",
  "company_arr__numbers_", "arr_rollup", "platform_arr", "hs_active_contracts_arr", "maxio__local_arr_at_end_of_month__c",
  "market_segment", "sub_vertical__proposed_", "operator_type", "hs_ideal_customer_profile", "passings__manual_",
  "funding_type", "incumbentfms", "otherfms",
  "immediate_parent_company", "managing_portfolio_company", "hs_parent_company_id", "hs_num_child_companies",
  "base_vetro_contract_ends", "base_vetro_contract_begins", "hs_next_renewal_date", "hubspot_owner_id",
  "autorenewal_ineligible", "open_renewal_deals", "network_ownership", "current_contract_billing_terms",
];

async function hs(path) {
  for (let attempt = 0; attempt < 5; attempt++) {
    const r = await fetch("https://api.hubapi.com" + path, { headers: { Authorization: `Bearer ${HUBSPOT_TOKEN}` } });
    if (r.status === 429 || r.status >= 500) { await new Promise((s) => setTimeout(s, 2000 * (attempt + 1))); continue; }
    if (!r.ok) throw new Error(`HubSpot ${r.status} on ${path.split("?")[0]}: ${(await r.text()).slice(0, 300)}`);
    return r.json();
  }
  throw new Error(`HubSpot retries exhausted on ${path.split("?")[0]}`);
}

async function pullCompanies() {
  const out = [];
  let after = "";
  do {
    const j = await hs(`/crm/v3/objects/companies?limit=100&archived=false&properties=${PROPS.join(",")}${after ? `&after=${after}` : ""}`);
    for (const c of j.results) {
      const p = c.properties || {};
      out.push({
        id: c.id,
        name: p.name || null,
        domain: (p.domain || "").toLowerCase() || null,
        is_customer: p.is_customer === "true",
        props: Object.fromEntries(PROPS.map((k) => [k, p[k] ?? null])),
      });
    }
    after = j.paging?.next?.after || "";
  } while (after);
  return out;
}

async function pullOwners() {
  const map = {};
  for (const archived of [false, true]) {
    let after = "";
    do {
      const j = await hs(`/crm/v3/owners?limit=100&archived=${archived}${after ? `&after=${after}` : ""}`);
      for (const o of j.results) map[o.id] = [o.firstName, o.lastName].filter(Boolean).join(" ") || o.email || o.id;
      after = j.paging?.next?.after || "";
    } while (after);
  }
  return map;
}

async function setMeta(key, payload) {
  const { error } = await supabase.from("mr_meta").upsert({ key, payload, updated_at: new Date().toISOString() });
  if (error) throw error;
}

async function main() {
  const started = new Date().toISOString();
  const rows = await pullCompanies();
  const owners = await pullOwners();
  console.log(`Pulled ${rows.length} companies (${rows.filter((r) => r.is_customer).length} customers), ${Object.keys(owners).length} owners`);
  if (DRY_RUN) { writeFileSync(DRY_RUN, JSON.stringify({ rows, owners }, null, 1)); return; }

  const { count: before } = await supabase.from("mr_companies").select("id", { count: "exact", head: true });
  // Guard: a short pull (API trouble) must not wipe the table.
  if (before && rows.length < before * 0.9) throw new Error(`Pull returned ${rows.length} rows vs ${before} stored; refusing to replace`);

  for (let i = 0; i < rows.length; i += 500) {
    const chunk = rows.slice(i, i + 500).map((r) => ({ ...r, last_refreshed: started }));
    const { error } = await supabase.from("mr_companies").upsert(chunk);
    if (error) throw error;
  }
  const { data: gone, error: e1 } = await supabase.from("mr_companies").select("id,name").lt("last_refreshed", started);
  if (e1) throw e1;
  if (gone.length) {
    const { error: e2 } = await supabase.from("mr_companies").delete().lt("last_refreshed", started);
    if (e2) throw e2;
  }
  await setMeta("owners", owners);
  await setMeta("companies_removed", { at: started, rows: gone });
  await setMeta("last_pull", { status: "ok", at: started, companies: rows.length, removed: gone.length });
  console.log(`Upserted ${rows.length}; removed ${gone.length} no longer in HubSpot`);
}

main().catch(async (e) => {
  console.error(e.message || e);
  if (supabase) await supabase.from("mr_meta").upsert({ key: "last_pull", payload: { status: "failed", at: new Date().toISOString(), error: String(e.message || e).slice(0, 500) } });
  process.exit(1);
});
