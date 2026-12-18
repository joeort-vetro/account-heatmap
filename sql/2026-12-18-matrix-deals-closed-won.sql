-- matrix_deals holds open and closed-won deals, told apart by status.
-- Additive: existing rows become status = 'open', and the previous pull and pages keep working.
alter table public.matrix_deals
  add column if not exists status text not null default 'open',
  add column if not exists motion text,
  add column if not exists deal_type text,
  add column if not exists company_id text,
  add column if not exists company_name text,
  add column if not exists is_us boolean,
  add column if not exists state_code text,
  add column if not exists country text,
  add column if not exists market text,
  add column if not exists sub_vertical text,
  add column if not exists owner_active boolean;

alter table public.matrix_deals
  add constraint matrix_deals_status_check check (status in ('open', 'closed_won')),
  add constraint matrix_deals_motion_check check (motion in ('new_logo', 'expansion'));
