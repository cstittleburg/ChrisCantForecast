-- Senior Care CRM — initial schema
-- Draft migration; applied to a Supabase project in Phase 1.

create extension if not exists citext;

-- ---------------------------------------------------------------------------
-- Enums
-- ---------------------------------------------------------------------------

create type facility_status as enum ('prospect', 'active', 'dormant', 'closed');
create type activity_type as enum ('call', 'email', 'meeting', 'site_visit', 'note');
create type activity_direction as enum ('inbound', 'outbound');
create type activity_source as enum ('manual', 'bcc', 'graph');
create type state_entry_status as enum ('none', 'researching', 'target', 'active', 'rejected');

-- ---------------------------------------------------------------------------
-- Shared trigger functions
-- ---------------------------------------------------------------------------

create or replace function set_updated_at()
returns trigger language plpgsql as $$
begin
  new.updated_at := now();
  return new;
end $$;

-- Field-level audit log: one row per changed column on update, one row per
-- insert/delete marking the event. Skips bookkeeping columns.
create table audit_log (
  id          bigint generated always as identity primary key,
  table_name  text not null,
  record_id   uuid not null,
  action      text not null, -- 'insert' | 'update' | 'delete'
  field       text,
  old_value   text,
  new_value   text,
  changed_by  uuid default auth.uid(),
  changed_at  timestamptz not null default now()
);
create index audit_log_record_idx on audit_log (table_name, record_id, changed_at desc);

create or replace function write_audit_log()
returns trigger language plpgsql security definer as $$
declare
  old_j jsonb; new_j jsonb; k text;
begin
  if tg_op = 'INSERT' then
    insert into audit_log (table_name, record_id, action)
    values (tg_table_name, new.id, 'insert');
    return new;
  elsif tg_op = 'DELETE' then
    insert into audit_log (table_name, record_id, action)
    values (tg_table_name, old.id, 'delete');
    return old;
  end if;

  old_j := to_jsonb(old); new_j := to_jsonb(new);
  for k in select jsonb_object_keys(new_j) loop
    if k in ('updated_at', 'created_at') then continue; end if;
    if old_j -> k is distinct from new_j -> k then
      insert into audit_log (table_name, record_id, action, field, old_value, new_value)
      values (tg_table_name, new.id, 'update', k, old_j ->> k, new_j ->> k);
    end if;
  end loop;
  return new;
end $$;

-- ---------------------------------------------------------------------------
-- Organizations & facilities (ownership is temporal)
-- ---------------------------------------------------------------------------

create table organizations (
  id          uuid primary key default gen_random_uuid(),
  name        text not null,
  website     text,
  hq_city     text,
  hq_state    text,
  notes       text,
  created_at  timestamptz not null default now(),
  updated_at  timestamptz not null default now()
);

create table facilities (
  id                  uuid primary key default gen_random_uuid(),
  name                text not null,
  address_line1       text,
  address_line2       text,
  city                text,
  state               text not null,            -- 2-letter code, FK to states added below
  zip                 text,
  county              text,
  phone               text,
  bed_count           integer,
  medicaid_certified  boolean not null default false,
  cms_ccn             text,                     -- CMS certification number, unique per facility
  status              facility_status not null default 'prospect',
  notes               text,
  created_at          timestamptz not null default now(),
  updated_at          timestamptz not null default now()
);
create index facilities_state_idx on facilities (state);
create index facilities_status_idx on facilities (status);

create table facility_ownership (
  id              uuid primary key default gen_random_uuid(),
  facility_id     uuid not null references facilities (id) on delete cascade,
  organization_id uuid not null references organizations (id) on delete cascade,
  start_date      date not null,
  end_date        date,                          -- null = current owner
  notes           text,
  created_at      timestamptz not null default now()
);
create index facility_ownership_facility_idx on facility_ownership (facility_id);
create index facility_ownership_org_idx on facility_ownership (organization_id);

-- ---------------------------------------------------------------------------
-- People (independent of facilities; employment is time-bounded)
-- ---------------------------------------------------------------------------

create table people (
  id          uuid primary key default gen_random_uuid(),
  first_name  text not null,
  last_name   text not null,
  phone       text,
  mobile      text,
  notes       text,
  created_at  timestamptz not null default now(),
  updated_at  timestamptz not null default now()
);

-- Email history: people keep old addresses as they move employers; matching
-- inbound email (BCC/Graph) checks all of them.
create table person_emails (
  id          uuid primary key default gen_random_uuid(),
  person_id   uuid not null references people (id) on delete cascade,
  email       citext not null,
  is_current  boolean not null default true,
  created_at  timestamptz not null default now(),
  unique (person_id, email)
);
create index person_emails_email_idx on person_emails (email);

create table employments (
  id              uuid primary key default gen_random_uuid(),
  person_id       uuid not null references people (id) on delete cascade,
  facility_id     uuid references facilities (id) on delete set null,
  organization_id uuid references organizations (id) on delete set null,
  title           text,
  start_date      date,
  end_date        date,                          -- null = current role
  is_primary      boolean not null default true,
  created_at      timestamptz not null default now(),
  check (facility_id is not null or organization_id is not null)
);
create index employments_person_idx on employments (person_id);
create index employments_facility_idx on employments (facility_id);

-- ---------------------------------------------------------------------------
-- Pipeline
-- ---------------------------------------------------------------------------

create table pipeline_stages (
  id        uuid primary key default gen_random_uuid(),
  name      text not null,
  position  integer not null,
  is_won    boolean not null default false,
  is_lost   boolean not null default false
);

create table deals (
  id              uuid primary key default gen_random_uuid(),
  facility_id     uuid not null references facilities (id) on delete cascade,
  name            text not null,
  stage_id        uuid not null references pipeline_stages (id),
  value           numeric(12, 2),
  expected_close  date,
  owner_id        uuid references auth.users (id),
  stage_entered_at timestamptz not null default now(),
  closed_at       timestamptz,
  notes           text,
  created_at      timestamptz not null default now(),
  updated_at      timestamptz not null default now()
);
create index deals_facility_idx on deals (facility_id);
create index deals_stage_idx on deals (stage_id);

-- ---------------------------------------------------------------------------
-- Activities (unified timeline, source-agnostic for future email capture)
-- ---------------------------------------------------------------------------

create table activities (
  id           uuid primary key default gen_random_uuid(),
  type         activity_type not null,
  direction    activity_direction,
  source       activity_source not null default 'manual',
  subject      text,
  body         text,
  occurred_at  timestamptz not null default now(),
  person_id    uuid references people (id) on delete set null,
  facility_id  uuid references facilities (id) on delete set null,
  deal_id      uuid references deals (id) on delete set null,
  external_id  text,                             -- Graph message/event id for dedupe
  created_by   uuid default auth.uid(),
  created_at   timestamptz not null default now(),
  updated_at   timestamptz not null default now()
);
create index activities_person_idx on activities (person_id, occurred_at desc);
create index activities_facility_idx on activities (facility_id, occurred_at desc);
create index activities_deal_idx on activities (deal_id, occurred_at desc);
create unique index activities_external_idx on activities (source, external_id) where external_id is not null;

-- ---------------------------------------------------------------------------
-- Tasks & documents
-- ---------------------------------------------------------------------------

create table tasks (
  id            uuid primary key default gen_random_uuid(),
  title         text not null,
  description   text,
  due_date      date,
  completed_at  timestamptz,
  assigned_to   uuid references auth.users (id),
  person_id     uuid references people (id) on delete set null,
  facility_id   uuid references facilities (id) on delete set null,
  deal_id       uuid references deals (id) on delete set null,
  created_by    uuid default auth.uid(),
  created_at    timestamptz not null default now(),
  updated_at    timestamptz not null default now()
);
create index tasks_assigned_idx on tasks (assigned_to, due_date) where completed_at is null;

create table documents (
  id            uuid primary key default gen_random_uuid(),
  name          text not null,
  storage_path  text not null,                   -- path in Supabase Storage bucket
  mime_type     text,
  size_bytes    bigint,
  facility_id   uuid references facilities (id) on delete set null,
  person_id     uuid references people (id) on delete set null,
  deal_id       uuid references deals (id) on delete set null,
  state_code    text,                            -- FK to states added below
  uploaded_by   uuid default auth.uid(),
  created_at    timestamptz not null default now()
);

-- ---------------------------------------------------------------------------
-- Research module: states, competitors, notes
-- ---------------------------------------------------------------------------

create table states (
  code                      text primary key,    -- 'OH', 'IN', ...
  name                      text not null,
  entry_status              state_entry_status not null default 'none',
  medicaid_coverage_summary text,
  licensure_summary         text,
  reimbursement_notes       text,
  score                     integer,             -- expansion scorecard 0-100
  created_at                timestamptz not null default now(),
  updated_at                timestamptz not null default now()
);

alter table facilities add constraint facilities_state_fkey
  foreign key (state) references states (code);
alter table documents add constraint documents_state_fkey
  foreign key (state_code) references states (code);

create table competitors (
  id          uuid primary key default gen_random_uuid(),
  name        text not null,
  website     text,
  notes       text,
  created_at  timestamptz not null default now(),
  updated_at  timestamptz not null default now()
);

create table competitor_states (
  competitor_id uuid not null references competitors (id) on delete cascade,
  state_code    text not null references states (code),
  notes         text,
  primary key (competitor_id, state_code)
);

create table research_notes (
  id            uuid primary key default gen_random_uuid(),
  title         text not null,
  body          text,
  state_code    text references states (code),
  competitor_id uuid references competitors (id) on delete cascade,
  created_by    uuid default auth.uid(),
  created_at    timestamptz not null default now(),
  updated_at    timestamptz not null default now()
);

-- ---------------------------------------------------------------------------
-- Triggers: updated_at + audit on core tables
-- ---------------------------------------------------------------------------

do $$
declare t text;
begin
  foreach t in array array[
    'organizations', 'facilities', 'people', 'deals', 'activities',
    'tasks', 'states', 'competitors', 'research_notes'
  ] loop
    execute format(
      'create trigger %I_updated_at before update on %I
         for each row execute function set_updated_at()', t, t);
  end loop;

  foreach t in array array[
    'organizations', 'facilities', 'facility_ownership', 'people',
    'employments', 'deals', 'activities'
  ] loop
    execute format(
      'create trigger %I_audit after insert or update or delete on %I
         for each row execute function write_audit_log()', t, t);
  end loop;
end $$;

-- states uses a text PK, so the generic uuid audit trigger skips it; its
-- change history can be added later with a text-keyed variant if needed.

-- ---------------------------------------------------------------------------
-- Row Level Security: small team, all authenticated users see everything (v1)
-- ---------------------------------------------------------------------------

do $$
declare t text;
begin
  foreach t in array array[
    'organizations', 'facilities', 'facility_ownership', 'people',
    'person_emails', 'employments', 'pipeline_stages', 'deals', 'activities',
    'tasks', 'documents', 'states', 'competitors', 'competitor_states',
    'research_notes'
  ] loop
    execute format('alter table %I enable row level security', t);
    execute format(
      'create policy %I_authenticated_all on %I
         for all to authenticated using (true) with check (true)', t, t);
  end loop;
end $$;

-- Audit log: readable by the team, written only by triggers.
alter table audit_log enable row level security;
create policy audit_log_read on audit_log for select to authenticated using (true);

-- ---------------------------------------------------------------------------
-- Seed: default pipeline stages + US states
-- ---------------------------------------------------------------------------

insert into pipeline_stages (name, position, is_won, is_lost) values
  ('Prospecting', 1, false, false),
  ('Contacted',   2, false, false),
  ('Site Visit',  3, false, false),
  ('Agreement',   4, false, false),
  ('Active',      5, true,  false),
  ('Dormant',     6, false, true);

insert into states (code, name) values
  ('AL','Alabama'),('AK','Alaska'),('AZ','Arizona'),('AR','Arkansas'),
  ('CA','California'),('CO','Colorado'),('CT','Connecticut'),('DE','Delaware'),
  ('FL','Florida'),('GA','Georgia'),('HI','Hawaii'),('ID','Idaho'),
  ('IL','Illinois'),('IN','Indiana'),('IA','Iowa'),('KS','Kansas'),
  ('KY','Kentucky'),('LA','Louisiana'),('ME','Maine'),('MD','Maryland'),
  ('MA','Massachusetts'),('MI','Michigan'),('MN','Minnesota'),('MS','Mississippi'),
  ('MO','Missouri'),('MT','Montana'),('NE','Nebraska'),('NV','Nevada'),
  ('NH','New Hampshire'),('NJ','New Jersey'),('NM','New Mexico'),('NY','New York'),
  ('NC','North Carolina'),('ND','North Dakota'),('OH','Ohio'),('OK','Oklahoma'),
  ('OR','Oregon'),('PA','Pennsylvania'),('RI','Rhode Island'),('SC','South Carolina'),
  ('SD','South Dakota'),('TN','Tennessee'),('TX','Texas'),('UT','Utah'),
  ('VT','Vermont'),('VA','Virginia'),('WA','Washington'),('WV','West Virginia'),
  ('WI','Wisconsin'),('WY','Wyoming'),('DC','District of Columbia');
