# Senior Care CRM — Plan & Brainstorm

## Context

A hearing aid company's onsite senior care division sells into and services Medicaid nursing homes. They need a purpose-built CRM to replace/avoid Salesforce: tracking many facilities, the people who work at them (who frequently move between facilities), facility ownership changes/acquisitions, standard CRM workflows (activity logging, pipelines, documents, tasks), plus a research workspace for evaluating new states to enter (Medicaid rules, regulations, competitors).

Starting from scratch in this repo (existing forecast-dashboard files will be ignored/removed). Workflow: this plan → front-end design at claude.ai/design → import to Netlify → build out backend + wiring here.

**Decisions made with user:**
- Stack: **React + Supabase (Postgres, Auth, Storage, Edge Functions) + Netlify hosting**
- Small team, all users see everything (no role tiers in v1; simple auth only)
- **No patient data in v1**, but architect so a HIPAA patient module can be added later without a rebuild
- Outlook integration: **undecided pending corporate IT** — build integration-agnostic activity logging; all three options below feed the same timeline

---

## Outlook / email integration — the three options (decision can wait)

The CRM's activity timeline is source-agnostic: every logged touch is an `activities` row with a `source` field (`manual` / `bcc` / `graph`). Ship manual first; add either capture path later with no schema changes.

### Option A — Microsoft Graph full auto-capture (Salesforce-style)
- App registered in the company's Entra ID (Azure AD). Background job syncs each connected user's mail + calendar via Microsoft Graph, matches participants' email addresses to CRM contacts, logs matches to timelines. Unmatched mail is discarded, not stored.
- **What corporate IT will evaluate:** read-only scopes (`Mail.Read`, `Calendars.Read`), which mailboxes (can be restricted to just the division's users via application access policies), where matched data lands (Supabase). Consent is either per-user (if the tenant allows user consent) or one admin grant.
- **Pitch to IT that usually works:** read-only, division-scoped, and the CRM persists only messages involving known CRM contacts.
- Effort: moderate (OAuth flow, webhook/delta sync job in a Supabase Edge Function, token storage).

### Option B — BCC-to-CRM address (no IT approval needed)
- A dedicated inbound address (e.g. `crm@theirdomain` shared mailbox the CRM polls, or an inbound-parse address from Postmark/SendGrid). Reps BCC it when emailing a facility contact; the CRM matches recipients to contacts and logs the email.
- No tenant consent, no scopes — corporate only needs to allow BCCing an address (or create one shared mailbox). No meeting capture; relies on rep discipline.
- Effort: small.

### Option C — Manual logging (v1 baseline, needed regardless)
- Quick-log UI: one-click "log call / log email / log meeting / log visit" from any facility or person page, with templates and follow-up task creation. Zero IT involvement.

**Plan: build C in Phase 1, B as a cheap Phase 3 add, A in Phase 3 if/when IT sanctions it.** Present A and B to corporate in parallel with early development.

---

## Data model (Postgres / Supabase)

The two design centers that make this better than stock Salesforce for this business:

1. **People are independent of facilities.** `people` ⟷ `facilities` through time-bounded `employments` (role, start/end date). When an administrator moves nursing homes, the old employment is closed and a new one opened — the person, relationship history, and all logged activity survive the move. People also keep an **email-address history** (`person_emails`), since corporate emails change when they change employers — this is also what makes email matching work across job changes.
2. **Ownership is temporal.** `facilities` link to parent `organizations` (chains/owners) through `facility_ownership` records with effective dates — an acquisition is a new row, not an overwrite.

Core tables:

| Table | Purpose |
|---|---|
| `organizations` | Parent chains / ownership groups |
| `facilities` | Nursing home locations: address, state, county, bed count, Medicaid certification, status |
| `facility_ownership` | facility ↔ organization with start/end dates (acquisition history) |
| `people` | Contacts as persons, independent of employer |
| `person_emails` | Email history per person (key for matching + tenure across moves) |
| `employments` | person ↔ facility/org, title, start/end dates |
| `activities` | Unified timeline: call/email/meeting/note/site-visit; direction, body, `source` (manual/bcc/graph), links to person + facility + deal |
| `deals` | Opportunities per facility: configurable stages, value, expected close, owner |
| `pipeline_stages` | Editable stage list (e.g. Prospecting → Contacted → Site Visit → Agreement → Active → Dormant) |
| `tasks` | Follow-ups/reminders, due dates, linked to any record |
| `documents` | Metadata + Supabase Storage files, attachable to facility/person/deal/state |
| `audit_log` | Field-level change history (old value, new value, who, when) via Postgres triggers on all core tables — Salesforce field-history equivalent |
| `states` | Research module: per-state Medicaid hearing-aid coverage, licensure requirements, entry status (researching/target/active/rejected), scorecard fields |
| `competitors` | Competitor profiles, states served, notes |
| `research_notes` | Long-form notes attached to states/competitors |

HIPAA-later architecture: patient/fitting data, when it comes, lives in a **separate Supabase project** (HIPAA tier + BAA) linked by facility ID — the B2B CRM never needs to migrate.

## Architecture

- **Frontend:** React SPA (Vite) — designed at claude.ai/design, imported via Netlify's design-import, then wired to Supabase here. Supabase JS client with Row Level Security (simple "authenticated users" policies for v1).
- **Backend:** Supabase — Postgres with triggers for audit log, Auth (email/password or Microsoft SSO later), Storage for documents, Edge Functions + cron for future email sync jobs.
- **Hosting:** Netlify (site) + Supabase (data). Both already connected to this session.

## Screens to design at claude.ai/design

1. **Dashboard** — pipeline summary, overdue tasks, recent activity, facilities-by-state map/counts
2. **Facilities list** — filter by state/status/owner; and **Facility detail** — info, ownership history timeline, current + past staff, activity timeline, deals, documents
3. **Person detail** — employment history across facilities, contact info + email history, full activity timeline
4. **Pipeline board** — kanban by stage, drag between stages
5. **Activity quick-log** — modal reachable from anywhere (call/email/meeting/visit + create follow-up task)
6. **Tasks** — my open tasks, due/overdue views
7. **Research: States** — US map/list with entry status; **State detail** — Medicaid coverage, regs, competitors present, notes, documents, scorecard
8. **Competitors** — list + profile pages
9. **Settings** — pipeline stages, users, (later) email integration connect

## Build phases (in this repo, after design import)

- **Phase 1 (core CRM):** repo scaffold (Vite + React), Supabase schema + audit triggers + RLS, auth, facilities/orgs/people/employments CRUD, manual activity logging, tasks, documents, pipeline
- **Phase 2 (research + reporting):** states/competitors/research modules, dashboard metrics
- **Phase 3 (email capture):** BCC ingestion and/or Microsoft Graph sync per corporate's decision; Microsoft SSO login as a bonus once an Entra app exists
- **Phase 4 (later, optional):** patient module in a separate HIPAA-tier Supabase project

## Verification

- Seed script with realistic fake data (30 facilities across 3 states, chains with an acquisition, contacts with employment moves) to exercise every screen
- End-to-end walkthroughs: log activities, move a person between facilities and confirm history retention, record an ownership change, drag a deal across stages, upload documents, edit a field and confirm audit history renders
- Supabase advisors check (security/performance) before go-live; RLS verified with a second test user
