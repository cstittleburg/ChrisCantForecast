# Design Brief — Senior Care CRM (for claude.ai/design)

Paste everything below this line into claude.ai/design as the starting prompt. Iterate from there.

---

Design a web CRM called **Senior Care CRM** for a hearing aid company's onsite senior care division. The team sells into and services Medicaid nursing homes: they visit facilities, build relationships with facility staff (administrators, directors of nursing, social workers), and fit hearing aids onsite. Small team (~5 users), used daily on laptops in the field and in the office.

## Tone & style
- Professional, warm, and data-dense without feeling cluttered — closer to Linear/Attio than Salesforce
- Fast scanning matters more than decoration: clear typography hierarchy, generous row density options
- Light theme primary; sidebar navigation on the left
- The users are salespeople, not admins — every screen should surface "what do I do next" (overdue tasks, stale facilities, deals needing attention)

## Navigation (left sidebar)
Dashboard · Facilities · People · Pipeline · Tasks · Research · Competitors · Documents · Settings

A global "+ Log Activity" button and global search live in the top bar on every screen.

## Screens

### 1. Dashboard
- Pipeline summary by stage (count + value)
- My overdue and due-today tasks
- Recent activity feed (team-wide)
- Facility counts by state with entry status
- "Going stale" list: facilities with no logged contact in 30+ days

### 2. Facilities (list + detail)
- List: searchable table, filters by state, status (prospect/active/dormant/closed), and owning organization/chain. Columns: name, city/state, owner chain, bed count, last contact, open deal stage.
- Detail page is the workhorse — tabs or sections for:
  - Header: name, address, phone, status badge, owning chain, bed count, Medicaid certified badge
  - **Ownership history**: vertical timeline of owning organizations with effective dates (acquisitions are common — this history matters)
  - **Staff**: current staff with roles, and a collapsed "former staff" section — each person links to their profile. Staff move between facilities often; show tenure dates.
  - **Activity timeline**: calls, emails, meetings, site visits, notes — newest first, with quick-log inline
  - **Deals**: open and closed deals for this facility
  - **Documents**: attached files

### 3. Person detail
People are independent of facilities — an administrator moves between nursing homes and we keep the relationship. Show:
- Header: name, current title + facility, phone/email
- **Employment history**: timeline of facilities/roles with dates (this is a signature feature — make it prominent)
- Email address history (emails change when they change employers)
- Full activity timeline across every facility they've been at

### 4. Pipeline
- Kanban board, one column per stage (Prospecting → Contacted → Site Visit → Agreement → Active → Dormant), drag cards between stages
- Cards: facility name, deal value, owner avatar, days in stage
- Toggle to a table view

### 5. Log Activity (modal, reachable from anywhere)
- Type: Call / Email / Meeting / Site Visit / Note; direction in/out where relevant
- Link to person + facility + optionally a deal (smart defaults from the page you launched it from)
- Date/time, notes body, and an inline "create follow-up task" option

### 6. Tasks
- My open tasks grouped by overdue / today / upcoming; each links to its facility/person/deal
- Quick complete + snooze

### 7. Research — States
- US map or state grid colored by entry status: researching / target / active / rejected / none
- State detail page: Medicaid hearing-aid coverage summary, licensure requirements, reimbursement notes, an expansion scorecard, competitors present in that state, long-form research notes, attached documents

### 8. Competitors
- List + profile: name, states served (chips), notes, related research

### 9. Settings
- Pipeline stage editor (rename/reorder), team members, and a placeholder "Email integration" card (Outlook connection coming later)

## Data notes for realistic mockups
Use realistic sample data: nursing home names ("Maplewood Care Center", "Riverbend Skilled Nursing"), chains ("Cascade Senior Living Group"), roles (Administrator, Director of Nursing, Social Services Director, Business Office Manager), states like OH/IN/KY, deal values $5k–$40k.
