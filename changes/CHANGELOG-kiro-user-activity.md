# What's new in Kiro User Activity Dashboard

## Kiro User Activity Dashboard v1.2.0

**Update if any of your Kiro users share a credit pool.** New Kiro profiles default to credit
pooling, so this applies to every organization onboarding Kiro now. Before this release a
pooled user was missing from the plan-utilization figures altogether, pooled charges were
discarded, and nothing on the page said a population was absent.

**Deploy the matching data collection update first. This is a hard prerequisite, not a
recommendation.** It adds the `Usage_Limit` column to the `kiro_user_activity` table, and
`kiro_user_activity_view` selects that column - so without the collector update the view cannot
be created and the dashboard update fails. The built-in tier allowances are a fallback for a
user whose limit arrives *empty*, not for a column that is not there at all.

### Added

* **A Credit Pool sheet** - pool credits, credits used and unused, what the unused are worth,
  utilization, seat spend, a per-account breakdown and a month-by-month ledger - plus a
  **Subscription model** control on every sheet to separate the two models.
* **The allowance is data-driven.** `Plan Credits` reads the user's own credit limit as Kiro
  reports it, so a future plan needs no dashboard change. *Allowance / Limit* reads **No limit**
  for a pooled user with no cap, and **Blocked** where the limit is `0`, which Kiro documents as
  blocking all use. The limit is taken as the month's effective one, so setting a limit partway
  through a month neither reports the user as unlimited nor masks the *Raise Limit* advice for
  someone approaching their ceiling.
* **Seats beside subscriptions:** `Total Seats`, `Active Seats` and `Idle Seats`, all in
  seat-months, so Total minus Active equals Idle at any window width. `Idle Seats` turns red
  above zero, in the same red as `Idle Subscriptions`: a seat nobody used is money for nothing.
* **Add-on credits**, each with its **Use By** date and its cost counted in `Kiro Spend`. They
  bill under a different product code, so every purchase had been filtered out of spend entirely.
* **The credit drawdown, computed rather than deferred to the Kiro console.** Kiro spends a
  month's seat credits first and then draws on the add-on purchase closest to its Use By date, so
  **Credit Balance by Month**, **Add-on Balance** and **Credits Available** are a ledger net of
  expiry - unused seat credits lapse with the billing cycle, add-on credits 12 months after
  purchase. Both balances are a position today, not a total for the selected period.
* **Credits Consumed by Pooled User**, plus a credits-used-of-total ring - the per-user view the
  Kiro console cannot give, since it reports only a count of users sharing the pool.
* **Region is part of the grain, and filterable.** A Kiro profile is one AWS account and one
  Region, so one person can hold a seat or a subscription in two Regions of a single account;
  without Region those merged into one row with their costs summed. **Users in More Than One
  Profile** names anyone billed in more than one, in red, and is empty when nothing is wrong.
* **Overage Cost** on Credit Tracking. Overage had reached the dashboard only as a credit count,
  so a subscription running real overage looked identical to one running none.

### Changed

* **Pooled charges are no longer discarded.** A pool seat carries no resource id and its
  `line_item_operation` is NULL, which several fields keyed on, so pooled spend, monthly fee,
  idle detection and inactivity cost all read zero or empty for a pooled estate. In-plan pooled
  usage is also billed and credited back on two lines that cancel if summed naively, so only the
  positive leg is counted. And since a profile can run both models at once, every pool figure
  now tests for a pooling charge, so a subscription outside the pool is never counted against it.
* **A pool seat is never an idle subscription.** Its charge carries no user, so nothing could
  attach to it - which made a whole pool look like one permanently-idle subscription, with the
  pool's entire seat spend as its inactivity cost, and put the add-on purchase in the Idle
  Subscriptions table under a null user. `Total Kiro Subscriptions`, `Idle Subscriptions` and
  `Idle Subscription Spend` now cover individual subscriptions only; seats are the tiles above.
* **Per-user figures are per account, not pooled across them.** `Plan Credits`, utilization, the
  plan and the recommendation were summarised per user across every account, so someone holding
  two subscriptions had them merged into one row describing neither.
* **A month in progress is handled honestly.** *Downgrade Candidate* and *Pooled - Lower Limit*
  wait for the month to close, while *Raise Limit*, *Set Limit* and *Upgrade Candidate* appear
  at once, because someone about to hit a limit needs to know today. A pooled user is advised to
  change a limit rather than a plan, having no plan to move. The sheet headers now say what a
  month-to-date view does and does not tell you, rather than warning away from it.
* **`Users at Risk` moves from 75% to 80%** of allowance, and the under-use threshold is 25%
  everywhere - it had been 25% in one place and 30% in another, so a subscription between them
  appeared in one figure and not the other. The conditional formatting on `% of Allowance` had
  been left at 75%, highlighting users red that `Users at Risk` did not count.
* **kiro.dev/pricing's vocabulary throughout.** Plans read **Kiro Pro+** rather than `PRO_PLUS`
  and **Credit pooling** rather than `POOLING`; purchases are **add-on credits**, not top-ups;
  `Subscription Tier` is **Plan**; and *licence* is gone, since the pricing page never uses it.
  The normalized key underneath is unchanged.
* **`Credit & Overage Tracking` is now `Credit Tracking`**, covering both models in one per-user
  table. The separate *Pooled Users* table has gone - it existed only because pooled users used
  to drop out of the main one. Sheets are in reading order: Executive Summary, Credit Tracking,
  Credit Pool, User Engagement, Model & Client Breakdown, About.
* **The Executive Summary is eight KPIs in two rows** - money and waste above, counts below -
  rather than eleven of mixed kinds. `Total Messages` moved to Model & Client Breakdown,
  `Credits Used` to Credit Tracking and `Active Subscriptions` to User Engagement; `Licences at
  80%+ of Plan` went, as it duplicated *Users at Risk*.
* **Presentation.** Dollar figures carry a currency symbol and KPI tiles show whole numbers,
  while tables keep their decimals for reconciling against the invoice and the Kiro console.
  Definitions live in the sheet header rather than under every tile, and axis labels and legends
  are explicit, so no raw column name reaches the page.

### Upgrading

**Both Athena views changed, so this update must be recursive.** Deploy the data collection
update first, then run in CloudShell (recommended) or your terminal:

```
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id kiro-user-activity --recursive
```

`cid-cmd` shows a diff of each changed view and asks before replacing it - answer **proceed and
override**. Running with no terminal attached keeps the existing view *silently*, so in an
automated pipeline add `--on-drift override`, which replaces it without prompting (cid-cmd 4.4.20
or later).

Then refresh SPICE on **both** datasets, `kiro_user_activity` and `kiro_cur_view` - the second
joins the first, so refreshing one is not enough. Verify with
`describe-dashboard-definition --query 'Errors'`, which should return `null`; a clean `cid-cmd`
run is not proof on its own.

If you reclaimed subscriptions on the strength of `Idle Subscriptions` or `Idle Subscription
Spend` in an earlier release, review those decisions: a credit pool's seat charge was counted
as a single idle subscription, with the whole pool's seat spend as its inactivity cost.

## Kiro User Activity Dashboard v1.1.1

**Update if you have users on Pro Plus or Pro Max, or licences that changed tier mid-month.**
For those licences the affected figures were wrong rather than missing, as were the
recommendations derived from them.

Reported by Shingo Horisawa, who identified the root cause.

### Fixed

* **Plan Credits read 0 for Pro Plus and Pro Max.** The activity report writes the tier as
  `PRO_PLUS` / `PRO_MAX` while the tier ladder matched `proplus` / `promax`, so only the
  two-word tiers were hit. This reached `Plan Credits`, `Plan Utilization %`, conditional
  formatting, and `Subscription Tier Recommendation`, which always read `Downgrade Candidate` -
  including for a Pro Max licence at 98% of its allowance. **`Users at Risk` also silently
  under-counted**, because a licence with no known allowance computes 0% utilization and so
  fails the 75% test. The tier is now normalized once and matched everywhere on that, so it
  tolerates the spelling differing between sources.
* **Licences in active use were reported idle, with an Inactivity Cost against them.** Activity
  was read from CUR, which does not record it reliably: in-plan credits are included in the
  subscription and cost nothing, so no billing row is emitted for them. Consumption now comes
  from the activity report, and `Last Activity` no longer reads blank for a licence being used
  daily.
* **A licence that changed tier mid-month appeared twice**, once per tier, with two
  contradictory recommendations and two different allowances. Tier, allowance and utilization
  now resolve once per licence-month.
* **Inflated Monthly Fee and blank Last Activity for some licences.** Fee versus consumption is
  now decided by the billing operation rather than the pricing unit, because the same
  consumption arrives under two pricing units. Affected rows were counted as a fee *and*
  excluded from consumption, so a licence that had been used read as billed but never used.
* **`Subscription Type` showed "monthly-subscription" for Pro Max** in the Idle Kiro Licences
  table. It is now derived from the billing usage type, so a tier Kiro adds later appears
  without a dashboard change.
* **An unrecognized tier now reports `Unknown Tier`** in `Subscription Tier Recommendation`,
  instead of `Downgrade Candidate`.
* **A duplicate field identifier present since v1.0.0.** Two KPIs shared one identifier for
  different columns, so `DescribeDashboardDefinition` returned `COLUMN_NOT_FOUND` on every
  deployment. Both sheets rendered regardless.

### New

* **Overage Cost** KPI on Credit & Overage Tracking. Overage previously reached the dashboard
  only as a credit count, never as money, so a licence running significant overage looked
  identical to one running none.

### Upgrading

If you reclaimed licences based on the Idle Kiro Licences table in v1.0.0 or v1.1.0, review those
decisions after updating.

**An Athena view changed, so this update needs `--recursive`**, then a SPICE refresh of **both**
datasets (`kiro_user_activity` and `kiro_cur_view`). Verify with
`describe-dashboard-definition --query 'Errors'`, which should return `null` - a clean
`cid-cmd` run on its own is not proof.

## Kiro User Activity Dashboard v1.1.0

Reworks CUR-backed subscription reporting from a user-centric view into a licence-centric one,
and adds cost attribution for licences nobody is using.

### New

* Cost attribution on `Idle Kiro Licences`: `Monthly Fee` and `Inactivity Cost`. The fee comes
  from what CUR actually charged, so tier changes, discounts and private pricing are reflected
  without maintaining a price list. Inactivity Cost is cumulative across the whole idle
  stretch, not just the selected month
* Licence tenure on the same table: `Licence Since`, `Months Active`, `Months Idle`. Months
  Active exists to prevent over-reacting - someone productive for a year who has been quiet for
  two months is a different case from a licence barely used since purchase
* `Users Below 25% of Plan` KPI. Intended for conversations with managers rather than direct
  action, since low credit consumption is not the same as low productivity

### Changed

* **Licence counting is per account and subscriber.** The same person subscribed in two
  accounts holds two licences, each independently reclaimable. The KPIs previously counted
  distinct subscribers, collapsing the two and hiding the wasted spend
* **KPIs renamed to match what they count**: `Total Active/Inactive Kiro Users` become
  `Active/Idle Kiro Licences`. `Total Kiro Subscriptions` keeps its name but changes grain
* **The date control is now `Billing period`**, defaulting to the previous month and scoped to
  both datasets. Kiro resets plan credits per calendar month, and fee lines are dated either on
  the 1st or spread daily through month end, so a partial window understates utilization and
  can drop a licence's billing rows entirely
* **Idle now means "billed in the selected month, consumed no credits in it"**, computed from
  that month's rows alone, so a past month's answer does not drift as new data lands
* Tier and utilization figures now evaluate over the calendar month rather than per day
* Per-model credit columns removed from the Model & Client pivot, and per-row credit ratios
  replaced with monthly ones. The report writes a user's daily credit total on a single one of
  their model rows, so averaging understated the figure roughly 2.4x and the columns reported
  only which row carried the total
* `Top 50 Users by Message Count` now ranks on summed messages, not row count, which previously
  ranked users by how many models they had touched
* Widget explanations moved from visual subtitles into per-sheet text boxes

### Fixed

* **`kiro_cur_view` double-counted cost.** Its email lookup emitted two rows for any subscriber
  that had ever reported two email addresses, fanning out every CUR row it joined to
* `user_email` is now resolved per subscriber. The source does not always populate it, which
  split one person into two identities and produced a blank entry in the User control
* `Last Activity` rendered as `yyyy-03-Th` instead of a date
* Conditional formatting used `> 0.75` where the at-risk flag uses `>= 0.75`, so a user at
  exactly 75% was counted but not highlighted
* Account and User controls now also scope the subscription widgets

## Kiro User Activity Dashboard v1.0.0

* Initial release. Four sheets: Executive Summary, User Engagement, Credit & Overage Tracking,
  Client Type Breakdown
* KPIs for active users, messages, credits used and overage credits; daily trends by client
  type; credits by subscription tier; per-user activity and overage detail
* Subscription tier credit allowances built in (Free 50, Pro 1000, Pro+ 2000, Power 10000)
* Single SPICE dataset on a daily refresh, collected via the `kiro-user-activity` module in the
  CID Data Collection framework
