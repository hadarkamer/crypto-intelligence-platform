# XRP / SOL final-dispatch isolation — 2026-12-03

## Candidate and scope

Base / verified running manager: `a01a754a7651d45d10e005e2b41c8c6416c3e8a9`.
PR base: `fix/recovery-final-rejection-20261122`; candidate branch:
`fix/xrp-sol-entry-isolation-20261203`. The PR's head is the publication commit.
[File hashes](tested-files.json) identify the exact tested code independently of commit metadata.
No deployment, production configuration/state mutation, live order, historical-signal replay,
Telegram deployment, formula/risk/leverage/quota change, or new execution worker was performed.
The existing supervisor continues to use the existing runtime and ownership lock.
No migration is needed. Existing WAITING/MANUAL/UNKNOWN records and counters are untouched.

## Production evidence (read only)

At 2026-12-03 21:59:53 Israel time, the running commit matched the base above.
The short account held **-422 XRP**, entry price **0.91835**; `frontendOpenOrders=[]`.
Both STOP and TAKE_PROFIT are missing. The durable trade is OPEN and its recovery is
WAITING / ACTION_REQUIRES_REVIEW / retryable=false, episode 1, round 1,
8 inquiry calls / weight 240 / no recovery sends. The observation is current, not a stale UI badge.

The original XRP entry fill was independently re-read from the venue: order
`616555973724`, trade ID `23647366511581`, quantity 422, price 0.91835,
2026-11-25 19:31:25.730 Israel time. The original STOP request
`44ac703d140342ab26c798fc84f9edce65248c7dedd634e328d14ece6dd34aa3`
is ABORTED_UNSENT with certified_unsent=true and
ACCOUNT_ACTIVITY_CHANGED_REOBSERVE_BEFORE_EXIT. Its CLOID lookup returned unknownOid.
That negative lookup is corroboration; the durable pre-transport certificate is the proof it was not sent.
The read returned 18 account fills since Nov 25 (below page size); the latest XRP fill
was the 422-unit opening fill, with no later XRP close in that response.

Historical cohort beginning Nov 27 00:00 Israel, checked through Dec 3:

| Approved family | Sources |
| --- | ---: |
| XRP Liquidity inverse | 20 |
| XRP R2732 | 12 |
| SOL SFF1361 | 13 |

All **45** have NEVER_SUBMITTED, zero entry fills. Their archived decisions are:
31 ENTRY_DEFERRED_FOR_OWNED_PROTECTION_AND_RECONCILIATION,
13 NEW_ENTRY_SAFETY_GATE_CLOSED, and 1 CONCURRENT_OBSERVATION_RELOAD_REQUIRED.
All 13 SOL durable entry requests are ABORTED_UNSENT, certified_unsent=true, with the safety-gate reason.
Thus 13 durable attempts are **not** 13 exchange sends. An additional HYPE watch record
in the archive is not part of this approved trading-signal cohort.

## Root cause and change

1. The collector/planner could isolate a known position-health problem by account/coin,
   but final `verify_checkpoint` used `_verified_accounts` and `_peers_protected` over every
   position in the account. Missing XRP exits revoked SOL's final permission.
2. Entry verification can now obtain a market-specific protection proof while retaining
   complete account ownership, unresolved-request fences, current exposure snapshots,
   feed continuity, release checks and a running independent supervisor. A blocked/uncertain
   peer lane or stale peer exposure still fails the proof. Shared account inventory is never
   filtered to SOL: acceptance explicitly inspects XRP in the final sender context.
3. The supervisor's public account-health proof remains unscoped. XRP stays unhealthy/WAITING
   even while independent SOL is eligible. No account is falsely marked protected.
4. ACCOUNT_ACTIVITY_CHANGED_REOBSERVE_BEFORE_EXIT was missing from the bounded recovery's
   transient reasons. It now permits the existing round to reobserve and proceed; it does not
   authorize UNKNOWN resubmission or revive a finished round. A later feed race could also
   lose this reason at the provider/transport boundary; the exact known SafetyError is now
   translated to the existing ProviderError instead of generic FINAL_TRUSTED_CONTEXT_UNAVAILABLE.
5. Existing entry decisions now retain the collector's market vs cycle scope. Account
   collection failures retain account scope. Actionable protection still precedes an entry;
   waiting protection without an authorized action does not starve the independent candidate.

## Acceptance evidence

[Baseline](baseline.json) and [candidate](candidate.json) contain per-cycle measurements,
actual fake-venue actions, durable request phases, and reasons. They use the same test module,
real manager, real PostgreSQL 16.2, real request budget, concrete LiveSafetyProvider,
real feed tokens and actual supervisor thread. Only external transport/signing/price responses
are fixtures. No synthetic all-true safety provider is used for acceptance.

| Scenario | Baseline | Candidate |
| --- | --- | --- |
| Open unprotected WAITING XRP + new SOL in same short account | Final durable attempt aborted, zero SOL sends | Exactly one SOL ENTRY, then STOP and TAKE_PROFIT after fake fill; all OBSERVED |
| XRP remains present throughout SOL flow | OPEN / WAITING | OPEN / WAITING, no XRP exit created; account health still false |
| New R2732 and Liquidity-inverse XRP | No entry | No entry; market-scoped reason recorded |
| Account feed changes before STOP send | Certified unsent then permanent review | New current observation, bounded recovery, restart and lost reply reconcile; one STOP and one TP |
| Late feed race inside safety check | Generic context failure | Exact certified-unsent transient reason retained |
| Incomplete account inventory | No SOL send | No SOL send, PUBLIC_READ_UNAVAILABLE with account scope |
| Temporary shared budget pressure then signal expiry | No late send | No late/duplicate send; original deadline and one ENTRY_FINISHED event persisted in archive |
| Unknown XRP transport outcome | Base stops earlier at the original recovery bug | SOL blocked; STOP not duplicated; existing emergency policy remains unchanged |
| Stale/missing peer exposure or uncertain ownership | Global proof fails | Scoped proof also fails (unit assertions on actual provider) |
| XRP protection currently actionable | Base stops at original recovery bug | XRP STOP and TP precede SOL ENTRY; waiting source has cycle scope |

The core baseline/fixed SOL scenario runs nine cycles in each version. In the last three
candidate cycles no additional exchange actions occur. Duplicate source receipt sends no new order.
The baseline-flag branches in the last three cases document where the old version stops;
they are not claims that the new scoped API or post-recovery unknown path worked on baseline.

All **9 candidate acceptance tests passed**, zero skips. A separate focused regression command
passed **206 tests**, zero failures/errors/skips (recovery, existing PostgreSQL incident acceptance,
record-only choice bridge with matched Telegram source `21548c94382b5bbaaa16db7079f78162ba5f80ba`,
real request-budget/concurrency tests, occurrence handling and the Render build's runtime checks).
The final added expiry-journal assertions also passed, then passed in the final nine-test acceptance run.
Python compilation and `git diff --check` passed.

The broader historical suites are **not green**: 31 failure/subtest records reproduced identically
on baseline and candidate; zero new failure records. See [comparison](regression-comparison.json).
Most fixtures request disabled MaxPain/DOGE/old SOL formulas; old HYPE PLAN fixtures are retired
with FORMULA_NEW_ENTRIES_SUSPENDED before they reach the intended assertion. Those failed checks
are not counted as passed. No test expectation, formula selection or risk policy was weakened.
The current XRP/SOL paths are covered by the new concrete-provider acceptance instead.

## Resource comparison

Same synthetic initial XRP position and same nine-cycle schedule, one CPU affinity and 2 GiB
address-space limit for the Python test process, real local PostgreSQL, 75 ms controlled read delay
also incurred in wall time. This approximates the 1 CPU / 2 GiB manager process envelope, not Render's
entire machine: PostgreSQL runs separately, and these are short comparative acceptance runs,
not a long-duration production capacity or memory-leak certification.

| Metric, full nine-cycle scenario | Baseline | Candidate |
| --- | ---: | ---: |
| Actual read calls | 31.00 | 35.00 |
| Conservative weight reserved for attempted reads | 1280.00 | 1306.00 |
| Confirmed read-response weight | 488.00 | 514.00 |
| Venue action attempts (includes initial XRP entry) | 1.00 | 4.00 |
| CPU ms, test process | 474.45 | 766.53 |
| Wall ms, complete scenario | 3297.59 | 3880.64 |
| Peak RSS KiB, test process | 47820.00 | 47568.00 |

At SOL's admission cycle both versions make **3 reads**, conservative requested weight **142**,
confirmed response weight **43**. The new final proof adds **zero exchange reads**.
Candidate's four extra reads / 26 confirmed read-weight units over the complete scenario
observe SOL's newly permitted fill and exits. Three extra action calls are the intended SOL
entry, STOP and TP. This is useful work absent from the blocked baseline, not a repeated retry loop.
CPU/wall/RSS are single-run observations; timing differences should not be read as statistically
significant speedups/regressions. Raw read-weight reservations are distinguished from confirmed
responses; these sums are not the instantaneous SQL ledger balance (unused plan reservations
and response-size refunds have separate accounting). Durable attempts include certified-unsent
requests; venue_actions includes only calls accepted by the fake venue, while attempted_actions
also includes entered transports whose response was lost.

Existing Render metrics for Dec 3 21:00–22:00 Israel: one instance, CPU about 0.0485–0.0566 cores,
memory 135.0–141.8 MB. This is the unchanged live base and does not prove the candidate's live behavior.

## Reproduction

Use an empty local database named `hl_journal_ci` and the existing loopback-only CI path:

```sh
HL_JOURNAL_CI_URL=postgresql://USER@127.0.0.1:PORT/hl_journal_ci \
RECOVERY_ACCEPTANCE_METRICS=/tmp/candidate.json \
python -m hl_testnet_runtime.test_xrp_sol_dispatch_isolation
```

For baseline, use a detached checkout of the exact base commit, copy only the acceptance test
module from this PR, and set `XRP_SOL_EXPECT_BASELINE=1`. Do not copy candidate product files.
The module entry point applies the resource limits and real read delays; `python -m unittest`
uses the existing fast deterministic fixture clock. No trading credentials are required or used.

## Release and XRP decision

No deployment is performed. The candidate needs approval of the exact PR head before a
manager-only deployment. Telegram and source services remain unchanged. Recheck the live
commit immediately before deployment and preserve the ownership handover, state, counters,
manual positions and unresolved requests. Never manually release the execution lock or replay
these 45 expired sources. Live entry acceptance must wait for a new naturally valid signal.

Existing XRP remains WAITING with retryable=false; the current `auto` choice returns REVIEW_REQUIRED.
This patch deliberately does not silently reset that operator-review state. The outstanding
operator decision is how to restore protection on this specific 422-XRP short (STOP and TP both
missing), or explicitly take manual management. Manual placement or an explicit state transition
for this already-finished round requires separate authorization and fresh position/order checks.
No direct order, close, deletion or state reset has been performed. This separate decision is not
an obstacle to reviewing/deploying the SOL isolation fix.

Publication safety: all workflows on the base restrict push/PR targets to other named branches;
no workflow is triggered for this isolated head/base pair. Render's manager has auto-deploy and
PR previews off; no service tracks this new branch. The base head was re-read and still matched
`a01a754`; the candidate target did not already exist. No parallel work was overwritten.
