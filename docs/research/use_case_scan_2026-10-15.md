# Use-Case Evidence Scan (2026-10-15)

Not canonical. Input to the use-case validation the owner is running before Section 5 of the ledger changes. Method: web searches plus opened sources (HN, GitHub issues, vendor blogs, one arXiv paper). Many sources are single-author blogs, some are "representative examples," and none give frequency across the market. They show the mechanisms are real, not how often they happen or what buyers pay.

## Tally

| Case | Incidents found | Quantified damage | Source quality |
|---|---|---|---|
| Destructive writes | PocketOS (Cursor/Claude deleted Railway prod volume and backups, 9 s, ~30 h outage); DataTalks.Club (`terraform destroy` on prod, 24 h recovery) | Outage and recovery days, no dollar figure | Strong: founder posts, Guardian, Computing, DevOps.com, HN threads |
| Runaway spend and loops | $47K LangChain A2A loop (11 days); $82K GCP retry loop (56 h); $6.5K duplicate CloudFormation stacks; $3.2K loop (labelled a representative example) | $3K to $82K each | Mixed: $47K has several secondary writeups; $82K and $6.5K are single vendor or aggregator pages, unverified |
| Duplicate refunds, charges, tickets, emails | 41 duplicate refunds, $6,380 (53 min); 312 customers double charged; 9 duplicate charges and emails in a week; 18 accounts double credited (webhook) | Up to ~$6K cited | Single-author blogs; the refund one is the most detailed |
| Duplicate tool calls from the framework | LangGraph #7417 (long tool re-run from checkpoint), #9185 (resume re-runs a tool after the charge committed), #8702 (docs request); CrewAI #5802; Stripe `ai` #402 | None | Strong: maintainers acknowledge, several users report |
| Orphaned cloud resources | Only teardown-leak issues from infra projects (NVIDIA aicr, ai-on-eks); no agent-caused incident with a cost | ~$18/month per leaked ELB | Weak for agents |
| Duplicate CRM records, emails | One essay (Trufyre) on non-reversible agent emails and CRM writes | None | Weak, opinion |

## Findings that matter

1. **The duplicate problem is documented by the frameworks themselves.** LangGraph's docs treat nodes as at-least-once and say idempotency belongs to the application. CrewAI and Stripe `ai` have open issues for the same gap. Our position (durable intent claim above the tool, probe, then retry) is what commenters keep proposing in those threads.
2. **Peer-reviewed numbers, with a caveat.** The arXiv paper "Where Does Exactly-Once Live?" (2609.29095, 25,930 graded episodes) finds frontier models rarely duplicate a write after a lost acknowledgement (0.5% on timeout, 8% on a misleading 500). They read back first. Weaker models fail much more. When the original request is still in flight, duplicates reach 56%, and 74% under redelivery. Production harnesses behave almost the same as a minimal scaffold, and client-side retry middleware cuts exactly-once success from 72% to 50%. **Implication for us:** our vanilla demo prompt tells the agent to retry until the invoice looks paid, which inflates the double-charge rate. Frontier models may not double charge on a plain lost response. The stronger claim is late commits, redelivery, and framework replay, not "models retry blindly."
3. **Destructive writes are the best-documented pain, and the root cause in both cases was credentials.** PocketOS had an over-privileged token found in an unrelated file; DataTalks.Club gave the agent unrestricted AWS access. HN commenters named the fix themselves (scoped tokens, separate backup credentials). This supports Debt-016 and Debt-024 more than approval gating.
4. **Runaway spend is large and recurring, and not in the MVP.** Every incident lacked a per-conversation or per-credential spend cap and a loop detector. Both are post-MVP in the spec (loop detection) or not planned (spend caps). Worth an owner decision.
5. **Orphaned resources have the thinnest evidence.** Nothing found ties an agent's failed workflow to a leaked-resource bill. The Terraform incident started with duplicates, so it is closer to destructive writes. This is the case I would validate hardest, since it is our stated second wedge.

## Adjacent products seen (not researched)

`hasp` (credential broker for agents), Realm (inline action gate), `swarmproof/agent-postmortems` (incident catalog), SAAX "commitment identifiers" (dev.to), `bluewave` (scope specs, HN comment), Vectara `awesome-agent-failures`. Several GitHub commenters are building their own claim stores. Treat all as possible competitors, partners, or interview candidates.

## Target list for outreach (public authors and participants)

Contact only through the public channel each person already used.

**Incident authors (best first conversations)**
- Jer Crane, PocketOS (X: @lifeof_jer)
- Alexey Grigorev, DataTalks.Club (aishippinglabs.com)
- Darshan Turakhia, 41 duplicate refunds (darshanturakhia.com)
- James O'Connor, duplicate charges and emails (dev.to)
- Huifer, TanStack Ship webhook duplicates (tanstackship.com)
- Gabriel Anhaia, $47K loop postmortem (dev.to)

**Builders already hand-rolling the fix (may buy, may compete)**
- Commenters on langchain-ai/langgraph #7417, #8702, #9185 and crewAIInc/crewAI #5802 (the handles are on those pages)
- Author of the PR in the LangGraph #8702 thread asking whether an execution boundary "would remove meaningful glue code" (a direct market question; answer it publicly)
- Authors of the dev.to "retry-storm" and SAAX posts

**Communities for broader asks**
- LangChain forum and CrewAI community forum (post a short "what broke in the last 90 days" question)
- Hacker News threads 47911524 and 47924586 (active, on topic)
- r/LangChain, r/ClaudeAI, r/devops, r/aws

## Interview questions (draft)

1. What was the last agent action you had to undo or clean up? What did it cost in time and money?
2. How did you find out: a customer, a bill, a log?
3. What did you build to stop it, and how long did it take?
4. Which would you pay for: duplicate protection, spend caps, delete approval, audit trail, rollback? Which is a budget line today?
5. Who signs off on that purchase (platform, security, finance)?
6. What would make you refuse to put a runtime between your agent and your providers?
7. (Two-sided strategy, added 2026-10-15) If a tool ran beside your agent for a week and produced a report of what it would have blocked, without blocking anything, would you send that report to your security lead? Who would you send it to, and what would they do with it?

## Suggested next step

Pick the five incident authors above plus three GitHub commenters, send a two-line note with a specific question (question 1 or 4), and log answers against the use cases in this table.
