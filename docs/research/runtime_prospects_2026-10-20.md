# Agent runtime prospect screen — 20 October 2026

Owner direction: stay with the agent runtime. No age cutoff; recent firsthand reports preferred. Six company contacts below, ordered by reported publication date where available. These are research prospects, not confirmed buyers or design partners. DOSS is explicitly conditional because its published incident is not tied to an agent. Strada has a source-access limitation.

## Verification standard

Checked company/product, named person's affiliation, report text, publication-date reliability, public contact route, existing mitigation and runtime fit. Reports are self-reported, including vendor-hosted customer accounts; incidents were not independently audited. Publication dates are not incident dates. Buying capacity is an inference from commercial operations and infrastructure adoption; no willingness to pay, available budget, or current unmet need has been verified.

Use the linked LinkedIn profile for a connection request or DM/InMail if available. Profiles are public contact routes; DM availability was not tested. No guessed emails. Nothing sent. Drafts describe a product in development, not guarantees already shipped. Any integration depends on provider-specific idempotency/probe support and routing writes through the runtime.

## 1. PostHog — Alessandro Pogliaghi

- **Role:** Engineer; coauthor of the runtime write-up.
- **Report date (sourced unless flagged):** 8 October 2026.
- **Public contact:** [LinkedIn](https://ie.linkedin.com/in/alessandro-pogliaghi).
- **Evidence:** PostHog builds product-development agents. Its team reports fragile agent runs tied to launching processes, deployment interruption and duplicate Slack delivery handling. [Report](https://posthog.com/blog/cloud-agents-runtime).
- **Runtime fit / existing fix:** Conditional. Temporal and Modal now handle run survival. Ask about remaining external-write reconciliation; our runtime does not replace sandbox orchestration.
- **Commercial qualification:** Commercial product company already buying infrastructure; plausible budget is an inference, not a verified allocation.

**Title:** Duplicate Slack sends after a recovered agent run

**Draft message**

> Hi Alessandro — your cloud-agents write-up caught my eye, especially recovery and duplicate Slack delivery. I’m building a runtime for safe external actions after timeouts. With Temporal and Modal handling runs, what write-side safeguards still live in your own code? Open to a brief chat?

## 2. Strada — Arash Khazaei

- **Role:** Cofounder and CTO.
- **Report date (sourced unless flagged):** 27 August 2026 — date on accessible case-study copy; see source caveat.
- **Public contact:** [LinkedIn](https://www.linkedin.com/in/arash-k).
- **Evidence:** Insurance agents write to operational systems. The customer account describes conflicting responses from concurrent workflows and recovery from provider rate limits, plus the requirement to avoid resending email on replay. [Report](https://temporal.click/resources/case-studies/strada).
- **Runtime fit / existing fix:** Strong workflow relevance, unverified remaining need. Already uses Temporal. Ask about uncertain external writes, not replacing its orchestration. Browser-only systems may lack the APIs our adapters need.
- **Commercial qualification:** CTO publicly endorses the case and describes enterprise insurance customers. Buying capacity is inferred; budget unconfirmed.

**Title:** Replay-safe email — what Temporal still leaves to you

**Draft message**

> Hi Arash — I read Strada’s account of shared-context conflicts and replay-safe email. I’m building a runtime for deduplication and reconciling uncertain provider outcomes. After adopting Temporal, which policy-system writes still need custom recovery or manual checking? Would you compare notes briefly?

## 3. Superhuman — Igor Tarpan

- **Role:** Security Intelligence Engineer; report author.
- **Report date (sourced unless flagged):** 18 August 2026.
- **Public contact:** [LinkedIn](https://www.linkedin.com/in/igor-tarpan).
- **Evidence:** Internal security agents repeatedly handed investigations back to triage, duplicating work until the queue spiked overnight. The team added upstream-event idempotency keys. [Report](https://blog.superhuman.com/new-threats-demand-new-approaches-how-superhuman-security-engineers-use-ai/).
- **Runtime fit / existing fix:** Direct agent failure; fixed in-house. Event-level deduplication differs from our exact-action matching. Validate remaining tool-write exposure before claiming our kernel prevents this loop.
- **Commercial qualification:** Established commercial company with a dedicated security engineering team. Igor is a practitioner contact; budget authority unverified.

**Title:** The overnight queue spike from the triage loop

**Draft message**

> Hi Igor — your account of the triage/investigation loop and overnight queue spike stood out. I’m building an execution runtime for safer agent tool actions. Since adding event-level idempotency, which retry or handoff safeguards still take ongoing maintenance? I’d value a brief conversation.

## 4. Sherlocks AI — Akshat Sandhaliya

- **Role:** Cofounder and CTO; report author.
- **Report date (sourced unless flagged):** 7 July 2026.
- **Public contact:** [LinkedIn](https://www.linkedin.com/in/akshat-sandhaliya-a335a2189).
- **Evidence:** AI SRE agents lost investigations on server restart. The CTO explicitly explains that retried Temporal Activities still require idempotency for Slack threads and RCA posts. [Report](https://temporal.io/blog/how-sherlocks-ai-uses-temporal-to-orchestrate-ai-agents-for-incident-resolution?trk=public_post_comment-text).
- **Runtime fit / existing fix:** Best direct discussion of the provider-action boundary. Temporal already handles execution durability; remaining per-integration recovery work and remediation permissions need confirmation.
- **Commercial qualification:** Named business customers and Temporal Cloud use support plausible buying capacity. No confirmed budget for an additional runtime.

**Title:** Idempotency for Slack threads and RCA posts

**Draft message**

> Hi Akshat — your Temporal post’s point about idempotency for Slack threads and RCA updates matches what I’m working on. I’m building a runtime to reconcile uncertain tool outcomes and prevent duplicate actions. Which guarantees do you still maintain per integration, especially around remediation? Open to a brief chat?

## 5. Nooks — Pranali Vani

- **Role:** Applied ML Engineer; engineering report author.
- **Report date (sourced unless flagged):** 8 April 2026 customer case; engineering article original date unresolved.
- **Public contact:** [LinkedIn](https://www.linkedin.com/in/pranali-vani).
- **Evidence:** Sales agents and CRM integrations. Its customer account describes recurring external API errors and substantial failure triage; Pranali separately reports overlapping signal jobs duplicating work and inference spend. [Report](https://temporal.io/resources/case-studies/nooks). [Additional source](https://www.nooks.ai/blog-posts/behind-ai-sequencing-rising-above-nested-parallelism).
- **Runtime fit / existing fix:** External CRM writes are relevant; inference scheduling and CPU bottlenecks are not our runtime’s scope. Already uses Temporal and custom locks; remaining write-side pain unverified.
- **Commercial qualification:** Named business customers and managed-infrastructure adoption suggest capacity. Pranali is a technical introduction, not a verified budget owner.

**Title:** Overlapping signal jobs and the CRM writes

**Draft message**

> Hi Pranali — I read your signal-pipeline write-up and Nooks’ CRM reliability case. I’m building a runtime for deduplication and recovery of external tool writes. Is coordination around CRM updates still custom, or are Temporal and your locking sufficient? Would you compare notes briefly?

## 6. DOSS — Arnav Mishra

- **Role:** Cofounder and CTO.
- **Report date (sourced unless flagged):** Undated customer case — recency unverified.
- **Public contact:** [LinkedIn](https://www.linkedin.com/in/arnav-mishra).
- **Evidence:** Business operations software with an action-taking Dossbot. Its workflow-engine case describes stuck jobs and manual queue/database cleanup that temporarily disrupted customers. [Report](https://restate.dev/use-cases/doss). [Additional source](https://www.doss.com/).
- **Runtime fit / existing fix:** Conditional sixth prospect. This is workflow pain, not a verified agent-triggered incident. Already moved to Restate; ask whether Dossbot/provider integrations still require custom safeguards.
- **Commercial qualification:** Commercial customers and Restate Managed Cloud demonstrate buying infrastructure, but not willingness to buy our runtime. Arnav’s authorship of the customer case is unverified.

**Title:** The queue cleanup your team wanted to stop owning

**Draft message**

> Hi Arnav — DOSS’ Restate case describes manual queue and database cleanup your team wanted to stop owning. I’m building a runtime for safe external actions. With Restate handling durability, what recovery or approval logic remains custom around Dossbot and ERP integrations? I’d value a brief comparison.

## Date and source caveats

- Strada: the full text was accessible at temporal.click, not the canonical temporal.io URL. Domain ownership was not verified. [Arash's LinkedIn profile](https://www.linkedin.com/in/arash-k) independently shares and endorses the same named case and Temporal adoption, but does not independently authenticate every detail or the displayed August date. Treat the date/order and detailed case claims as provisional until the canonical source is accessible.
- Nooks: the engineering page currently displays 13 September 2026, but search metadata and the author's earlier sharing indicate older circulation. Do not market it as a September incident. The separately dated Temporal customer case is 8 April 2026; that is the conservative ordering anchor.
- DOSS: no publication date established for the Restate case. It does not name Arnav as reporter or establish that an agent caused the failure. [His public post identifies his CTO role](https://www.linkedin.com/posts/arnav-mishra_the-next-generation-of-software-companies-activity-7470861332938899456-ivzU); the product site establishes Dossbot takes approved actions. This is a conditional introduction, not a fully qualified firsthand agent-incident lead.

## Corrections to earlier lists

- Remove BridgeMind/Matthew Miller, Ignazio De Santis and Anton Dziatkovskii from this buyer shortlist: agent-infrastructure overlap conflicts with the requested segment.
- Remove PocketOS/Jer Crane and DataTalks.Club/Alexey Grigorev: the cited incidents concern using coding agents, not failures of agents those companies build as applications.
- Remove Darshan Turakhia/Rheo attribution: could not establish that the reported refund agent belonged to Rheo. Employment alone does not establish incident ownership.
- Remove unnamed-client consultant reports as direct buyer contacts; do not assign the client's incident to the consultant's company.
- Do not present Fini, Decagon, Brainfish, Ada or Caterpillar as verified firsthand-pain leads from the previously supplied evidence.

## Recommended qualification order (judgment, not a measured score)

Start with Sherlocks AI for explicit per-integration idempotency, Superhuman for a concrete agent loop and custom controls, and Strada for operational writes (after resolving the case-source caveat). Use PostHog and Nooks to test whether external-write protection remains painful alongside their current infrastructure. DOSS is exploratory and should not count as a verified agent-incident lead.

Ask for a recent example, the existing fix, remaining maintenance hours, affected provider/tool, who owns purchasing, and whether they would buy rather than maintain the missing guarantee. A Temporal/Restate success story proves historical buy-versus-build behavior, not an opening to displace it. Do not claim all six satisfy every criterion; current unmet runtime demand is unverified for all six.

