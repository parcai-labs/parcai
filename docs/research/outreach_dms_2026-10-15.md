# Outreach Drafts (2026-10-15)

Drafts only; nothing is sent. Replace `[name]` and `[one line on what you are building]`. Use each person's public channel (X, the blog's contact page, or a comment on the issue they posted). Be honest that this is early research. Do not claim a product exists or imply any result. Keep each message to two or three sentences. Ask one question.

Ground rules: no pitch, no link in the first message, offer a 15-minute call or a written reply, and offer to share the notes back.

## Incident authors

**Jer Crane, PocketOS (X, @lifeof_jer)**
> Hi Jer, I read your post on the Railway deletion. I'm researching how teams limit what coding agents can do against production, and yours is the clearest account I've seen. One question: after it happened, what did you change first, and what would you have paid for on day one to prevent it? Happy to share what I learn from other teams.

**Alexey Grigorev, DataTalks.Club (aishippinglabs.com contact)**
> Hi Alexey, thanks for writing up the Terraform incident in such detail. I'm researching how teams keep agents from damaging production infrastructure. You ended up banning the agent from running Terraform. Would you have kept using it if something had blocked destroy without approval, or was the lesson that agents shouldn't touch it at all?

**Darshan Turakhia, 41 duplicate refunds (darshanturakhia.com contact)**
> Hi Darshan, your refund postmortem is the best case I've found of a retry duplicating a payment action. I'm researching how teams stop agents from repeating side effects. You fixed it with an idempotency key and an hourly check. How long did that take to build, and would you rather have bought it?

**James O'Connor, duplicate charges and emails (dev.to)**
> Hi James, your post on the retried tool call resonated. I'm researching how teams handle duplicate side effects from agents. You found 9 duplicates in a week. How did you decide where to put the fix, and does it cover every tool, or only the ones you know about?

**Huifer, TanStack Ship webhook duplicates (tanstackship.com contact)**
> Hi, I read your postmortem on the duplicate credits. I'm researching how teams protect billing from repeated deliveries and agent retries. After the fix, did you ever consider a shared layer for this, or did it feel like a one-off in your handler?

## Builders already working on the fix

Post these as a reply on the thread where they already commented, so the message is public and on topic. Handles come from `crewAIInc/crewAI` issue #5802.

**azender1 (GitHub, crewAI #5802)**
> Your point that in-memory dedup fails when a retry lands on a new worker matches what I keep seeing. I'm researching how teams handle this in production. Do you run your own claim store today, and what would make you adopt a shared one instead of maintaining yours?

**giskard09 (GitHub, crewAI #5802 and the Stripe `ai` thread)**
> Thanks for the detail on tying pre-execution checks to receipts. I'm researching the same boundary. Where does your approach stop working, and what would you want from a layer below the framework?

**One more commenter from langchain-ai/langgraph #7417 or #8702** (pick someone who describes running this in production)
> You described claiming the key before the tool runs. I'm researching whether teams would adopt this as a shared layer or keep it in application code. What would decide it for your team?

## Follow-up after a reply (second message, if they answer)

> Thanks. One more, if you're willing: if a tool ran beside your agent for a week and produced a report of what it would have blocked, without blocking anything, would you show it to your security lead? Who would that be?

## Log

Track each contact: name, channel, date sent, reply, answers to questions 1, 4, and 7 from `use_case_scan_2026-10-15.md`.
