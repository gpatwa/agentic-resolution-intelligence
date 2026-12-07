# Support agent autonomy: scope

Status: **Proposal.** Written 2026-12-07 from `main` at `806c2c3`. Nothing here is built or approved. Which actions may run
without a person, and the thresholds that let an action earn that, are the owner's decisions (section 8).

## 1. Goal

Make Resolution Intelligence a **supervised support-operations agent**: it acts **on its own for most work**, where a
mistake is internal, small and reversible, and **waits for a person on critical flows**, where a mistake reaches a
customer, money, security or many tickets at once. It works toward a measurable goal (fewer repeat tickets per issue) and
checks whether its actions achieved it.

The owner's words (2026-12-07): "Agent should do both autonomous for most part where human is not required and human
approval for critical flow."

## 2. What exists today (read from the code)

| Piece | State | Where |
|---|---|---|
| Typed command contract | Built: command types, risk level, approval requirement, evidence IDs (required), idempotency key, tenant and principal context. Medium and high risk must require approval | `services/api/app/support/commands.py` |
| Deterministic policy gate | Built: low risk -> permit, medium -> human review, high -> deny. A proposal that claims lower risk than its type's baseline is escalated to review, so **the model cannot talk an action down** | `services/api/app/support/command_policy.py` |
| Action lifecycle | Built: proposals, approve/reject, `ready_to_execute`, execute, audit | `services/api/app/routes/support.py` (`/actions...`) |
| Execution | **Mock.** `_mock_support_action_execution` marks the action executed and changes nothing anywhere | same file |
| Helpdesk connectors | **Read only.** Zendesk and Intercom (direct or via Nango) list tickets, comments and articles; no write method exists | `services/api/app/support_integrations/clients.py` |
| Repeat-issue detection | Built, **heuristic** (tags and subject words, no model) | `services/api/app/support/insights.py` |
| Resolution drafting | Built: model drafts a cited plan from tickets, comments and articles | `services/api/app/support/resolver.py` |
| Agent loop for answering | Built (LangGraph: clarify, plan, retrieve, tools incl. MCP, evaluate, respond) | `services/api/app/agents/` |
| Outcome measurement | **Missing.** Deflection is an estimate from the sample; nothing checks whether an action reduced tickets | |
| Engineering link | **Missing.** No bug/incident tracker integration; a GitHub MCP server is in the catalog, unused by support | `services/api/app/mcp/catalog.py` |

The design below extends these pieces; it does not replace them.

## 3. Autonomy model

The **policy decides** whether an action runs autonomously, never the model. The model proposes; a deterministic gate
classifies; the tier decides who acts.

| Tier | Who acts | Examples | Why |
|---|---|---|---|
| **0. Observe and analyse** | Agent, always | Read and sync tickets, cluster repeats, draft playbooks, score evidence, plan | No writes anywhere |
| **1. Autonomous** | Agent, no person | Internal note on a ticket; add tags; link related tickets; draft a help article **as an unpublished draft**; open or comment on an engineering issue with evidence | Internal only, small, reversible, audited |
| **2. Human approval (critical)** | Agent proposes, a person approves, then the agent executes | Anything a customer sees (reply, publish an article, customer-facing macro); solving or closing tickets; reassigning or reprioritising; any action on billing, security, legal, account-access or VIP tickets; bulk actions above a limit; any action below the confidence threshold; the first runs of a new action type for a tenant | A mistake reaches a customer, money or security, or is hard to undo |
| **3. Never** | Nobody through the agent | Delete tickets or data, change permissions or users, refunds and payments, account changes | Out of scope for an agent |

**Signals the gate uses to move an action up a tier** (each one only escalates, never lowers): ticket category
(billing, security, legal, access), customer tier or VIP flag, sentiment or churn risk, number of tickets affected,
model confidence and evidence count, whether the action type has earned autonomy for this tenant (section 5), and
the tenant's own overrides.

**Default for a new tenant: conservative.** Only tier 0 and a short tier 1 list (internal note, tags, link related)
run autonomously; everything else needs approval until it earns autonomy.

## 4. Guardrails on autonomous actions

- **Evidence required** (already enforced): no action without cited evidence IDs.
- **Idempotency** (the key exists): the executor records it in the target system so a retry never acts twice.
- **Reversible by design**: every tier 1 action has a compensating action (remove tag, redact or follow-up note, close
  the draft, close the issue) and a one-click undo in the UI.
- **Limits per tenant**: actions per hour, tickets per action, daily budget; over the limit -> becomes tier 2.
- **Kill switch** per tenant and per action type, and a **circuit breaker** that pauses an action type after repeated
  failures or undo spikes.
- **Full audit**: who or what proposed, the policy decision and reason, the evidence, the executor's request ID, the
  result, and any undo.
- **Dry run / shadow**: any action type can run in shadow (record what it *would* do, do nothing).

## 5. How an action earns autonomy (and loses it)

1. **Shadow**: the agent records what it would do; people keep working as today.
2. **Measured**: compare shadow actions with what people actually did, plus reviewer ratings, per action type and tenant.
3. **Promote**: when precision and volume meet **owner-approved thresholds**, the action type becomes autonomous for that
   tenant. The promotion is recorded with the owner's approval.
4. **Demote automatically** when precision drops, undo rate rises, or the circuit breaker trips; it falls back to
   approval and the owner is notified.

## 6. Closing the loop (the part that makes it operational excellence)

- **Goal per repeat cluster**: "reduce weekly tickets for this issue by N%".
- **Act**: playbook to agents, draft help article (approval to publish), open an engineering issue with the evidence.
- **Measure**: track the cluster's ticket volume before and after each action and after the linked engineering fix ships.
- **Re-plan**: if volume does not fall, the agent proposes the next action or escalates to a person with the data.
- **Report**: per cluster and per tenant, what was done, what changed, and how confident the measurement is.

## 7. Packets (each with its own acceptance evidence)

| Packet | Work | Evidence required | Gate |
|---|---|---|---|
| **AG-1 Executor** | Replace the mock with an `ActionExecutor` interface, a fake executor for tests, and one real write: Zendesk internal note (`public=false`), idempotent, audited, with a compensating action | Unit tests with the fake; one note written to a **sandbox** Zendesk and undone; audit record matches | Owner: sandbox account (8.4) |
| **AG-2 Autonomy policy v2** | Tiers, escalation signals, per-tenant autonomy config and overrides; new command types (`add_tags`, `link_related`, `draft_article`, `create_engineering_issue`, `publish_article`); policy stays deterministic and only escalates | Table-driven tests for every type x signal; a test that no model output can lower a tier | Owner: default tier lists (8.1) |
| **AG-3 Autonomous runner** | Executes permitted tier 1 actions with limits, kill switch, circuit breaker and shadow mode; everything else goes to the approval queue | Tests for limits, kill switch, breaker, idempotent retry, shadow records | None (local) |
| **AG-4 Approval inbox** | Critical-flow queue in the support web app: evidence, policy reason, approve/reject/edit, expiry, notifications | UI tests; an approved action executes, a rejected one never does | None (local) |
| **AG-5 Engineering link** | Create or attach an issue in the bug tracker (GitHub first unless the owner picks Jira/Linear) from a repeat cluster, with evidence and a back-link; track its state | Issue created in a sandbox repository and linked to the cluster | Owner: tracker choice (8.3) |
| **AG-6 Outcome measurement** | Per-cluster volume before/after each action and after the linked fix; report with confidence | Tests on synthetic timelines; report reproduces known effects | None (local) |
| **AG-7 Earned autonomy** | Shadow comparison, promotion with recorded owner approval, automatic demotion | Tests for promote and demote; promotion refuses without a recorded approval | Owner: thresholds (8.2) |
| **AG-8 Semantic clustering** | Replace subject/tag heuristics with embedding-based clustering (keep the heuristic as fallback) | Better precision on a labelled sample than the heuristic | None (local) |
| **AG-9 Live validation** | Run on real tickets from one tenant in shadow, then with the approved tier 1 list | Shadow precision report; first autonomous actions audited | Owner: go/no-go |

Order: AG-1, AG-2, AG-3 and AG-4 make the agent act safely; AG-5 and AG-6 close the loop; AG-7 and AG-8 make it earn and
scale; AG-9 proves it on real data. AG-1 to AG-4 and AG-6 to AG-8 need no cloud change.

## 8. Decisions for the owner

1. **Default autonomous list** (tier 1) for a new tenant. Proposed: internal note, tags, link related tickets. Add
   unpublished article drafts and engineering issues?
2. **Thresholds** to promote an action type to autonomous (for example minimum shadow volume and precision), and the
   demotion triggers.
3. **Bug tracker first:** GitHub, Jira or Linear.
4. **Helpdesk sandbox** for AG-1 and AG-5 (a Zendesk or Intercom test account and its credentials, supplied by the
   owner; never stored in the repository).
5. **Critical-flow list** beyond the proposal in section 3 (for example: any ticket from a named enterprise account).
6. Whether "customer reply" stays human-approved permanently, or may earn autonomy later for narrow cases
   (the PRD's v1 non-goals exclude autonomous customer replies).

## 9. Risks

- **Wrong action at scale**: limited by tier 1 scope, per-tenant limits, circuit breaker and undo.
- **Prompt injection from ticket text**: ticket content is untrusted data; the policy gate is deterministic and only
  escalates; parameters are bounded scalars (already enforced by the contract).
- **Measurement that flatters**: ticket volume moves for many reasons; reports must show uncertainty and the comparison
  window, and the owner approves the method.
- **Connector permissions**: write scopes on a customer's helpdesk are sensitive; request the narrowest scopes and show
  them at connect time.
- **Not proven yet**: no answer-quality evaluation or ticket-reduction result exists today; AG-9 is the first evidence.
