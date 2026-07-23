# ADR-0001: Smart Operations Hub POC Architecture

**Status:** Proposed  
**Date:** 2026-07-23  
**Deciders:** POC owner, Fabric developer, stakeholder reviewer

## Context

We need a from-scratch Microsoft Fabric POC that looks and feels like a real solution, not a repackaged version of an existing workspace. The POC must be easy to explain, easy to demo, and strong enough to justify future expansion.

The main constraints are:

- start from a clean folder and a separate lakehouse
- show a complete end-to-end flow
- keep the solution simple enough to build quickly
- include scheduled refresh so it behaves like a living system

## Decision

Build a support ticket operations POC with a Fabric lakehouse architecture using bronze, silver, and gold layers.

The implementation will use:

- one dedicated workspace folder
- one dedicated lakehouse
- notebooks for ingestion, transformation, validation, and demo queries
- a pipeline to orchestrate refresh
- a GitHub Actions schedule to document the refresh cadence

## Options Considered

### Option A: Support Ticket Operations Hub

| Dimension | Assessment |
|-----------|------------|
| Complexity | Low |
| Cost | Low |
| Scalability | High |
| Team familiarity | High |

**Pros:**

- easy to explain
- naturally produces KPIs like backlog, SLA breach rate, and resolution time
- works well with synthetic or sample data
- demo story is clear to non-technical stakeholders

**Cons:**

- less flashy than an AI-heavy concept
- requires careful presentation to feel differentiated

### Option B: AI Assistant over Curated Data

| Dimension | Assessment |
|-----------|------------|
| Complexity | Medium |
| Cost | Medium |
| Scalability | Medium |
| Team familiarity | Medium |

**Pros:**

- more visually impressive
- can be presented as a modern Fabric-powered assistant

**Cons:**

- higher dependency on model quality and prompt tuning
- can distract from the core data platform story

### Option C: Pure Dashboard POC

| Dimension | Assessment |
|-----------|------------|
| Complexity | Low |
| Cost | Low |
| Scalability | Medium |
| Team familiarity | High |

**Pros:**

- fastest to deliver
- easy to maintain

**Cons:**

- too thin for a strong “from scratch” architecture story
- weak on automation and governance

## Trade-off Analysis

Option A gives the best balance of clarity, completeness, and build speed. It demonstrates platform thinking without overcomplicating the first release. Option B can be layered on later if the stakeholder wants more wow factor. Option C is easy but too narrow for the ask.

## Consequences

- we get a clean, credible demo path
- the solution can grow into a broader data product later
- we will need to add richer source ingestion or an assistant layer if the audience wants more sophistication

## Action Items

1. [ ] Create the Fabric workspace folder and lakehouse
2. [ ] Implement bronze, silver, gold notebook logic
3. [ ] Add data quality checks and a quarantine path
4. [ ] Configure the refresh pipeline and schedule
5. [ ] Publish the demo script and handoff notes

