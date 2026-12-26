---
name: c4-plan
description: Use in MIBEL-Ops before implementing any task that adds or changes a node, container, component, group of classes, data contract or flow between parts of the system, and when closing such a task. Draws the C4 diagrams of the plan in docs/03_diagrams.md (AGENTS.md §9.1 and §10), stops for the maintainer's OK, and at the end turns the plan diagrams into as-built diagrams.
---

# C4 plan for MIBEL-Ops

The maintainer reviews the design by zooming into C4 diagrams **before** any code exists. This skill
applies [AGENTS.md](../../../AGENTS.md) §9.1 and §10. If they disagree with this file, AGENTS.md wins.

## Phase 1 · Plan (before writing any code)

1. Read `docs/STATUS.md`, AGENTS.md §9–§10, and §1 *How to read these diagrams* of `docs/03_diagrams.md`
   (legend and `classDef` block to copy).
2. Classify the change with the table of AGENTS.md §10.3 and decide which diagrams it needs.
   A change inside one function, a fix or a rename needs none: say so and skip to normal work.
3. Read the code and the existing diagrams of the affected containers and components, so the plan starts
   from what really exists (names exactly as in the code and in the other levels).
4. Edit `docs/03_diagrams.md` in place, in the section each diagram belongs to:
   - elements to add → `:::new`; to modify → `:::changed`; to delete → `:::removed`;
   - untouched neighbours stay with their normal style, only as context;
   - every element: name, `[type: technology]`, one-line responsibility; every arrow: verb (+ protocol at L2);
   - a section that does not exist yet (e.g. *Components · Consumer*) is created with the standard heading.
5. Reply to the maintainer, in Spanish, with:
   - the list of classes/functions to create or change, one line each (§9.1);
   - the diagrams touched, with links to their sections;
   - every open decision, as questions;
   then **stop and wait for the OK**. Do not write code in the same turn.

## Phase 2 · During the work

- Before the code of each increment, send the increment report (*informe de incremento*) of AGENTS.md §9.2
  (where we are, scope, diagrams with an excerpt and explanation, files, decisions with a recommendation,
  tests, how we proceed) and wait for the answer.

- The approved diagram is the contract. If the implementation needs a different element, relation or
  responsibility, stop, update the diagram (still marked) and ask before continuing.

## Phase 3 · Close (when the maintainer accepts the last increment)

1. Turn plan diagrams into as-built diagrams: remove `:::new` / `:::changed`, delete `:::removed`
   elements, remove `:::planned` from what now exists.
2. Check names and relations against the code once more (imports, calls, protocols).
3. Update the level index of §1 if a new section was added (e.g. a new L3), and `docs/STATUS.md`.
4. In the final reply, item 5 of AGENTS.md §6: which diagrams changed.

## Rules

- Mermaid `flowchart` only (not the experimental `C4Context` syntax): it renders on GitHub and lays out well.
- Everything stored is in English (AGENTS.md §2); replies to the maintainer in Spanish.
- No hostnames, VPN addresses or personal data in diagrams (AGENTS.md §3).
- Keep each diagram readable: about 15 elements at most; split into two diagrams rather than crowd one.
