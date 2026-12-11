# AGENTS.md

Project-specific guidance for AI coding agents.

## Design and verification

- Read [`DESIGN.md`](DESIGN.md) before changing a user-facing view. For changes
  to shared navigation, visual tokens, or page structure, record the operator
  task, affected journeys, visible hierarchy, and state transitions in the
  issue before implementation. Show the real reference screen or interaction
  behind each consequential pattern you adopt or reject. Documentation and
  static images do not establish interaction behavior.
- Keep product-level color and type roles consistent with the Astryx theme.
  For navigation, show how destinations belong to their area and how users
  reach siblings, ancestors, and exact details without losing work context.
  Use Agent Board as the product name and Web UI for the surface.
- Verify reflow as the window changes, not just at fixed screenshot widths.
  Check maximized, intermediate, and narrow layouts, zoom, and realistic long
  content. Exercise breakpoint transitions with pointer and keyboard. Verify
  what moves or collapses, what space the work gains, and whether scope,
  selection, scrolling, and focus survive. Check denied and unavailable states
  separately from empty results.
- Before propagating shared navigation, theme, or layout changes, start the
  production build, open the authenticated Web UI in a headed browser, and
  make the preview available to the user. Give a separate reviewer the task,
  URL, role, and authorized fixture without prescribing clicks. Record the
  revision, observations, blockers, and unverified cases.
- Cover affected layout, focus, scope, and routes in the existing test harness.
- Use Storybook for isolated visual states, automated tests for specific
  regressions, and the authenticated app for service and usability claims.
  An automated pass or a screenshot cannot replace a use-case verdict. Keep
  service credentials and the SDK server-side.

For UI design work, read the [Impeccable skill](.agents/skills/impeccable/SKILL.md)
and run its `context` command from `ui/` so it finds `DESIGN.md`. Use
`.agents/skills/impeccable/scripts/impeccable context` on POSIX or the `.cmd` launcher
on Windows. Impeccable supplements Astryx and authenticated browser verification.
The project-local skill is pinned to [Impeccable `skill-v4.13.8`](https://github.com/pbakaus/impeccable/tree/246123e2cff965b81ae1faafcacd793fb3fea470/.agents/skills/impeccable);
no automatic hooks are installed.

<!-- ASTRYX:START -->

Astryx v0.7.22 · 178 components
CLI: run every command as `npx astryx <cmd>` (shown below as `astryx ...`).

SETUP (once, in app entry e.g. main.tsx) — without these, components render unstyled:
import "@astryxdesign/core/reset.css";
import "@astryxdesign/core/astryx.css";

WORKFLOW — start every page from a template, never from scratch:

1. `astryx build "<idea>"` — names the template to scaffold from and the parts it lacks.
2. `astryx template <name> <path>` — scaffold it; keep its frame, gap and padding; replace the content.
3. `astryx component <Name>` to read props before using one; `astryx template <Block>` prints a block example to read for a part it lacks. Astryx names differ from other libraries: buttons, badges, tokens and tabs take their text in `label` (Text, Heading and Link take children), booleans start with `is` or `has` (`isOpen`, `isDisabled`), and every input takes `value` and `onChange`.
   Changing an existing page? Keep it: skip step 2 and add components inside its sections; read a block example when it helps.
   Before you deliver a build, run `astryx doctor --built <dir>`; don't deliver it if it fails.
   When asked to share a page as one file, run `astryx experimental export <page.tsx>`: the file opens anywhere and its controls work; `--reverse` gets the source back.

RULES:

- No <div> — components handle all layout and spacing.
- Read `astryx docs layout` before changing a template's frame.
- Dense data = rows (Table, List/Item), not Card-wrapped lists. Badge = counts only.
- Style with component props first, then the xstyle prop / StyleX tokens. No raw hex/px.
- Palettes and custom colors go through the theme, never :root overrides; so does a denser or roomier app, never gap and padding changes page by page. A change to one kind of part (the sidebar, its selected item, the gaps in a form) is a theme change too, not props on one page. Run `astryx theme add <slug>` to import; in code, extend an imported theme to customize it; `theme eject <slug>` only forks source. See `astryx docs theme`.
- SELF-CHECK: re-read the file; replace any className=, style={{…}}, raw <div>/<span>, imported .css/@apply, or hardcoded #hex/px with the component or the xstyle prop + a token.

`astryx help` lists every command. Key ones beyond the workflow:
search "<query>" find any component / hook / doc / template
discover <words> integrations you could add
docs <topic> getting-started, principles, tokens, theme … (`astryx docs` lists all)
docs cli commands and API reference
docs authoring build an integration package, and every field it holds
upgrade --from <old version> --apply run after a dependency bump
To remove this block, run `astryx init --remove-agents`, which removes it from the agent files at the project root and in the folder you run it in; from any other file it leaves, delete everything from ASTRYX:START to ASTRYX:END.
<!-- ASTRYX:END -->
