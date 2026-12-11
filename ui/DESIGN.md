# Agent Board Web UI

## Overview

An operating surface, not a product tour. Give users a way to find or resume real work. Do not make intermediate link-only pages, mock recommendations, or captions about the prototype part of the interface.

## Colors

Mineral indigo marks primary actions, links, current navigation, and keyboard focus. The shell stays neutral. [Google Cloud’s toolbar](https://cloud.google.com/blog/topics/developers-practitioners/introducing-new-homepage-google-cloud) separates the active scope from the account. [BigQuery Studio](https://docs.cloud.google.com/bigquery/docs/bigquery-web-ui) uses distinct navigation and table-header surfaces to frame the work area. Neither reference supplies our palette.

The [Agent Board Astryx theme](src/themes/agent-board/agentBoardTheme.ts) owns runtime values for the Web UI and Storybook. Use its roles rather than repeating this palette in component styles.

| Role                                 | Light                 | Dark                  |
| ------------------------------------ | --------------------- | --------------------- |
| Shell header, navigation, drawer     | `#E4EAF1`             | `#161C28`             |
| Work surface and document background | `#F3F5F8`             | `#1D2634`             |
| Input fields and table headers       | `#E9EEF4`             | `#192230`             |
| Popovers                             | `#FCFCFD`             | `#263143`             |
| Primary text                         | `#192338`             | `#EFF3FC`             |
| Secondary text                       | `#465469`             | `#C0CADB`             |
| Metadata                             | `#526079`             | `#AEBCD3`             |
| Disabled text                        | `#7A879A`             | `#77849A`             |
| Accent and focus                     | `#3F55A8`             | `#AEBCFF`             |
| Text on accent                       | `#FFFFFF`             | `#182347`             |
| Actionable link                      | `#344A98`             | `#B7C4FF`             |
| Selected navigation                  | `#DFE6FF`             | `#303B66`             |
| Selected navigation on hover         | `#D5DFFF`             | `#394776`             |
| Divider                              | `#CAD3E0`             | `#3C495F`             |
| Control outline                      | `#6C7890`             | `#8D9BBB`             |
| Info text / fill                     | `#205C77` / `#DDEFF6` | `#A1D9EC` / `#1E3C4C` |
| Success text / fill                  | `#246245` / `#DDEFE4` | `#A5D9B6` / `#243D33` |
| Warning text / fill                  | `#784D12` / `#F8EDD7` | `#F3CE83` / `#49391F` |
| Error text / fill                    | `#9A394B` / `#F7E4E8` | `#FFB5BD` / `#492C39` |

Current navigation uses a leading marker as well as a fill. Links, buttons, and navigation use a 2 px focus outline with a 3 px offset; menu items retain an inset outline, and fields use a 2 px inset focus shadow without losing their status border. Dividers separate regions; they do not substitute for control outlines.

Use labeled status text: running is info, succeeded is success, failed is error, and queued or canceled is neutral. Reserve warning for an observed condition. A denied or unavailable request is not an empty result or a failed run. Run links receive focus without selecting their rows.

## Typography

Use bundled Figtree: object title 24/32 at 600, section title 20/28 at 600, data and body text 14/20 at 400, controls 14/20 at 500, and metadata 12/20 at 400. Astryx increases body text to 16/24 on narrow touch screens. Use tabular figures for timestamps and durations; reserve monospace for raw identifiers, code, and payloads. Reserve the strongest heading for the active task or object.

## Layout

- Keep namespace, current view and route context easy to locate, without turning implementation roles into mandatory navigation.
- Show a single Appearance icon beside the account control. Its menu offers System, Light, and Dark; System follows the device setting. Do not add persistent mode captions.
- Give comparison views room for their rows; reveal details when selected. Give an editor or a timeline the space its contents need, not the remainder of a global fixed split.
- Keep related controls and their result adjacent. On smaller screens, show the selected detail as the active view and preserve the path back to the selection.
- Keep structure close to content. Avoid showcase wrappers, decorative mastheads, arbitrary minimum heights, and stretching empty panels just to fill the viewport.

## Voice & Content Strategy

Label observed states. An accepted cancel is not confirmed process termination. An unavailable source is not an empty list. A relationship in configuration is not proof of causality. Do not infer diagnoses or add recommendations beyond observed facts.

## Components

Use Astryx controls first and StyleX for product composition. Keep definitions or raw payloads available on demand rather than making them the entire workspace.
