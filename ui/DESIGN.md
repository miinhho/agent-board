# Agent Board console

## Overview

An operating surface, not a product tour. Give users a way to find or resume real work. Do not make intermediate link-only pages, mock recommendations, or captions about the prototype part of the interface.

## Colors

The configured Astryx theme owns exact values. Use surface contrast for navigation, work areas and overlays; do not tint the whole app to emphasize a selection. Support state and selection with text or structure, not color alone.

## Typography

Use the theme's text roles. Identifiers and timestamps are compact and legible; use tabular figures for time comparisons. Reserve the strongest heading for the active task or object.

## Layout

- Keep namespace, current view and route context easy to locate, without turning implementation roles into mandatory navigation.
- Give comparison views room for their rows; reveal details when selected. Give an editor or a timeline the space its contents need, not the remainder of a global fixed split.
- Keep related controls and their result adjacent. On smaller screens, show the selected detail as the active view and preserve the path back to the selection.
- Keep structure close to content. Avoid showcase wrappers, decorative mastheads, arbitrary minimum heights, and stretching empty panels just to fill the viewport.

## Voice & Content Strategy

Label observed states. An accepted cancel is not confirmed process termination. An unavailable source is not an empty list. A relationship in configuration is not proof of causality. Do not infer diagnoses or add recommendations beyond observed facts.

## Components

Use Astryx controls first and StyleX for product composition. Keep definitions or raw payloads available on demand rather than making them the entire workspace. See [UX verification](../docs/console-ux-verification.md) for review criteria and scenario evidence.
