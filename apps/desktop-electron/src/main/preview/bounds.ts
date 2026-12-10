import type { EmbedRect } from "../../shared/contracts";

export interface Size {
	width: number;
	height: number;
}

/**
 * Scale `rect` by the console's zoom factor (CSS px -> window DIPs), round it
 * and clamp it to the window's content area. Negative x/y clamp to 0 and shrink
 * the rect; a rect with no area left (or a negative size) clamps to `null`:
 * hide the view. Non-finite or non-numeric values are rejected (`undefined`).
 */
export function clampBounds(
	rect: unknown,
	content: Size,
	zoom = 1,
): EmbedRect | null | undefined {
	if (typeof rect !== "object" || rect === null) return undefined;
	const r = rect as Record<string, unknown>;
	const { x, y, width, height } = r;
	for (const n of [x, y, width, height])
		if (typeof n !== "number" || !Number.isFinite(n)) return undefined;
	if (!Number.isFinite(zoom) || zoom <= 0) return undefined;
	const nx = (x as number) * zoom;
	const ny = (y as number) * zoom;
	const nw = (width as number) * zoom;
	const nh = (height as number) * zoom;
	if (nw <= 0 || nh <= 0) return null;
	const left = Math.max(0, Math.min(Math.round(nx), content.width));
	const top = Math.max(0, Math.min(Math.round(ny), content.height));
	const right = Math.max(0, Math.min(Math.round(nx + nw), content.width));
	const bottom = Math.max(0, Math.min(Math.round(ny + nh), content.height));
	if (right <= left || bottom <= top) return null;
	return { x: left, y: top, width: right - left, height: bottom - top };
}

/** The shortcut that sends focus back to the console, from inside an app view. */
export function isFocusConsoleKey(input: {
	type: string;
	key: string;
	control: boolean;
	meta: boolean;
	alt: boolean;
	shift: boolean;
}): boolean {
	return (
		input.type === "keyDown" &&
		(input.control || input.meta) &&
		!input.alt &&
		!input.shift &&
		input.key.toLowerCase() === "l"
	);
}

