export const SEERIST_NON_SEAT_NOTICE =
  "Seerist commercial intelligence notice: Full Seerist reports require a named organizational seat. " +
  "If you do not hold a Seerist seat, seek verification from a Seerist seat-holder—or remove/replace a " +
  "Seerist-cited claim—only if needed and only when the same content cannot be verified from other sources.";

export function hasSeeristSource(
  items: readonly PublicSourceLike[] | null | undefined,
): boolean {
  if (!items?.length) return false;
  return items.some(
    (item) => (item.provider ?? "").trim().toLowerCase() === "seerist",
  );
}

export interface PublicSourceLike {
  source_id?: string;
  label?: string | null;
  provider?: string | null;
  title?: string | null;
  source?: string | null;
  published_date?: string | null;
  url?: string | null;
}

export function formatPublicSourceDate(
  provider?: string | null,
  publishedDate?: string | null,
): string {
  const raw = (publishedDate ?? "").trim();
  if (!raw) return "";
  const iso = raw.slice(0, 10);
  return (provider ?? "").trim().toLowerCase() === "reliefweb"
    ? iso.slice(0, 4)
    : iso;
}

export function formatSourceCardMeta(item: PublicSourceLike): string {
  const publisher = (item.source ?? "").trim();
  const displayDate = formatPublicSourceDate(
    item.provider,
    item.published_date,
  );
  return [publisher, displayDate].filter(Boolean).join(" · ");
}

export function formatReferenceHeading(item: PublicSourceLike): string {
  const label = (item.label ?? "").trim();
  const title = (item.title ?? "").trim() || label || "Reference";
  const prefix = label ? `[${label}] ${title}` : title;
  const publisher = (item.source ?? "").trim();
  const displayDate = formatPublicSourceDate(
    item.provider,
    item.published_date,
  );
  if (publisher && displayDate) {
    return `${prefix} — ${publisher} (${displayDate})`;
  }
  if (publisher) return `${prefix} — ${publisher}`;
  if (displayDate) return `${prefix} (${displayDate})`;
  return prefix;
}
