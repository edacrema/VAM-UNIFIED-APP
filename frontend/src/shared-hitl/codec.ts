import type { JSONContent } from "@tiptap/react";

export type TextInline = {
  schema_version: "1";
  type: "text";
  text: string;
  marks: ("bold" | "italic")[];
  href?: string | null;
};

export type CitationInline = {
  schema_version: "1";
  type: "citation";
  source_id: string;
};

export type Inline = TextInline | CitationInline;

export type ParagraphBlock = {
  schema_version: "1";
  type: "paragraph";
  content: Inline[];
};

export type HeadingBlock = {
  schema_version: "1";
  type: "heading";
  level: 2 | 3;
  content: Inline[];
};

export type ListItemNode = {
  schema_version: "1";
  content: Inline[];
  children: ListBlock[];
};

export type ListBlock = {
  schema_version: "1";
  type: "list";
  ordered: boolean;
  start: number;
  items: ListItemNode[];
};

export type Block = ParagraphBlock | HeadingBlock | ListBlock;

export type CanonicalDocument = {
  schema_version: "1";
  blocks: Block[];
};

export type Source = {
  schema_version: "1";
  source_id: string;
  label: string;
  provider: "reliefweb" | "seerist" | "seasonal_map";
  title: string;
  source: string;
  published_date?: string | null;
  url?: string | null;
};

export function toEditor(document: CanonicalDocument): JSONContent {
  const inline = (parts: Inline[]): JSONContent[] =>
    parts.map((part) => {
      if ("source_id" in part)
        return { type: "citation", attrs: { sourceId: part.source_id } };
      const marks: NonNullable<JSONContent["marks"]> = (part.marks ?? []).map(
        (type) => ({ type, attrs: {} }),
      );
      if (part.href) marks.push({ type: "link", attrs: { href: part.href } });
      return { type: "text", text: part.text, marks };
    });
  const block = (value: Block): JSONContent => {
    if ("items" in value)
      return {
        type: value.ordered ? "orderedList" : "bulletList",
        attrs: value.ordered ? { start: value.start ?? 1 } : undefined,
        content: value.items.map((item) => ({
          type: "listItem",
          content: [
            { type: "paragraph", content: inline(item.content) },
            ...(item.children ?? []).map(block),
          ],
        })),
      };
    return {
      type: "level" in value ? "heading" : "paragraph",
      attrs: "level" in value ? { level: value.level } : undefined,
      content: inline(value.content),
    };
  };
  return { type: "doc", content: document.blocks.map(block) };
}

export function fromEditor(document: JSONContent): CanonicalDocument {
  const inline = (nodes: JSONContent[] = []): Inline[] =>
    nodes.map((node) => {
      if (node.type === "citation" && typeof node.attrs?.sourceId === "string")
        return {
          schema_version: "1",
          type: "citation",
          source_id: node.attrs.sourceId,
        };
      if (node.type !== "text" || !node.text)
        throw new Error(`Unsupported inline node: ${node.type}`);
      const marks: ("bold" | "italic")[] = [];
      let href: string | null = null;
      for (const mark of node.marks ?? []) {
        if (mark.type === "bold" || mark.type === "italic")
          marks.push(mark.type);
        else if (mark.type === "link" && typeof mark.attrs?.href === "string")
          href = mark.attrs.href;
        else throw new Error(`Unsupported text formatting: ${mark.type}`);
      }
      return {
        schema_version: "1",
        type: "text",
        text: node.text,
        marks: marks.sort(),
        href,
      };
    });
  const block = (node: JSONContent, depth = 0): Block => {
    if (node.type === "paragraph")
      return {
        schema_version: "1",
        type: "paragraph",
        content: inline(node.content),
      };
    if (
      node.type === "heading" &&
      (node.attrs?.level === 2 || node.attrs?.level === 3)
    )
      return {
        schema_version: "1",
        type: "heading",
        level: node.attrs.level,
        content: inline(node.content),
      };
    if (node.type === "bulletList" || node.type === "orderedList") {
      if (depth >= 3) throw new Error("Lists support at most three levels");
      return {
        schema_version: "1",
        type: "list",
        ordered: node.type === "orderedList",
        start: node.attrs?.start ?? 1,
        items: (node.content ?? []).map((item) => {
          if (
            item.type !== "listItem" ||
            item.content?.[0]?.type !== "paragraph"
          )
            throw new Error("Unsupported list item");
          const children = item.content.slice(1).map((child) => {
            const result = block(child, depth + 1);
            if (!("items" in result))
              throw new Error(
                "Only a paragraph followed by nested lists is supported per list item",
              );
            return result;
          });
          return {
            schema_version: "1",
            content: inline(item.content[0].content),
            children,
          };
        }),
      };
    }
    throw new Error(`Unsupported block: ${node.type}`);
  };
  if (document.type !== "doc" || !document.content?.length)
    throw new Error("A document needs at least one paragraph");
  return {
    schema_version: "1",
    blocks: document.content.map((node) => block(node)),
  };
}
