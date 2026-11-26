import { expect, test } from "vitest";
import sample from "../../contracts/fixtures/editor-v1.json";
import type { components } from "../src/api/generated";
import { fromEditor, toEditor } from "../src/features/mfi-drafter/codec";

const fixture = sample as components["schemas"]["ProofRequest"];

test("canonical → editor → canonical keeps Unicode, nesting, list starts, links and citation IDs", () => {
  const editor = toEditor(fixture.document);
  const reloaded = fromEditor(editor);
  expect(toEditor(reloaded)).toEqual(editor);
  expect(JSON.stringify(reloaded)).toContain(
    "Café markets in São José — République Ω",
  );
  expect(JSON.stringify(reloaded)).toContain(fixture.sources[1].source_id);
  expect(JSON.stringify(reloaded)).toContain("https://example.org/source-note");
  const ordered = reloaded.blocks.find((b) => "ordered" in b && b.ordered);
  expect(ordered && "start" in ordered && ordered.start).toBe(3);
});

test("unsupported editor data is rejected rather than flattened", () => {
  expect(() =>
    fromEditor({
      type: "doc",
      content: [{ type: "image", attrs: { src: "x" } }],
    }),
  ).toThrow("Unsupported block");
  expect(() =>
    fromEditor({
      type: "doc",
      content: [
        {
          type: "paragraph",
          content: [
            { type: "text", text: "x", marks: [{ type: "underline" }] },
          ],
        },
      ],
    }),
  ).toThrow("Unsupported text formatting");
});
