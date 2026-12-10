import { EditorContent, Extension, Node, useEditor } from "@tiptap/react";
import { Plugin } from "@tiptap/pm/state";
import StarterKit from "@tiptap/starter-kit";
import { ListItem } from "@tiptap/extension-list";
import { useEffect, useRef, useState } from "react";
import {
  fromEditor,
  toEditor,
  type CanonicalDocument,
  type Source,
} from "./codec";

export type SectionEditorProps = {
  document: CanonicalDocument;
  sources: Source[];
  locked: boolean;
  onChange: (doc: CanonicalDocument) => void;
  onSource: (id: string) => void;
};

export default function SectionEditor({
  document,
  sources,
  locked,
  onChange,
  onSource,
}: SectionEditorProps) {
  const [notice, setNotice] = useState("");
  const [link, setLink] = useState("https://");
  const callbacks = useRef({ onChange, onSource });
  useEffect(() => {
    callbacks.current = { onChange, onSource };
  }, [onChange, onSource]);
  const byId = new Map(sources.map((s) => [s.source_id, s]));
  const Citation = Node.create({
    name: "citation",
    group: "inline",
    inline: true,
    atom: true,
    selectable: true,
    addAttributes: () => ({ sourceId: { default: null } }),
    parseHTML: () => [],
    renderHTML: ({ node }) => [
      "span",
      {
        "data-source-id": node.attrs.sourceId,
        class: "citation",
        role: "button",
        tabindex: "0",
        "aria-label": `View source ${byId.get(String(node.attrs.sourceId))?.label ?? "unknown"}`,
        contenteditable: "false",
      },
      `[${byId.get(String(node.attrs.sourceId))?.label ?? "?"}]`,
    ],
  });
  function select(target: EventTarget | null) {
    const id =
      target instanceof HTMLElement
        ? target.closest<HTMLElement>("[data-source-id]")?.dataset.sourceId
        : undefined;
    if (id) {
      callbacks.current.onSource(id);
      return true;
    }
    return false;
  }
  const editor = useEditor({
    extensions: [
      StarterKit.configure({
        heading: { levels: [2, 3] },
        blockquote: false,
        code: false,
        codeBlock: false,
        horizontalRule: false,
        hardBreak: false,
        strike: false,
        underline: false,
        trailingNode: false,
        listItem: false,
        link: {
          openOnClick: false,
          autolink: false,
          linkOnPaste: false,
          protocols: ["http", "https"],
        },
      }),
      ListItem.extend({ content: "paragraph (bulletList | orderedList)*" }),
      Citation,
      Extension.create({
        name: "canonicalGuard",
        addProseMirrorPlugins() {
          return [
            new Plugin({
              filterTransaction(transaction) {
                if (!transaction.docChanged) return true;
                try {
                  fromEditor(transaction.doc.toJSON());
                  return true;
                } catch (error) {
                  setNotice(`Unsupported change blocked: ${String(error)}`);
                  return false;
                }
              },
            }),
          ];
        },
      }),
    ],
    content: toEditor(document),
    editable: !locked,
    editorProps: {
      attributes: {
        role: "textbox",
        "aria-label": "Section editor",
        "aria-multiline": "true",
      },
      handleClick: (_view, _pos, event) => select(event.target),
      handleDOMEvents: {
        keydown: (_view, event) =>
          (event.key === "Enter" || event.key === " ") && select(event.target),
      },
      handlePaste: (view, event) => {
        event.preventDefault();
        view.dispatch(
          view.state.tr.insertText(
            event.clipboardData?.getData("text/plain") ?? "",
          ),
        );
        setNotice(
          "Pasted as plain text; apply supported formatting with the toolbar.",
        );
        return true;
      },
    },
    onUpdate: ({ editor }) => {
      try {
        callbacks.current.onChange(fromEditor(editor.getJSON()));
        setNotice("");
      } catch (error) {
        setNotice(String(error));
      }
    },
  });
  useEffect(() => {
    editor?.setEditable(!locked, false);
  }, [editor, locked]);
  useEffect(() => {
    if (editor)
      editor.commands.setContent(toEditor(document), { emitUpdate: false });
  }, [editor, document]);
  function applyLink() {
    try {
      const url = new URL(link);
      if (
        !["http:", "https:"].includes(url.protocol) ||
        url.username ||
        url.password ||
        /\s/.test(link)
      )
        throw new Error("Use a safe absolute HTTP(S) link");
      editor?.chain().focus().setLink({ href: link }).run();
      setNotice("");
    } catch (error) {
      setNotice(String(error));
    }
  }
  return (
    <>
      <div className="toolbar" role="group" aria-label="Text formatting">
        <button
          disabled={locked}
          onClick={() => editor?.chain().focus().setParagraph().run()}
        >
          Paragraph
        </button>
        <button
          disabled={locked}
          onClick={() =>
            editor?.chain().focus().toggleHeading({ level: 2 }).run()
          }
        >
          Heading
        </button>
        <button
          disabled={locked}
          onClick={() =>
            editor?.chain().focus().toggleHeading({ level: 3 }).run()
          }
        >
          Subheading
        </button>
        <button
          disabled={locked}
          onClick={() => editor?.chain().focus().toggleBold().run()}
        >
          Bold
        </button>
        <button
          disabled={locked}
          onClick={() => editor?.chain().focus().toggleItalic().run()}
        >
          Italic
        </button>
        <button
          disabled={locked}
          onClick={() => editor?.chain().focus().toggleBulletList().run()}
        >
          Bullet list
        </button>
        <button
          disabled={locked}
          onClick={() => editor?.chain().focus().toggleOrderedList().run()}
        >
          Numbered list
        </button>
        <button
          disabled={locked}
          onClick={() => editor?.chain().focus().undo().run()}
        >
          Undo
        </button>
        <button
          disabled={locked}
          onClick={() => editor?.chain().focus().redo().run()}
        >
          Redo
        </button>
      </div>
      <EditorContent editor={editor} />
      <details>
        <summary>Links and citations</summary>
        <label>
          Link URL
          <input value={link} onChange={(e) => setLink(e.target.value)} />
        </label>
        <button disabled={locked} onClick={applyLink}>
          Apply link to selection
        </button>
        <button
          disabled={locked}
          onClick={() => editor?.chain().focus().unsetLink().run()}
        >
          Remove link
        </button>
        {sources.map((s) => (
          <button
            key={s.source_id}
            disabled={locked}
            onClick={() =>
              editor
                ?.chain()
                .focus()
                .insertContent({
                  type: "citation",
                  attrs: { sourceId: s.source_id },
                })
                .run()
            }
          >
            Insert {s.label}
          </button>
        ))}
      </details>
      <p role="status">{notice}</p>
    </>
  );
}
