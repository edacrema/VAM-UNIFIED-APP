import { useEffect, useRef, useState } from "react";
import { EditorContent, Node, useEditor } from "@tiptap/react";
import StarterKit from "@tiptap/starter-kit";
import { ListItem } from "@tiptap/extension-list";
import sample from "../../../../contracts/fixtures/editor-v1.json";
import type { components } from "../../api/generated";
import { proofDocx, proofRoundTrip } from "../../api/client";
import { formatSourceCardMeta } from "../../shared-ui/sourceFormat";
import { fromEditor, toEditor, type Source } from "./codec";

const initial = sample as components["schemas"]["ProofRequest"];
const storageKey = "mfi-editor-proof-v1";
const sources = initial.sources;
const byId = new Map(sources.map((s) => [s.source_id, s]));
const Citation = Node.create({
  name: "citation",
  group: "inline",
  inline: true,
  atom: true,
  selectable: true,
  addAttributes: () => ({ sourceId: { default: null } }),
  parseHTML: () => [],
  renderHTML({ node }) {
    const source = byId.get(String(node.attrs.sourceId));
    return [
      "span",
      {
        "data-source-id": node.attrs.sourceId,
        class: "citation",
        role: "button",
        tabindex: "0",
        "aria-label": `View source ${source?.label ?? "unknown"}`,
        contenteditable: "false",
      },
      `[${source?.label ?? "?"}]`,
    ];
  },
});

export default function EditorProof() {
  const [status, setStatus] = useState("Sample loaded · changes are not saved");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [source, setSource] = useState<Source>(sources[0]);
  const [result, setResult] = useState<
    components["schemas"]["ProofResult"] | null
  >(null);
  const [projection, setProjection] = useState<"plain_text" | "markdown">(
    "plain_text",
  );
  const [link, setLink] = useState("https://example.org/source-note");
  const dirty = useRef(false);
  const loadStarted = useRef(false);
  const sourcePanel = useRef<HTMLDivElement>(null);

  const selectSource = (target: EventTarget | null) => {
    if (!(target instanceof HTMLElement)) return false;
    const id =
      target.closest<HTMLElement>("[data-source-id]")?.dataset.sourceId;
    const selected = id ? byId.get(id) : undefined;
    if (selected) {
      setSource(selected);
      sourcePanel.current?.focus();
      return true;
    }
    return false;
  };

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
    ],
    content: toEditor(initial.document),
    editorProps: {
      attributes: {
        role: "textbox",
        "aria-label": "Section editor",
        "aria-multiline": "true",
        spellcheck: "false",
      },
      handleClick: (_view, _pos, event) => selectSource(event.target),
      handleDOMEvents: {
        keydown: (_view, event) =>
          (event.key === "Enter" || event.key === " ") &&
          selectSource(event.target),
      },
      handlePaste: (view, event) => {
        event.preventDefault();
        const text = event.clipboardData?.getData("text/plain") ?? "";
        view.dispatch(view.state.tr.insertText(text));
        setStatus(
          "Pasted as plain text; add supported formatting with the toolbar",
        );
        return true;
      },
    },
    onUpdate: () => {
      dirty.current = true;
      setStatus("Unsaved changes in this proof");
      setResult(null);
    },
  });

  useEffect(() => {
    if (!editor || loadStarted.current) return;
    loadStarted.current = true;
    let saved: string | null;
    try {
      saved = sessionStorage.getItem(storageKey);
    } catch {
      setError(
        "Browser proof storage is unavailable. Editor text remains visible.",
      );
      return;
    }
    if (!saved) return;
    setBusy(true);
    editor.setEditable(false, false);
    let request: components["schemas"]["ProofRequest"];
    try {
      request = JSON.parse(saved);
    } catch {
      setError("Stored proof is invalid; it has not replaced the editor text.");
      setBusy(false);
      editor.setEditable(true, false);
      return;
    }
    proofRoundTrip(request)
      .then((loaded) => {
        editor.commands.setContent(toEditor(loaded.document), {
          emitUpdate: false,
        });
        setResult(loaded);
        dirty.current = false;
        setStatus("Reloaded from this browser tab · proof only");
      })
      .catch((reason: unknown) => setError(`Reload failed: ${String(reason)}`))
      .finally(() => {
        setBusy(false);
        editor.setEditable(true, false);
      });
  }, [editor]);

  useEffect(() => {
    const warn = (event: BeforeUnloadEvent) => {
      if (dirty.current) {
        event.preventDefault();
        event.returnValue = "";
      }
    };
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, []);

  async function convert(download = false) {
    if (!editor) return;
    setBusy(true);
    setError("");
    editor.setEditable(false, false);
    try {
      const request = {
        schema_version: "1" as const,
        document: fromEditor(editor.getJSON()),
        sources,
      };
      if (download) {
        const blob = await proofDocx(request);
        const url = URL.createObjectURL(blob);
        const anchor = document.createElement("a");
        anchor.href = url;
        anchor.download = "mfi-editor-proof.docx";
        anchor.click();
        setTimeout(() => URL.revokeObjectURL(url), 1000);
        setStatus(
          "DOCX conversion downloaded · current text remains unconfirmed",
        );
      } else {
        setStatus("Validating and saving browser proof…");
        const converted = await proofRoundTrip(request);
        sessionStorage.setItem(
          storageKey,
          JSON.stringify({ ...request, document: converted.document }),
        );
        setResult(converted);
        dirty.current = false;
        setStatus("Saved in this browser tab · proof only");
      }
    } catch (reason: unknown) {
      setError(String(reason));
      setStatus(
        download
          ? "DOCX conversion failed; text preserved"
          : "Save failed; text preserved",
      );
    } finally {
      setBusy(false);
      editor.setEditable(true, false);
    }
  }

  function applyLink() {
    try {
      const url = new URL(link);
      if (
        !["http:", "https:"].includes(url.protocol) ||
        url.username ||
        url.password ||
        /\s/.test(link)
      )
        throw new Error("Use an absolute HTTP(S) URL without credentials");
      editor
        ?.chain()
        .focus()
        .extendMarkRange("link")
        .setLink({ href: link })
        .run();
      setError("");
    } catch (reason: unknown) {
      setError(String(reason));
    }
  }

  return (
    <>
      <div className="notice">
        <strong>Editor and conversion proof</strong>
        <p>
          Use synthetic text to test formatting, citations and Word conversion.
          Save uses this browser tab only. Production sessions are available
          from Assessments. This proof has no durable session, confirmation or
          completed-report export.
        </p>
      </div>
      <div className="workspace">
        <section className="panel editor-panel" aria-label="Editor proof">
          <div className="panel-heading">
            <div>
              <span className="eyebrow">REVIEW UNIT SAMPLE</span>
              <h2>Availability</h2>
            </div>
            <span className="badge">Unconfirmed proof</span>
          </div>
          <div className="toolbar" role="group" aria-label="Text formatting">
            <button
              disabled={busy}
              onClick={() => editor?.chain().focus().setParagraph().run()}
            >
              Paragraph
            </button>
            <button
              disabled={busy}
              onClick={() =>
                editor?.chain().focus().toggleHeading({ level: 2 }).run()
              }
            >
              Heading
            </button>
            <button
              disabled={busy}
              onClick={() =>
                editor?.chain().focus().toggleHeading({ level: 3 }).run()
              }
            >
              Subheading
            </button>
            <button
              disabled={busy}
              onClick={() => editor?.chain().focus().toggleBold().run()}
              aria-label="Bold"
            >
              <strong>B</strong>
            </button>
            <button
              disabled={busy}
              onClick={() => editor?.chain().focus().toggleItalic().run()}
              aria-label="Italic"
            >
              <em>I</em>
            </button>
            <button
              disabled={busy}
              onClick={() => editor?.chain().focus().toggleBulletList().run()}
            >
              Bullet list
            </button>
            <button
              disabled={busy}
              onClick={() => editor?.chain().focus().toggleOrderedList().run()}
            >
              Numbered list
            </button>
            <button
              disabled={busy}
              onClick={() => editor?.chain().focus().undo().run()}
            >
              Undo
            </button>
            <button
              disabled={busy}
              onClick={() => editor?.chain().focus().redo().run()}
            >
              Redo
            </button>
          </div>
          <EditorContent editor={editor} />
          <details className="link-tools">
            <summary>Add or change a link</summary>
            <label htmlFor="link-url">Link URL</label>
            <input
              id="link-url"
              value={link}
              onChange={(event) => setLink(event.target.value)}
            />
            <button disabled={busy} onClick={applyLink}>
              Apply to selection
            </button>
            <button
              disabled={busy}
              onClick={() => editor?.chain().focus().unsetLink().run()}
            >
              Remove link
            </button>
          </details>
          <div className="actions">
            <button
              className="primary"
              disabled={busy}
              onClick={() => void convert()}
            >
              Save proof and validate
            </button>
            <button disabled={busy} onClick={() => void convert(true)}>
              Download DOCX proof
            </button>
          </div>
          <p role="status" aria-live="polite">
            {status}
          </p>
          {error && <p role="alert">{error}</p>}
        </section>
        <aside className="panel" aria-label="Source references">
          <span className="eyebrow">READ ONLY SAMPLE EVIDENCE</span>
          <h2>Source references</h2>
          <p>
            Citations keep the same source identity when text is edited or
            reloaded.
          </p>
          <div className="source-buttons">
            {sources.map((s) => (
              <button key={s.source_id} onClick={() => setSource(s)}>
                {s.label}
              </button>
            ))}
          </div>
          <div className="source-card" ref={sourcePanel} tabIndex={-1}>
            <h3>
              [{source.label}] {source.title}
            </h3>
            {formatSourceCardMeta(source) && (
              <p>{formatSourceCardMeta(source)}</p>
            )}
            <p>
              Synthetic reference for this proof. No article retrieval or
              interpretation has run.
            </p>
            {source.url && (
              <a href={source.url} target="_blank" rel="noopener noreferrer">
                Open original source
              </a>
            )}
          </div>
          <button
            disabled={busy}
            onClick={() =>
              editor
                ?.chain()
                .focus()
                .insertContent({
                  type: "citation",
                  attrs: { sourceId: source.source_id },
                })
                .run()
            }
          >
            Insert {source.label} citation
          </button>
        </aside>
      </div>
      <section className="panel projections">
        <h2>Verified text conversion</h2>
        <p>
          Save the proof to inspect the backend projections and canonical
          content hash.
        </p>
        <div role="group" aria-label="Projection format">
          <button
            aria-pressed={projection === "plain_text"}
            onClick={() => setProjection("plain_text")}
          >
            Plain text
          </button>
          <button
            aria-pressed={projection === "markdown"}
            onClick={() => setProjection("markdown")}
          >
            Markdown
          </button>
        </div>
        {result && (
          <>
            <code className="hash">SHA-256 {result.content_sha256}</code>
            <pre data-testid="projection">{result[projection]}</pre>
          </>
        )}
      </section>
    </>
  );
}
