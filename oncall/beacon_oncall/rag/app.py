"""Gradio UI for the non-agentic system: two LLMs and a vector store, no agents.

  Tab 1  Recommend a fix   paste a failure -> retrieval (code) -> LLM 2 -> recommendation + sources
  Tab 2  Add a fix         upload/paste an engineer's write-up -> LLM 1 (IDA) -> review -> store
  Tab 3  Code index        which warehouse version is embedded; re-index a ref
  Tab 4  Memory            every fix in the shared store (engineer- and agent-written)

    oncall app        # http://127.0.0.1:7860
"""
from __future__ import annotations

import json

import gradio as gr

from .. import store
from . import ida, index_code
from .recommend import recommend


def _recommend(failure: str):
    if not failure.strip():
        return "Paste an error message, a failing check, or a job log first.", "", ""
    out = recommend(failure)
    ctx = out["context"]
    fixes = "\n".join(f"- **[F{i}] {h['record']['title']}** · {1 - h['distance']:.0%} similar · "
                      f"{h['origin']}/{h['status']}" for i, h in enumerate(ctx["fixes"], 1)) or "_none above the similarity cut-off_"
    code = "\n".join(f"- [C{i}] `{c['path']}` lines {c['lines']}" for i, c in enumerate(ctx["code"], 1))
    u = out["usage"]
    meta = f"{u['model']} · {u['input_tokens']:,} in / {u['output_tokens']:,} out · ${u['cost_usd']:.4f} · code version `{ctx['index_commit']}`"
    return out["recommendation"], f"**Past fixes retrieved**\n{fixes}\n\n**Code retrieved**\n{code}", meta


def _extract(file, text: str, commit: str):
    if file is not None:
        src, body = file.name.replace("\\", "/").rsplit("/", 1)[-1], ida.read_document(file.name)
    elif commit.strip():
        src, body = f"commit {commit.strip()}", ida.commit_text(commit.strip())
    elif text.strip():
        src, body = "pasted text", text
    else:
        return None, "Upload a file, paste a write-up, or give a commit hash.", gr.update(interactive=False)
    out = ida.ingest(body, src, save=False)
    recs = out["records"]
    if not recs:
        return None, "No fix found in that document.", gr.update(interactive=False)
    md = [f"**{len(recs)} record(s) from {src}** · ${out['usage']['cost_usd']:.4f}\n"]
    for r in recs:
        md.append(f"### {r['title']}\n- **Category** {r['category']} · **severity** {r['severity']}\n"
                  f"- **Symptom** {r['symptom']}\n- **Error** `{r['error_signature']}`\n"
                  f"- **Root cause** {r['root_cause']}\n- **Fix** {r['fix_summary']}\n"
                  f"- **Files** {', '.join(r['files_changed']) or '-'}\n- **Prevention** {r['prevention'] or '-'}")
    return {"source": src, "records": recs}, "\n".join(md), gr.update(interactive=True)


def _save(pending):
    if not pending:
        return "Nothing to save.", gr.update(interactive=False), _memory()
    ids = [store.add_fix(store.FixRecord(**r), origin="engineer", source=pending["source"])
           for r in pending["records"]]
    return f"Saved {len(ids)} record(s): {', '.join(ids)}", gr.update(interactive=False), _memory()


def _index_status():
    st = index_code.state()
    if not st.get("commit"):
        return "Nothing indexed yet."
    return (f"Indexed **{st.get('ref')}** at commit `{st['commit'][:7]}` on {st.get('indexed_at')} · "
            f"{len(st['files'])} files · {store.code().count()} chunks")


def _reindex(ref: str):
    res = index_code.index(ref.strip() or "master")
    return _index_status() + f"\n\nLast run: {json.dumps(res)}"


def _memory():
    rows = store.list_fixes()
    return [[f["id"], f["origin"], f["status"], f["category"], f["title"], f["source"], f.get("pr_url", "")]
            for f in sorted(rows, key=lambda x: x.get("added_at", ""), reverse=True)]


def build() -> gr.Blocks:
    with gr.Blocks(title="Beacon fix recommender") as app:
        gr.Markdown("# Beacon fix recommender\nTwo LLMs and a vector store, **no agents**: LLM 1 turns engineers' "
                    "fix write-ups into structured memory; LLM 2 recommends a fix from that memory and the current "
                    "warehouse code. It can't run or change anything.")
        with gr.Tab("Recommend a fix"):
            failure = gr.Textbox(label="Failure (error message, failing check, job log)", lines=10)
            go = gr.Button("Recommend", variant="primary")
            rec = gr.Markdown()
            meta = gr.Markdown()
            with gr.Accordion("What was retrieved", open=False):
                ctx = gr.Markdown()
            go.click(_recommend, failure, [rec, ctx, meta])
        with gr.Tab("Add a fix (document analysis)"):
            with gr.Row():
                f = gr.File(label="Write-up (.md, .txt, .pdf)", file_types=[".md", ".txt", ".pdf"])
                with gr.Column():
                    txt = gr.Textbox(label="...or paste it", lines=8)
                    sha = gr.Textbox(label="...or a git commit hash")
            ex = gr.Button("Analyze", variant="primary")
            pending = gr.State()
            out = gr.Markdown()
            save = gr.Button("Save to memory", interactive=False)
            saved = gr.Markdown()
        with gr.Tab("Code index"):
            status = gr.Markdown(_index_status())
            ref = gr.Textbox(label="Git ref to index (a new warehouse version)", value="master")
            gr.Button("Re-index").click(_reindex, ref, status)
        with gr.Tab("Memory"):
            table = gr.Dataframe(_memory(), headers=["id", "origin", "status", "category", "title", "source", "pr"],
                                 wrap=True)
            gr.Button("Refresh").click(_memory, None, table)
        ex.click(_extract, [f, txt, sha], [pending, out, save])
        save.click(_save, pending, [saved, save, table])
    return app


def launch(port: int = 7860, share: bool = False) -> None:
    build().launch(server_port=port, share=share)
