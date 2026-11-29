"""The website's pipelines as the GUI draws their steps: the step reference examples and the benchmarked pipelines.

    python3 examples.py      # against the fleet `stage.py` staged

Every example in `website/src/lib/steps/<page>.json` becomes a pipeline on a branch of its own, never deployed, so
no other screenshot sees it. Each step the page shows (all but a leading parser) is opened and its card shot alone,
in light and dark, to `website/static/steps/<page>-<example>-<n>-<theme>.png`; `StepExample.svelte` draws those
images.

Each pipeline smeltr ran in the published benchmark (`website/static/benchmarks/results.json`) is put on that
branch too, with its lookup tables, as the harness deployed it, and every step's card is shot to
`website/static/benchmarks/<pipeline>-<n>-<theme>.png`. The steps shot are written beside them, to `shots.json`, so
a test can say when the results no longer match the pictures.

The PNGs are reduced to a palette, which keeps a page of them light.
"""
import json
import pathlib
import subprocess

from PIL import Image

from stage import as_

HERE = pathlib.Path(__file__).parent
STEPS = HERE.parent.parent / "website" / "src" / "lib" / "steps"
WEBSITE = HERE.parent.parent / "website"
SITE = WEBSITE / "static" / "steps"
BENCHMARKS = WEBSITE / "static" / "benchmarks"
BRANCH = "website-examples"
SCOPE = "shared"


def cards(steps):
    """How many step cards `steps` draws, a branch's steps counted with the If step that holds them."""
    return sum(1 + cards(s.get("then", [])) + cards(s.get("else", [])) for s in steps)


def parsed(steps):
    """`steps` as `website-reference-tests` runs them: after a JSON parser of `_raw` unless they open with a parser."""
    if steps and steps[0]["type"] == "parser":
        return steps
    return [{"id": "parse", "type": "parser", "input": "_raw", "kind": {"type": "json"}}] + steps


def shown(steps):
    """The steps a page draws: a leading parser is named in the page's text instead."""
    return steps[1:] if len(steps) > 1 and steps[0]["type"] == "parser" else steps


def card_shot(name, site, pid, k):
    """A shot of the k-th step card of pipeline `pid` on the examples branch, to `website/static/<site>-<theme>.png`."""
    return {
        "name": name, "site": site,
        "hash": f"#/build/pipelines/{pid}", "scope": SCOPE, "branch": BRANCH,
        "themes": ["light", "dark"], "height": 1600, "wait": "button.expander",
        "card": k, "steps": [{"delay": 1500}, {"drag": [".divider", 820]}, {"card": k, "expand": True}, {"delay": 800}],
    }


def benchmarked():
    """Each pipeline smeltr ran in the published benchmark, by name: its file and its lookup tables, as deployed."""
    path = BENCHMARKS / "results.json"
    if not path.exists():
        return {}
    results = json.loads(path.read_text())
    out = {}
    for row in results["rows"]:
        files = row["published"]
        name = f"deployed-pipelines-{row['pipeline']}.json"
        if row["engine"] == "smeltr" and name in files:
            out[row["pipeline"]] = (json.loads(files[name]), json.loads(files["deployed-lookup-tables.json"]))
    return out


def upload(c, path):
    """Uploads the lookup file at `path` to the examples branch; returns the path the leader keeps it under."""
    boundary = "----smeltr-screenshots"
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{path.name}\"\r\n"
            f"Content-Type: application/octet-stream\r\n\r\n").encode() + path.read_bytes() + \
        f"\r\n--{boundary}--\r\n".encode()
    res = c.call("POST", f"/api/areas/{SCOPE}/lookups/upload", params={"branch": BRANCH}, data=body,
                 content_type=f"multipart/form-data; boundary={boundary}")
    if not res.get("ok"):
        raise SystemExit(f"upload of {path} refused: {res}")
    return res["path"]


def benchmark_shots(c):
    """Puts each benchmarked pipeline on the branch, with its lookup tables over the files the page offers
    (`website/static/benchmarks/lookups/<pipeline>/`), and returns the shots of its cards."""
    pipelines = benchmarked()
    tables = {}
    for name, (_, ts) in pipelines.items():
        for t in ts:
            file = BENCHMARKS / "lookups" / name / pathlib.PurePosixPath(t["path"]).name
            tables[t["id"]] = {**t, "path": upload(c, file)}
    c.put("lookups", list(tables.values()), BRANCH, SCOPE)
    shots, shot = [], {}
    for name, (pipeline, _) in pipelines.items():
        pid = f"benchmark-{name}".replace("_", "-")
        c.put_pipeline({**pipeline, "id": pid, "name": pid}, BRANCH, SCOPE)
        shot[name] = pipeline["steps"]
        shots += [card_shot(f"benchmark-{name}-{k}", f"benchmarks/{name}-{k}", pid, k)
                  for k in range(cards(pipeline["steps"]))]
    BENCHMARKS.mkdir(parents=True, exist_ok=True)
    for png in BENCHMARKS.glob("*.png"):
        png.unlink()
    (BENCHMARKS / "shots.json").write_text(json.dumps(shot, indent=1) + "\n")
    return shots


def main():
    c = as_("admin")
    # From main each run, so an example renamed or removed since leaves nothing behind.
    c.call("DELETE", f"/api/branches/{BRANCH}")
    examples = [(page.stem, name, ex) for page in sorted(STEPS.glob("*.json"))
                for name, ex in json.loads(page.read_text()).items()]
    # What the examples name goes in first: a pipeline naming a missing table or pipeline is refused.
    tables = {t["id"]: t for _, _, ex in examples for t in ex.get("lookupTables", [])}
    c.put("lookups", list(tables.values()), BRANCH, SCOPE)
    for p in {p["id"]: p for _, _, ex in examples for p in ex.get("pipelines", [])}.values():
        c.put_pipeline(p, BRANCH, SCOPE)
    shots = []
    for stem, name, ex in examples:
        pid = f"{stem}-{name}".lower()
        steps = parsed(ex["steps"])
        pipeline = {"id": pid, "name": pid, "steps": steps}
        c.put_pipeline(pipeline, BRANCH, SCOPE)
        for n in range(len(shown(steps))):
            k = len(steps) - len(shown(steps)) + cards(shown(steps)[:n])
            shots.append(card_shot(f"steps-{pid}-{n}", f"steps/{stem}-{name}-{n}", pid, k))
    shots += benchmark_shots(c)
    spec = HERE / "state" / "examples-shots.json"
    spec.write_text(json.dumps(shots, indent=1))
    subprocess.run(["node", str(HERE / "shoot.mjs"), str(spec)], check=True)
    for png in [*SITE.glob("*.png"), *BENCHMARKS.glob("*.png")]:
        Image.open(png).convert("RGB").quantize(256, method=Image.Quantize.MEDIANCUT).save(png, optimize=True)


if __name__ == "__main__":
    main()
