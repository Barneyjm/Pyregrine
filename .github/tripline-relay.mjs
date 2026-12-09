// tripline relay for GitHub: one file, no dependencies, runs in your own GitHub Actions.
//
// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0
// Licensed under the PolyForm Shield License 1.0.0: https://polyformproject.org/licenses/shield/1.0.0
// Use, change and share it freely, except to make a product that competes with tripline.
// Required Notice: Copyright Decision Circuits (https://decisioncircuits.com)
//
// Instead of installing the tripline GitHub App, you run this. GitHub's full event stays in your Actions run. This file
// keeps only the fields listed in reduce() below (who, what, where, when, and the names of changed files) and sends
// that to tripline. Nothing else leaves: no code, diffs, titles, descriptions, comments or commit messages. The log of
// each run prints exactly what was sent.
//
// Setup:
//   1. Save this file in your repository as .github/tripline-relay.mjs
//   2. Add a repository (or organisation) secret TRIPLINE_KEY: a site key from the tripline portal.
//   3. Add .github/workflows/tripline.yml:
//
//      name: tripline
//      on:
//        pull_request_target: { types: [opened, synchronize, reopened, closed] }
//        push:
//        create:
//        delete:
//        release: { types: [published] }
//      permissions: { contents: read, pull-requests: read }
//      jobs:
//        tripline:
//          runs-on: ubuntu-latest
//          steps:
//            - uses: actions/checkout@v4
//              with: { sparse-checkout: .github/tripline-relay.mjs, sparse-checkout-cone-mode: false }
//            - run: node .github/tripline-relay.mjs
//              env: { TRIPLINE_KEY: "${{ secrets.TRIPLINE_KEY }}", GITHUB_TOKEN: "${{ github.token }}" }
//
// pull_request_target runs this file from your default branch, never from the pull request, so a contributor cannot
// change what it sends; and it never checks out or runs the pull request's code. The job fails (red) when tripline
// says a pull request should not be checked out in a trusted workspace; make it a required check to block merging.

const env = typeof process === "undefined" ? {} : process.env;
const HOST = env.TRIPLINE_HOST || "https://tripline.decisioncircuits.com";

/** The only fields sent. tripline reads nothing else from a GitHub event (its tests check this file against its own parser). */
export function reduce(event, p) {
	const pick = (o, keys) => (o && typeof o === "object" ? Object.fromEntries(keys.filter((k) => o[k] !== undefined).map((k) => [k, o[k]])) : undefined);
	const out = {
		sender: pick(p.sender, ["login"]),
		repository: pick(p.repository, ["full_name", "default_branch", "private"]),
		...pick(p, ["action", "ref", "ref_type", "created", "deleted", "forced", "before", "after"]),
	};
	if (event === "push") out.commits = (p.commits ?? []).map((c) => pick(c, ["added", "modified", "removed"]));
	if (p.pull_request) {
		const pr = p.pull_request;
		out.pull_request = { ...pick(pr, ["number", "merged", "created_at", "closed_at", "author_association"]), head: pick(pr.head, ["ref", "sha"]), user: pick(pr.user, ["login"]) };
	}
	if (p.workflow_run) out.workflow_run = pick(p.workflow_run, ["event", "head_branch"]);
	return out;
}

async function gh(path) {
	const r = await fetch(`https://api.github.com${path}`, { headers: { authorization: `Bearer ${process.env.GITHUB_TOKEN}`, accept: "application/vnd.github+json", "x-github-api-version": "2022-11-28" } });
	if (!r.ok) throw new Error(`GitHub ${r.status} for ${path.split("?")[0]}`);
	return r.json();
}
const names = (files) => (files ?? []).slice(0, 300).map((f) => ({ name: String(f.filename), status: String(f.status) }));

/** Changed file names (never contents) and whether history was rewritten, from GitHub's API with this run's own token. */
async function changes(event, p) {
	const repo = p.repository.full_name.split("/").map(encodeURIComponent).join("/");
	try {
		if (event === "pull_request" && (p.action === "opened" || p.action === "reopened")) {
			const out = [];
			for (let page = 1; page <= 3; page++) {
				const got = await gh(`/repos/${repo}/pulls/${p.pull_request.number}/files?per_page=100&page=${page}`);
				out.push(...names(got));
				if (got.length < 100) break;
			}
			return { files: out, forced: false };
		}
		const sync = event === "pull_request" && p.action === "synchronize";
		const forcePush = event === "push" && p.forced && !p.deleted && String(p.ref).startsWith("refs/heads/");
		if ((sync || forcePush) && /^[0-9a-f]{40}$/.test(p.before ?? "") && /^[0-9a-f]{40}$/.test(p.after ?? "") && !/^0+$/.test(p.before)) {
			const c = await gh(`/repos/${repo}/compare/${p.before}...${p.after}`);
			return { files: names(c.files), forced: c.status === "diverged" || c.status === "behind" };
		}
	} catch (e) {
		console.log(`::warning::tripline relay could not list changed files: ${e.message}`);
	}
	return null;
}

async function main() {
	const fs = await import("node:fs");
	const raw = JSON.parse(fs.readFileSync(process.env.GITHUB_EVENT_PATH, "utf8"));
	const event = process.env.GITHUB_EVENT_NAME === "pull_request_target" ? "pull_request" : process.env.GITHUB_EVENT_NAME;
	if (!process.env.TRIPLINE_KEY) throw new Error("set the TRIPLINE_KEY secret");
	const body = { event, payload: reduce(event, raw), ...(await changes(event, raw)) };
	console.log("Sent to tripline:\n" + JSON.stringify(body, null, 2));
	const r = await fetch(`${HOST}/v1/github/relay`, { method: "POST", headers: { authorization: `Bearer ${process.env.TRIPLINE_KEY}`, "content-type": "application/json", "user-agent": "tripline-relay/1" }, body: JSON.stringify(body), signal: AbortSignal.timeout(15000) });
	const out = await r.json().catch(() => ({}));
	if (!r.ok) throw new Error(`tripline ${r.status}: ${out.detail ?? out.error ?? ""}`);
	const c = out.check;
	if (!c) return console.log(`tripline accepted ${out.accepted ?? 0} record(s).`);
	if (process.env.GITHUB_STEP_SUMMARY) fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY, `## ${c.title}\n\n${c.summary}\n`);
	if (c.conclusion === "failure") {
		console.log(`::error title=tripline::${c.title}`);
		process.exitCode = 1;
	} else if (c.conclusion === "neutral") console.log(`::warning title=tripline::${c.title}`);
	else console.log(c.title);
}

if (env.GITHUB_ACTIONS) main().catch((e) => {
	// tripline being down never fails your build; only a "do not check this out" answer does.
	console.log(`::warning::tripline relay: ${e.message}`);
});
